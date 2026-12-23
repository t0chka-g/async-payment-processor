"""Детерминированные E2E-сценарии полного платежного цикла"""

import json
from uuid import UUID

import pytest
from tests.helpers.e2e import (
    ControllableGateway,
    FailingGateway,
    FixedGateway,
    queue_message_count,
    read_dlq_payloads,
    running_e2e_stack,
)
from tests.helpers.polling import wait_until
from tests.helpers.webhook import running_webhook_receiver

from payment_processor.domain.enums import PaymentStatus
from payment_processor.infrastructure.messaging.topology import DEAD_QUEUE_NAME

pytestmark = pytest.mark.e2e


async def test_successful_payment_lifecycle(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = FixedGateway(PaymentStatus.SUCCEEDED)
    async with (
        running_webhook_receiver() as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-success",
        )
        payment_id = str(created["payment_id"])
        assert created["status"] == "pending"
        state = await stack.wait_payment(
            payment_id,
            status="succeeded",
            webhook_status="delivered",
        )
        row = await stack.fetch_payment_row(payment_id)

    assert state["status"] == "succeeded"
    assert state["webhook_status"] == "delivered"
    assert row["webhook_attempts"] == 1
    assert len(receiver.requests) == 1
    assert gateway.calls == [UUID(payment_id)]
    payload = json.loads(receiver.requests[0].body)
    assert payload["payment_id"] == payment_id
    assert payload["status"] == "succeeded"


async def test_declined_payment_lifecycle(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = FixedGateway(PaymentStatus.FAILED)
    async with (
        running_webhook_receiver() as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-decline",
        )
        payment_id = str(created["payment_id"])
        state = await stack.wait_payment(
            payment_id,
            status="failed",
            webhook_status="delivered",
        )
        dlq_count = await queue_message_count(rabbitmq_url, DEAD_QUEUE_NAME)

    assert state["status"] == "failed"
    assert state["webhook_status"] == "delivered"
    assert dlq_count == 0
    assert json.loads(receiver.requests[0].body)["status"] == "failed"


async def test_webhook_retry_lifecycle(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = FixedGateway(PaymentStatus.SUCCEEDED)
    async with (
        running_webhook_receiver(status_codes=[503, 503, 204]) as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-webhook-retry",
        )
        payment_id = str(created["payment_id"])
        state = await stack.wait_payment(
            payment_id,
            status="succeeded",
            webhook_status="delivered",
            timeout_seconds=15,
        )
        row = await stack.fetch_payment_row(payment_id)

    assert state["status"] == "succeeded"
    assert row["webhook_attempts"] == 3
    assert len(receiver.requests) == 3
    event_ids = {json.loads(item.body)["event_id"] for item in receiver.requests}
    assert len(event_ids) == 1


async def test_dlq_lifecycle_after_webhook_exhaustion(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = FixedGateway(PaymentStatus.SUCCEEDED)
    async with (
        running_webhook_receiver(status_code=503) as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-dlq",
        )
        payment_id = str(created["payment_id"])
        state = await stack.wait_payment(
            payment_id,
            status="succeeded",
            webhook_status="exhausted",
            timeout_seconds=15,
        )
        row = await stack.fetch_payment_row(payment_id)

        async def _dlq_ready() -> bool:
            return await queue_message_count(rabbitmq_url, DEAD_QUEUE_NAME) >= 1

        await wait_until(
            _dlq_ready,
            timeout_seconds=8,
            message="DLQ did not receive webhook exhaustion event",
        )
        payloads = await read_dlq_payloads(rabbitmq_url)

    assert state["status"] == "succeeded"
    assert row["webhook_attempts"] == 3
    assert payloads
    dead = json.loads(payloads[0])
    assert dead["payment_id"] == payment_id
    assert dead["operation"] == "webhook"
    assert "webhook_url" not in dead
    assert "api_key" not in dead


async def test_processing_dlq_lifecycle_after_gateway_exhaustion(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = FailingGateway()
    async with (
        running_webhook_receiver() as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-processing-dlq",
        )
        payment_id = str(created["payment_id"])

        async def _exhausted() -> bool:
            row = await stack.fetch_payment_row(payment_id)
            return row["processing_exhausted_at"] is not None

        await wait_until(
            _exhausted,
            timeout_seconds=15,
            message="Processing was not exhausted",
        )
        state = await stack.get_payment(payment_id)
        row = await stack.fetch_payment_row(payment_id)

        async def _dlq_ready() -> bool:
            return await queue_message_count(rabbitmq_url, DEAD_QUEUE_NAME) >= 1

        await wait_until(
            _dlq_ready,
            timeout_seconds=8,
            message="DLQ did not receive processing exhaustion event",
        )
        payloads = await read_dlq_payloads(rabbitmq_url)

    assert state["status"] == "pending"
    assert row["processing_attempts"] == 3
    assert receiver.requests == []
    dead = json.loads(payloads[0])
    assert dead["payment_id"] == payment_id
    assert dead["operation"] == "processing"


async def test_broker_outage_and_recovery_lifecycle(
    migrated_postgres: str,
    rabbitmq_url: str,
    rabbitmq_container: object,
) -> None:
    if rabbitmq_container is None:
        pytest.skip("Broker pause requires a dedicated testcontainers RabbitMQ")

    gateway = FixedGateway(PaymentStatus.SUCCEEDED)
    wrapped = rabbitmq_container.get_wrapped_container()
    async with (
        running_webhook_receiver() as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
            start_worker=False,
        ) as stack,
    ):
        wrapped.pause()
        try:
            created = await stack.create_payment(
                receiver.url,
                idempotency_key="e2e-broker-outage",
            )
            payment_id = str(created["payment_id"])
            pending = await stack.get_payment(payment_id)
            unpublished = await stack.unpublished_outbox_count()
        finally:
            wrapped.unpause()

        assert pending["status"] == "pending"
        assert unpublished >= 1

        await stack.runtime.start()
        state = await stack.wait_payment(
            payment_id,
            status="succeeded",
            webhook_status="delivered",
            timeout_seconds=15,
        )

    assert state["status"] == "succeeded"
    assert state["webhook_status"] == "delivered"


async def test_process_restart_recovery_lifecycle(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = FixedGateway(PaymentStatus.SUCCEEDED)
    async with (
        running_webhook_receiver() as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
            start_worker=False,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-restart",
        )
        payment_id = str(created["payment_id"])
        pending = await stack.get_payment(payment_id)
        assert pending["status"] == "pending"
        assert await stack.unpublished_outbox_count() >= 1

        await stack.runtime.start()
        await stack.runtime.shutdown()
        await stack.restart_worker()
        state = await stack.wait_payment(
            payment_id,
            status="succeeded",
            webhook_status="delivered",
            timeout_seconds=15,
        )

    assert state["status"] == "succeeded"
    assert state["webhook_status"] == "delivered"


async def test_restart_recovers_inflight_processing(
    migrated_postgres: str,
    rabbitmq_url: str,
) -> None:
    gateway = ControllableGateway()
    async with (
        running_webhook_receiver() as receiver,
        running_e2e_stack(
            database_url=migrated_postgres,
            rabbitmq_url=rabbitmq_url,
            gateway=gateway,
            receiver=receiver,
        ) as stack,
    ):
        created = await stack.create_payment(
            receiver.url,
            idempotency_key="e2e-inflight-restart",
        )
        payment_id = str(created["payment_id"])
        await gateway.started.wait()
        await stack.runtime.shutdown()
        gateway.release.set()
        await stack.restart_worker()
        state = await stack.wait_payment(
            payment_id,
            status="succeeded",
            webhook_status="delivered",
            timeout_seconds=20,
        )

    assert state["status"] == "succeeded"
    assert state["webhook_status"] == "delivered"
