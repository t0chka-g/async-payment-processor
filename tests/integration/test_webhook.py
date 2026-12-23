import asyncio
import json
from datetime import UTC, datetime
from uuid import UUID, uuid4

import aio_pika
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.api import build_api_settings
from tests.helpers.payments import make_new_payment
from tests.helpers.polling import wait_until
from tests.helpers.webhook import running_webhook_receiver

from payment_processor.application.contracts import (
    WebhookDisposition,
    WebhookHttpResult,
)
from payment_processor.application.deliver_webhook import DeliverWebhook
from payment_processor.application.events import (
    EventType,
    build_event_envelope,
    deserialize_event,
    serialize_event,
)
from payment_processor.application.handle_event import HandlePaymentEvent
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.infrastructure.messaging.consumer import PaymentConsumer
from payment_processor.infrastructure.messaging.publisher import ConfirmedPublisher
from payment_processor.infrastructure.messaging.topology import (
    MAIN_QUEUE_NAME,
    create_rabbit_broker,
    declare_topology,
)
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope
from payment_processor.infrastructure.persistence.uow import (
    SqlAlchemyProcessingPayments,
    SqlAlchemyWebhookPayments,
)
from payment_processor.infrastructure.webhook.client import WebhookHttpClient

pytestmark = pytest.mark.integration


class FixedGateway:
    """Возвращает заранее заданный терминальный статус"""

    def __init__(self, status: PaymentStatus = PaymentStatus.SUCCEEDED) -> None:
        self.status = status
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        return self.status


def _settings(database_url: str):
    return build_api_settings(
        database_url,
        webhook_allow_http=True,
        webhook_allowed_hosts="127.0.0.1",
        webhook_timeout=5.0,
        webhook_connect_timeout=2.0,
        webhook_read_timeout=3.0,
        webhook_lease_ttl=12.0,
        processing_lease_ttl=8.0,
        gateway_min_delay=0.0,
        gateway_max_delay=0.0,
    )


async def _insert_payment(
    session_factory: async_sessionmaker[AsyncSession],
    webhook_url: str,
) -> UUID:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        created = await PaymentRepository(session).insert_idempotent(payment)
        assert created is not None
        await session.execute(
            text("UPDATE payments SET webhook_url = :url WHERE id = :payment_id"),
            {"url": webhook_url, "payment_id": payment.id},
        )
    return payment.id


async def _load(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
):
    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment_id)
    assert loaded is not None
    return loaded


async def _process(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
    gateway: FixedGateway,
) -> None:
    result = await ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        gateway,
        lease_ttl_seconds=8.0,
    ).execute(payment_id)
    assert result.status in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}


async def _expire_webhook_lease(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
) -> None:
    async with transaction_scope(session_factory) as session:
        await session.execute(
            text(
                """
                UPDATE payments
                SET webhook_lease_until = clock_timestamp() - interval '1 second'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )


async def _expire_webhook_retry_gate(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
) -> None:
    async with transaction_scope(session_factory) as session:
        await session.execute(
            text(
                """
                UPDATE payments
                SET webhook_next_attempt_at = clock_timestamp() - interval '1 second'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )


def _deliverer(
    session_factory: async_sessionmaker[AsyncSession],
    client: WebhookHttpClient,
) -> DeliverWebhook:
    return DeliverWebhook(
        SqlAlchemyWebhookPayments(session_factory),
        client,
        lease_ttl_seconds=12.0,
    )


async def test_successful_notification_is_recorded(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    async with running_webhook_receiver() as receiver:
        payment_id = await _insert_payment(session_factory, receiver.url)
        gateway = FixedGateway()
        await _process(session_factory, payment_id, gateway)
        client = WebhookHttpClient(settings)
        try:
            result = await _deliverer(session_factory, client).execute(payment_id)
        finally:
            await client.aclose()

    loaded = await _load(session_factory, payment_id)
    assert result.disposition is WebhookDisposition.DELIVERED
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_status is WebhookStatus.DELIVERED
    assert loaded.webhook_attempts == 1
    assert len(receiver.requests) == 1
    payload = json.loads(receiver.requests[0].body)
    assert payload["event_id"] == str(loaded.webhook_event_id)
    assert payload["payment_id"] == str(payment_id)
    assert receiver.requests[0].headers["X-Event-ID"] == str(loaded.webhook_event_id)
    assert receiver.requests[0].headers["X-Correlation-ID"] == str(
        loaded.correlation_id
    )


async def test_duplicate_delivery_keeps_stable_payload(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    async with running_webhook_receiver() as receiver:
        payment_id = await _insert_payment(session_factory, receiver.url)
        gateway = FixedGateway(PaymentStatus.FAILED)
        await _process(session_factory, payment_id, gateway)
        client = WebhookHttpClient(settings)
        deliverer = _deliverer(session_factory, client)
        try:
            first = await deliverer.execute(payment_id)
            second = await deliverer.execute(payment_id)
        finally:
            await client.aclose()

    loaded = await _load(session_factory, payment_id)
    assert first.disposition is WebhookDisposition.DELIVERED
    assert second.disposition is WebhookDisposition.ALREADY_DELIVERED
    assert gateway.calls == [payment_id]
    assert loaded.status is PaymentStatus.FAILED
    assert loaded.webhook_attempts == 1
    assert len(receiver.requests) == 1


async def test_concurrent_delivery_grants_one_owner(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    started = asyncio.Event()
    release = asyncio.Event()

    class BlockingReceiver:
        def __init__(self) -> None:
            self.calls = 0

        async def send(self, url: str, *, headers: dict[str, str], body: bytes):
            self.calls += 1
            started.set()
            await release.wait()
            return WebhookHttpResult(delivered=True, status_code=204)

    payment_id = await _insert_payment(
        session_factory,
        "http://127.0.0.1:9/hooks",
    )
    await _process(session_factory, payment_id, FixedGateway())
    sender = BlockingReceiver()
    deliverer = DeliverWebhook(
        SqlAlchemyWebhookPayments(session_factory),
        sender,  # type: ignore[arg-type]
        lease_ttl_seconds=12.0,
    )
    first = asyncio.create_task(deliverer.execute(payment_id))
    await started.wait()
    second = await deliverer.execute(payment_id)
    release.set()
    first_result = await first

    loaded = await _load(session_factory, payment_id)
    assert first_result.disposition is WebhookDisposition.DELIVERED
    assert second.disposition is WebhookDisposition.ACTIVE_OWNER
    assert sender.calls == 1
    assert loaded.webhook_attempts == 1
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert settings.webhook_allow_http is True


async def test_crash_after_terminal_commit_resumes_webhook_only(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    async with running_webhook_receiver() as receiver:
        payment_id = await _insert_payment(session_factory, receiver.url)
        gateway = FixedGateway()
        await _process(session_factory, payment_id, gateway)
        pending = await _load(session_factory, payment_id)
        assert pending.status is PaymentStatus.SUCCEEDED
        assert pending.webhook_status is WebhookStatus.PENDING
        client = WebhookHttpClient(settings)
        try:
            result = await _deliverer(session_factory, client).execute(payment_id)
        finally:
            await client.aclose()

    loaded = await _load(session_factory, payment_id)
    assert result.disposition is WebhookDisposition.DELIVERED
    assert gateway.calls == [payment_id]
    assert loaded.webhook_status is WebhookStatus.DELIVERED
    assert loaded.status is PaymentStatus.SUCCEEDED


async def test_lost_http_response_retries_same_event(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    async with running_webhook_receiver(drop_response=True) as receiver:
        payment_id = await _insert_payment(session_factory, receiver.url)
        await _process(session_factory, payment_id, FixedGateway())
        client = WebhookHttpClient(settings)
        deliverer = _deliverer(session_factory, client)
        try:
            first = await deliverer.execute(payment_id)
            pending = await _load(session_factory, payment_id)
            receiver.drop_response = False
            await _expire_webhook_retry_gate(session_factory, payment_id)
            second = await deliverer.execute(payment_id)
        finally:
            await client.aclose()

    loaded = await _load(session_factory, payment_id)
    assert first.disposition is WebhookDisposition.RETRY_SCHEDULED
    assert first.ack_allowed is True
    assert pending.status is PaymentStatus.SUCCEEDED
    assert pending.webhook_status is WebhookStatus.PENDING
    assert pending.webhook_next_attempt_at is not None
    assert second.disposition is WebhookDisposition.DELIVERED
    assert loaded.webhook_status is WebhookStatus.DELIVERED
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert len(receiver.requests) == 2
    assert receiver.requests[0].body == receiver.requests[1].body
    assert (
        receiver.requests[0].headers["X-Event-ID"]
        == receiver.requests[1].headers["X-Event-ID"]
    )
    assert json.loads(receiver.requests[0].body)["event_id"] == str(
        loaded.webhook_event_id
    )


async def test_forbidden_destination_does_not_change_payment_status(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = build_api_settings(
        migrated_postgres,
        webhook_allow_http=True,
        webhook_allowed_hosts="",
        webhook_timeout=5.0,
        webhook_lease_ttl=12.0,
        processing_lease_ttl=8.0,
        gateway_min_delay=0.0,
        gateway_max_delay=0.0,
    )
    payment_id = await _insert_payment(session_factory, "http://127.0.0.1:9/hooks")
    await _process(session_factory, payment_id, FixedGateway())
    client = WebhookHttpClient(settings)
    try:
        result = await _deliverer(session_factory, client).execute(payment_id)
    finally:
        await client.aclose()

    loaded = await _load(session_factory, payment_id)
    assert result.disposition is WebhookDisposition.EXHAUSTED
    assert result.ack_allowed is True
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_status is WebhookStatus.EXHAUSTED


async def _purge_main_queue(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
        await queue.purge()
    finally:
        await connection.close()


async def _queue_message_count(rabbitmq_url: str) -> int:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
        return int(queue.declaration_result.message_count or 0)
    finally:
        await connection.close()


async def test_consumer_delivers_webhook_and_acks_only_after_durable_success(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    async with running_webhook_receiver() as receiver:
        payment = make_new_payment()
        async with transaction_scope(session_factory) as session:
            created = await PaymentRepository(session).insert_idempotent(payment)
            assert created is not None
            await session.execute(
                text("UPDATE payments SET webhook_url = :url WHERE id = :payment_id"),
                {"url": receiver.url, "payment_id": payment.id},
            )

        processing_payments = SqlAlchemyProcessingPayments(session_factory)
        webhook_payments = SqlAlchemyWebhookPayments(session_factory)
        gateway = FixedGateway()
        client = WebhookHttpClient(settings)
        handler = HandlePaymentEvent(
            ProcessPayment(
                processing_payments,
                gateway,
                lease_ttl_seconds=8.0,
            ),
            processing_payments,
            DeliverWebhook(
                webhook_payments,
                client,
                lease_ttl_seconds=12.0,
            ),
        )
        broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
        PaymentConsumer(handler, prefetch=2, concurrency=1).register(broker)
        await broker.start()
        try:
            await declare_topology(broker)
            await _purge_main_queue(rabbitmq_url)
            envelope = build_event_envelope(
                event_id=uuid4(),
                event_type=EventType.PAYMENT_CREATED,
                occurred_at=datetime.now(UTC),
                correlation_id=payment.correlation_id,
                payment_id=payment.id,
            )
            publisher = ConfirmedPublisher(broker, timeout_seconds=5.0)
            await publisher.publish(deserialize_event(serialize_event(envelope)))

            async def _delivered() -> bool:
                loaded = await _load(session_factory, payment.id)
                return loaded.webhook_status is WebhookStatus.DELIVERED

            await wait_until(
                _delivered,
                timeout_seconds=8,
                message="Webhook was not delivered",
            )

            async def _acked() -> bool:
                return await _queue_message_count(rabbitmq_url) == 0

            await wait_until(_acked, timeout_seconds=5, message="Message was not ACKed")
            loaded = await _load(session_factory, payment.id)
            assert loaded.status is PaymentStatus.SUCCEEDED
            assert gateway.calls == [payment.id]
            assert len(receiver.requests) == 1
        finally:
            await broker.stop()
            await client.aclose()
            await _purge_main_queue(rabbitmq_url)
