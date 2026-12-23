"""Проверка durable retry, DLQ и Recovery Loop на PostgreSQL и RabbitMQ"""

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
    ProcessingDisposition,
    WebhookDisposition,
)
from payment_processor.application.deliver_webhook import DeliverWebhook
from payment_processor.application.events import (
    EventType,
    build_event_envelope,
)
from payment_processor.application.handle_event import HandlePaymentEvent
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.application.recover_operations import RecoverOperations
from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.domain.policies import (
    processing_recover_deduplication_key,
    processing_retry_deduplication_key,
    webhook_retry_deduplication_key,
)
from payment_processor.infrastructure.messaging.consumer import PaymentConsumer
from payment_processor.infrastructure.messaging.publisher import ConfirmedPublisher
from payment_processor.infrastructure.messaging.topology import (
    DEAD_QUEUE_NAME,
    MAIN_QUEUE_NAME,
    create_rabbit_broker,
    declare_topology,
)
from payment_processor.infrastructure.persistence.outbox import OutboxRepository
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope
from payment_processor.infrastructure.persistence.uow import (
    SqlAlchemyProcessingPayments,
    SqlAlchemyRecoveryStore,
    SqlAlchemyWebhookPayments,
)
from payment_processor.infrastructure.webhook.client import WebhookHttpClient
from payment_processor.workers.outbox_loop import OutboxPublisherLoop
from payment_processor.workers.recovery_loop import RecoveryLoop

pytestmark = [pytest.mark.integration, pytest.mark.resilience]


class FailingGateway:
    """Шлюз, который всегда завершается технической ошибкой"""

    def __init__(self) -> None:
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        raise TimeoutError("gateway timeout")


class ScriptedGateway:
    """Возвращает терминальный статус без технической ошибки"""

    def __init__(self, status: PaymentStatus = PaymentStatus.SUCCEEDED) -> None:
        self.status = status
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        return self.status


def _settings(database_url: str, rabbitmq_url: str | None = None):
    overrides: dict[str, object] = {
        "gateway_min_delay": 0.0,
        "gateway_max_delay": 0.0,
        "processing_lease_ttl": 8.0,
        "webhook_lease_ttl": 12.0,
        "retry_base_delay": 2.0,
        "recovery_poll_interval": 0.2,
        "recovery_batch_size": 10,
        "outbox_poll_interval": 0.1,
        "webhook_allow_http": True,
        "webhook_allowed_hosts": "127.0.0.1",
        "webhook_timeout": 5.0,
        "webhook_connect_timeout": 2.0,
        "webhook_read_timeout": 3.0,
    }
    if rabbitmq_url is None:
        return build_api_settings(database_url, **overrides)
    return build_api_settings(database_url, rabbitmq_url=rabbitmq_url, **overrides)


async def _insert_payment(
    session_factory: async_sessionmaker[AsyncSession],
    webhook_url: str = "https://merchant.example/hooks",
) -> tuple[UUID, UUID]:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        created = await PaymentRepository(session).insert_idempotent(payment)
        assert created is not None
        await session.execute(
            text("UPDATE payments SET webhook_url = :url WHERE id = :payment_id"),
            {"url": webhook_url, "payment_id": payment.id},
        )
    return payment.id, payment.correlation_id


async def _load(session_factory: async_sessionmaker[AsyncSession], payment_id: UUID):
    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment_id)
    assert loaded is not None
    return loaded


async def _expire_processing_gate(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
) -> None:
    async with transaction_scope(session_factory) as session:
        await session.execute(
            text(
                """
                UPDATE payments
                SET processing_next_attempt_at =
                    clock_timestamp() - interval '1 second'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )


async def _expire_webhook_gate(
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


async def _outbox_keys(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
) -> list[str]:
    async with transaction_scope(session_factory) as session:
        rows = await session.execute(
            text(
                """
                SELECT deduplication_key
                FROM outbox
                WHERE aggregate_id = :payment_id
                ORDER BY created_at, id
                """
            ),
            {"payment_id": payment_id},
        )
        return [str(row[0]) for row in rows]


async def _purge_queues(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        for name in (MAIN_QUEUE_NAME, DEAD_QUEUE_NAME):
            queue = await channel.declare_queue(name, passive=True)
            await queue.purge()
    finally:
        await connection.close()


async def test_processing_retry_is_atomic_and_duplicate_respects_backoff(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, _correlation = await _insert_payment(session_factory)
    gateway = FailingGateway()
    processor = ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        gateway,
        lease_ttl_seconds=8.0,
        retry_base_delay=2.0,
    )

    first = await processor.execute(payment_id)
    loaded = await _load(session_factory, payment_id)
    keys = await _outbox_keys(session_factory, payment_id)

    assert first.disposition is ProcessingDisposition.RETRY_SCHEDULED
    assert loaded.processing_attempts == 1
    assert loaded.processing_next_attempt_at is not None
    assert loaded.processing_last_error_code == "gateway_timeout"
    assert loaded.processing_token is None
    assert processing_retry_deduplication_key(payment_id, 1) in keys

    duplicate = await processor.execute(payment_id)
    reloaded = await _load(session_factory, payment_id)
    assert duplicate.disposition is ProcessingDisposition.RETRY_NOT_DUE
    assert reloaded.processing_attempts == 1
    assert gateway.calls == [payment_id]
    assert (await _outbox_keys(session_factory, payment_id)).count(
        processing_retry_deduplication_key(payment_id, 1)
    ) == 1


async def test_processing_retry_delay_follows_exponential_policy(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, _correlation = await _insert_payment(session_factory)
    processor = ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        FailingGateway(),
        lease_ttl_seconds=8.0,
        retry_base_delay=2.0,
    )
    await processor.execute(payment_id)
    first = await _load(session_factory, payment_id)
    assert first.processing_next_attempt_at is not None
    first_delay = (first.processing_next_attempt_at - first.updated_at).total_seconds()
    assert 1.5 <= first_delay <= 3.0

    await _expire_processing_gate(session_factory, payment_id)
    await processor.execute(payment_id)
    second = await _load(session_factory, payment_id)
    assert second.processing_attempts == 2
    assert second.processing_next_attempt_at is not None
    second_delay = (
        second.processing_next_attempt_at - second.updated_at
    ).total_seconds()
    assert 3.0 <= second_delay <= 5.5


async def test_processing_exhaustion_keeps_pending_and_writes_dlq(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, _correlation = await _insert_payment(session_factory)
    processor = ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        FailingGateway(),
        lease_ttl_seconds=8.0,
        retry_base_delay=2.0,
    )
    for _attempt in range(3):
        await processor.execute(payment_id)
        loaded = await _load(session_factory, payment_id)
        if loaded.processing_exhausted_at is None:
            await _expire_processing_gate(session_factory, payment_id)

    loaded = await _load(session_factory, payment_id)
    keys = await _outbox_keys(session_factory, payment_id)
    assert loaded.status is PaymentStatus.PENDING
    assert loaded.processing_attempts == 3
    assert loaded.processing_exhausted_at is not None
    assert f"payment:{payment_id}:processing:dead" in keys

    skipped = await processor.execute(payment_id)
    assert skipped.disposition is ProcessingDisposition.EXHAUSTED
    assert (await _load(session_factory, payment_id)).processing_attempts == 3


async def test_permanent_webhook_error_exhausts_without_remaining_attempts(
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
    payment_id, _correlation = await _insert_payment(
        session_factory,
        "http://127.0.0.1:9/hooks",
    )
    await ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        ScriptedGateway(),
        lease_ttl_seconds=8.0,
    ).execute(payment_id)
    client = WebhookHttpClient(settings)
    try:
        result = await DeliverWebhook(
            SqlAlchemyWebhookPayments(session_factory),
            client,
            lease_ttl_seconds=12.0,
        ).execute(payment_id)
    finally:
        await client.aclose()

    loaded = await _load(session_factory, payment_id)
    keys = await _outbox_keys(session_factory, payment_id)
    assert result.disposition is WebhookDisposition.EXHAUSTED
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_status is WebhookStatus.EXHAUSTED
    assert loaded.webhook_attempts == 1
    assert f"payment:{payment_id}:webhook:dead" in keys


async def test_webhook_exhaustion_after_three_transient_failures(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    async with running_webhook_receiver() as receiver:
        receiver.status_code = 503
        payment_id, _correlation = await _insert_payment(session_factory, receiver.url)
        await ProcessPayment(
            SqlAlchemyProcessingPayments(session_factory),
            ScriptedGateway(),
            lease_ttl_seconds=8.0,
        ).execute(payment_id)
        client = WebhookHttpClient(settings)
        deliverer = DeliverWebhook(
            SqlAlchemyWebhookPayments(session_factory),
            client,
            lease_ttl_seconds=12.0,
            retry_base_delay=2.0,
        )
        try:
            for _attempt in range(3):
                result = await deliverer.execute(payment_id)
                loaded = await _load(session_factory, payment_id)
                if loaded.webhook_status is not WebhookStatus.EXHAUSTED:
                    await _expire_webhook_gate(session_factory, payment_id)
        finally:
            await client.aclose()

    loaded = await _load(session_factory, payment_id)
    keys = await _outbox_keys(session_factory, payment_id)
    assert result.disposition is WebhookDisposition.EXHAUSTED
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_status is WebhookStatus.EXHAUSTED
    assert loaded.webhook_attempts == 3
    assert f"payment:{payment_id}:webhook:dead" in keys
    assert webhook_retry_deduplication_key(payment_id, 1) in keys
    assert webhook_retry_deduplication_key(payment_id, 2) in keys


async def test_expired_processing_lease_is_recovered_once(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, _correlation = await _insert_payment(session_factory)
    async with transaction_scope(session_factory) as session:
        lease = await PaymentRepository(session).acquire_processing_lease(
            payment_id,
            lease_ttl_seconds=30,
        )
        assert lease is not None
        await session.execute(
            text(
                """
                UPDATE payments
                SET processing_lease_until = clock_timestamp() - interval '1 second'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )

    recover = RecoverOperations(
        SqlAlchemyRecoveryStore(session_factory),
        batch_size=10,
    )
    first = await recover.execute()
    second = await recover.execute()
    keys = await _outbox_keys(session_factory, payment_id)
    recover_key = processing_recover_deduplication_key(payment_id, 1)

    assert first >= 1
    assert second == 0
    assert keys.count(recover_key) == 1
    loaded = await _load(session_factory, payment_id)
    assert loaded.processing_token is None
    assert loaded.processing_attempts == 1


async def test_already_scheduled_payment_does_not_starve_recovery_batch(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first, _ = await _insert_payment(session_factory)
    recover = RecoverOperations(
        SqlAlchemyRecoveryStore(session_factory),
        batch_size=1,
    )
    assert await recover.execute() == 1

    second, _ = await _insert_payment(session_factory)
    assert await recover.execute() == 1
    assert (await _outbox_keys(session_factory, first)) == [
        processing_recover_deduplication_key(first, 0)
    ]
    assert (await _outbox_keys(session_factory, second)) == [
        processing_recover_deduplication_key(second, 0)
    ]
    assert await recover.execute() == 0


async def test_recovery_preserves_scheduled_retry_deadline(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, _correlation = await _insert_payment(session_factory)
    processor = ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        FailingGateway(),
        lease_ttl_seconds=8.0,
        retry_base_delay=2.0,
    )
    await processor.execute(payment_id)
    before = await _load(session_factory, payment_id)
    recover = RecoverOperations(
        SqlAlchemyRecoveryStore(session_factory),
        batch_size=10,
    )
    await recover.execute()
    after = await _load(session_factory, payment_id)
    keys = await _outbox_keys(session_factory, payment_id)

    assert after.processing_next_attempt_at == before.processing_next_attempt_at
    assert processing_retry_deduplication_key(payment_id, 1) in keys
    async with transaction_scope(session_factory) as session:
        retry = await OutboxRepository(session).get_by_deduplication_key(
            processing_retry_deduplication_key(payment_id, 1)
        )
    assert retry is not None
    assert retry.available_at == before.processing_next_attempt_at


async def test_concurrent_recovery_does_not_duplicate_events(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, _correlation = await _insert_payment(session_factory)
    async with transaction_scope(session_factory) as session:
        lease = await PaymentRepository(session).acquire_processing_lease(
            payment_id,
            lease_ttl_seconds=30,
        )
        assert lease is not None
        await session.execute(
            text(
                """
                UPDATE payments
                SET processing_lease_until = clock_timestamp() - interval '1 second'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )

    store = SqlAlchemyRecoveryStore(session_factory)
    first, second = await asyncio.gather(
        RecoverOperations(store, batch_size=10).execute(),
        RecoverOperations(store, batch_size=10).execute(),
    )
    keys = await _outbox_keys(session_factory, payment_id)
    recover_key = processing_recover_deduplication_key(payment_id, 1)
    assert keys.count(recover_key) == 1
    assert first + second >= 1


async def test_invalid_event_is_confirmed_to_dlq(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payments = SqlAlchemyProcessingPayments(session_factory)
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    handler = HandlePaymentEvent(
        ProcessPayment(payments, ScriptedGateway(), lease_ttl_seconds=8.0),
        payments,
        dead_letters=ConfirmedPublisher(broker, timeout_seconds=5.0),
    )
    PaymentConsumer(
        handler,
        prefetch=2,
        concurrency=1,
        requeue_backoff_seconds=0.05,
    ).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_queues(rabbitmq_url)
        await broker.publish(
            b"{invalid",
            queue=MAIN_QUEUE_NAME,
            persist=True,
            mandatory=True,
        )

        async def _dlq_ready() -> bool:
            connection = await aio_pika.connect_robust(rabbitmq_url)
            try:
                channel = await connection.channel()
                queue = await channel.declare_queue(DEAD_QUEUE_NAME, passive=True)
                return int(queue.declaration_result.message_count or 0) >= 1
            finally:
                await connection.close()

        await wait_until(
            _dlq_ready, timeout_seconds=8, message="DLQ did not receive event"
        )
        connection = await aio_pika.connect_robust(rabbitmq_url)
        try:
            channel = await connection.channel()
            queue = await channel.declare_queue(DEAD_QUEUE_NAME, passive=True)
            message = await queue.get(timeout=5)
            assert message is not None
            payload = json.loads(message.body)
            await message.ack()
        finally:
            await connection.close()
        assert payload["error_code"] == "invalid_event_schema"
        assert payload["operation"] == "event"
        assert "api_key" not in payload
    finally:
        await broker.stop()
        await _purge_queues(rabbitmq_url)


async def test_crash_after_retry_commit_before_ack_does_not_duplicate_retry(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, correlation_id = await _insert_payment(session_factory)
    payments = SqlAlchemyProcessingPayments(session_factory)
    gateway = FailingGateway()
    processor = ProcessPayment(
        payments,
        gateway,
        lease_ttl_seconds=8.0,
        retry_base_delay=2.0,
    )
    scheduled = await processor.execute(payment_id)
    assert scheduled.disposition is ProcessingDisposition.RETRY_SCHEDULED

    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    handler = HandlePaymentEvent(
        processor,
        payments,
        dead_letters=ConfirmedPublisher(broker, timeout_seconds=5.0),
    )
    PaymentConsumer(
        handler,
        prefetch=2,
        concurrency=1,
        requeue_backoff_seconds=0.05,
    ).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_queues(rabbitmq_url)
        envelope = build_event_envelope(
            event_id=uuid4(),
            event_type=EventType.PAYMENT_CREATED,
            occurred_at=datetime.now(UTC),
            correlation_id=correlation_id,
            payment_id=payment_id,
        )
        await ConfirmedPublisher(broker, timeout_seconds=5.0).publish(envelope)

        async def _acked() -> bool:
            connection = await aio_pika.connect_robust(rabbitmq_url)
            try:
                channel = await connection.channel()
                queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
                return int(queue.declaration_result.message_count or 0) == 0
            finally:
                await connection.close()

        await wait_until(_acked, timeout_seconds=8, message="Duplicate was not ACKed")
        loaded = await _load(session_factory, payment_id)
        keys = await _outbox_keys(session_factory, payment_id)
        assert loaded.processing_attempts == 1
        assert gateway.calls == [payment_id]
        assert keys.count(processing_retry_deduplication_key(payment_id, 1)) == 1
    finally:
        await broker.stop()
        await _purge_queues(rabbitmq_url)


async def test_outbox_publishes_dead_event_after_processing_exhaustion(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    payment_id, _correlation = await _insert_payment(session_factory)
    processor = ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        FailingGateway(),
        lease_ttl_seconds=8.0,
    )
    for _attempt in range(3):
        await processor.execute(payment_id)
        loaded = await _load(session_factory, payment_id)
        if loaded.processing_exhausted_at is None:
            await _expire_processing_gate(session_factory, payment_id)

    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    loop = OutboxPublisherLoop(
        settings=settings,
        session_factory=session_factory,
        publisher=ConfirmedPublisher(broker, timeout_seconds=5.0),
        jitter_unit_factory=lambda: 0.0,
    )
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_queues(rabbitmq_url)
        published = await loop.publish_available()
        assert published >= 1

        async def _dlq_ready() -> bool:
            connection = await aio_pika.connect_robust(rabbitmq_url)
            try:
                channel = await connection.channel()
                queue = await channel.declare_queue(DEAD_QUEUE_NAME, passive=True)
                return int(queue.declaration_result.message_count or 0) >= 1
            finally:
                await connection.close()

        await wait_until(_dlq_ready, timeout_seconds=8, message="Dead event missing")
    finally:
        await broker.stop()
        await _purge_queues(rabbitmq_url)


async def test_recovery_loop_stops_gracefully(
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres)
    loop = RecoveryLoop(
        settings=settings,
        recover=RecoverOperations(
            SqlAlchemyRecoveryStore(session_factory),
            batch_size=settings.recovery_batch_size,
        ),
    )
    task = asyncio.create_task(loop.run())
    await asyncio.sleep(0.1)
    loop.request_stop()
    await asyncio.wait_for(task, timeout=2)
    assert task.done()
