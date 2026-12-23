import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

import aio_pika
import pytest
from faststream.rabbit import RabbitBroker
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.api import build_api_settings
from tests.helpers.payments import make_new_payment
from tests.helpers.polling import wait_until

from payment_processor.application.events import (
    EventType,
    build_event_envelope,
    deserialize_event,
    serialize_event,
)
from payment_processor.application.handle_event import HandlePaymentEvent
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.core.config import Settings
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.infrastructure.gateway.adapter import EmulatedPaymentGateway
from payment_processor.infrastructure.gateway.emulator import GatewayEmulator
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
)

pytestmark = pytest.mark.integration


class ControllableGateway:
    """Шлюз с управляемой задержкой и учетом конкурентных вызовов"""

    def __init__(
        self,
        status: PaymentStatus = PaymentStatus.SUCCEEDED,
        *,
        started: asyncio.Event | None = None,
        release: asyncio.Event | None = None,
    ) -> None:
        self.status = status
        self.calls: list[UUID] = []
        self.started = started
        self.release = release
        self.inflight = 0
        self.max_inflight = 0

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            if self.started is not None:
                self.started.set()
            if self.release is not None:
                await self.release.wait()
            return self.status
        finally:
            self.inflight -= 1


def _settings(database_url: str, rabbitmq_url: str, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "gateway_min_delay": 0.0,
        "gateway_max_delay": 0.0,
        "processing_lease_ttl": 6.0,
        "consumer_concurrency": 2,
        "consumer_prefetch": 4,
    }
    values.update(overrides)
    return build_api_settings(
        database_url,
        rabbitmq_url=rabbitmq_url,
        **values,
    )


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


async def _wait_requeued(rabbitmq_url: str, *, minimum: int = 1) -> None:
    """Ждет возврата неподтвержденных сообщений в очередь после остановки consumer"""

    async def _ready() -> bool:
        return await _queue_message_count(rabbitmq_url) >= minimum

    await wait_until(
        _ready,
        timeout_seconds=5,
        message="Unacknowledged messages were not requeued",
    )


async def _insert_payment(
    session_factory: async_sessionmaker[AsyncSession],
) -> tuple[UUID, UUID]:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        created = await PaymentRepository(session).insert_idempotent(payment)
        assert created is not None
    return payment.id, payment.correlation_id


async def _load(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
) -> Payment:
    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment_id)
    assert loaded is not None
    return loaded


def _created_payload(payment_id: UUID, correlation_id: UUID) -> bytes:
    envelope = build_event_envelope(
        event_id=uuid4(),
        event_type=EventType.PAYMENT_CREATED,
        occurred_at=datetime.now(UTC),
        correlation_id=correlation_id,
        payment_id=payment_id,
    )
    return serialize_event(envelope)


@dataclass
class ConsumerRuntime:
    """Запущенный consumer и управляемый шлюз интеграционного теста"""

    broker: RabbitBroker
    settings: Settings
    gateway: ControllableGateway
    stopped: bool = False

    async def stop(self) -> None:
        """Останавливает broker один раз"""
        if self.stopped:
            return
        await self.broker.stop()
        self.stopped = True


async def _publish(
    broker: RabbitBroker,
    payload: bytes,
    settings: Settings,
) -> None:
    publisher = ConfirmedPublisher(
        broker,
        timeout_seconds=settings.outbox_publish_timeout,
    )
    await publisher.publish(deserialize_event(payload))


@pytest.fixture
async def consumer_runtime(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[ConsumerRuntime]:
    settings = _settings(migrated_postgres, rabbitmq_url)
    gateway = ControllableGateway()
    payments = SqlAlchemyProcessingPayments(session_factory)
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
        dead_letters=ConfirmedPublisher(
            broker,
            timeout_seconds=settings.outbox_publish_timeout,
        ),
    )
    consumer = PaymentConsumer(
        handler,
        prefetch=settings.consumer_prefetch,
        concurrency=settings.consumer_concurrency,
        requeue_backoff_seconds=0.05,
    )
    consumer.register(broker)
    runtime = ConsumerRuntime(broker=broker, settings=settings, gateway=gateway)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        yield runtime
    finally:
        await runtime.stop()
        await _purge_main_queue(rabbitmq_url)


async def _wait_status(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
    status: PaymentStatus,
) -> Payment:
    loaded: Payment | None = None

    async def _ready() -> bool:
        nonlocal loaded
        loaded = await _load(session_factory, payment_id)
        return loaded.status is status

    await wait_until(
        _ready, timeout_seconds=8, message="Payment status was not reached"
    )
    assert loaded is not None
    return loaded


async def test_successful_processing_reaches_succeeded(
    consumer_runtime: ConsumerRuntime,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id, correlation_id = await _insert_payment(session_factory)
    await _publish(
        consumer_runtime.broker,
        _created_payload(payment_id, correlation_id),
        consumer_runtime.settings,
    )
    loaded = await _wait_status(session_factory, payment_id, PaymentStatus.SUCCEEDED)

    assert consumer_runtime.gateway.calls == [payment_id]
    assert loaded.webhook_status is WebhookStatus.PENDING
    assert loaded.processing_attempts == 1


async def test_business_decline_reaches_failed(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    gateway = ControllableGateway(PaymentStatus.FAILED)
    payments = SqlAlchemyProcessingPayments(session_factory)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
    )
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    PaymentConsumer(
        handler,
        prefetch=settings.consumer_prefetch,
        concurrency=settings.consumer_concurrency,
    ).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        payment_id, correlation_id = await _insert_payment(session_factory)
        await _publish(broker, _created_payload(payment_id, correlation_id), settings)
        loaded = await _wait_status(session_factory, payment_id, PaymentStatus.FAILED)
        assert gateway.calls == [payment_id]
        assert loaded.webhook_status is WebhookStatus.PENDING
        assert loaded.processing_exhausted_at is None
    finally:
        await broker.stop()
        await _purge_main_queue(rabbitmq_url)


async def test_duplicate_delivery_does_not_reprocess_terminal_payment(
    consumer_runtime: ConsumerRuntime,
    session_factory: async_sessionmaker[AsyncSession],
    rabbitmq_url: str,
) -> None:
    payment_id, correlation_id = await _insert_payment(session_factory)
    payload = _created_payload(payment_id, correlation_id)
    await _publish(consumer_runtime.broker, payload, consumer_runtime.settings)
    first = await _wait_status(session_factory, payment_id, PaymentStatus.SUCCEEDED)
    await _publish(consumer_runtime.broker, payload, consumer_runtime.settings)

    async def _second_consumed() -> bool:
        return await _queue_message_count(rabbitmq_url) == 0

    await wait_until(_second_consumed, timeout_seconds=5)
    await asyncio.sleep(0.3)
    loaded = await _load(session_factory, payment_id)
    assert consumer_runtime.gateway.calls == [payment_id]
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_event_id == first.webhook_event_id
    await consumer_runtime.stop()
    assert await _queue_message_count(rabbitmq_url) == 0


async def test_concurrent_messages_grant_one_processing_owner(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(
        migrated_postgres,
        rabbitmq_url,
        consumer_concurrency=2,
        consumer_prefetch=2,
    )
    started = asyncio.Event()
    release = asyncio.Event()
    gateway = ControllableGateway(started=started, release=release)
    payments = SqlAlchemyProcessingPayments(session_factory)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
    )
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    PaymentConsumer(handler, prefetch=2, concurrency=2).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        payment_id, correlation_id = await _insert_payment(session_factory)
        payload = _created_payload(payment_id, correlation_id)
        await _publish(broker, payload, settings)
        await _publish(broker, payload, settings)
        await started.wait()
        await asyncio.sleep(0.2)
        assert gateway.calls == [payment_id]
        release.set()
        loaded = await _wait_status(
            session_factory, payment_id, PaymentStatus.SUCCEEDED
        )
        assert loaded.processing_attempts == 1
        assert gateway.max_inflight == 1
    finally:
        release.set()
        await broker.stop()
        await _purge_main_queue(rabbitmq_url)


async def test_stale_fencing_token_cannot_overwrite_terminal_status(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url, consumer_concurrency=1)
    started = asyncio.Event()
    release = asyncio.Event()
    stale_gateway = ControllableGateway(
        PaymentStatus.FAILED,
        started=started,
        release=release,
    )
    payments = SqlAlchemyProcessingPayments(session_factory)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            stale_gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
    )
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=2.0)
    PaymentConsumer(handler, prefetch=2, concurrency=1).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        payment_id, correlation_id = await _insert_payment(session_factory)
        await _publish(
            broker,
            _created_payload(payment_id, correlation_id),
            settings,
        )
        await started.wait()
        async with transaction_scope(session_factory) as session:
            await session.execute(
                text(
                    """
                    UPDATE payments
                    SET processing_lease_until =
                        clock_timestamp() - interval '1 second'
                    WHERE id = :payment_id
                    """
                ),
                {"payment_id": payment_id},
            )
        fresh_gateway = ControllableGateway(PaymentStatus.SUCCEEDED)
        fresh = await ProcessPayment(
            payments,
            fresh_gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ).execute(payment_id)
        release.set()
        loaded = await _wait_status(
            session_factory, payment_id, PaymentStatus.SUCCEEDED
        )
        assert fresh.status is PaymentStatus.SUCCEEDED
        assert loaded.status is PaymentStatus.SUCCEEDED
        assert loaded.webhook_event_id == fresh.webhook_event_id
        assert stale_gateway.calls == [payment_id]
        assert fresh_gateway.calls == [payment_id]
    finally:
        release.set()
        await broker.stop()
        await _purge_main_queue(rabbitmq_url)


async def test_invalid_envelope_is_acked_after_dlq(
    consumer_runtime: ConsumerRuntime,
    rabbitmq_url: str,
) -> None:
    await consumer_runtime.broker.publish(
        b"{invalid",
        queue=MAIN_QUEUE_NAME,
        persist=True,
        mandatory=True,
    )

    async def _consumed() -> bool:
        return await _queue_message_count(rabbitmq_url) == 0

    await wait_until(_consumed, timeout_seconds=5)
    await asyncio.sleep(0.2)
    assert consumer_runtime.gateway.calls == []
    await consumer_runtime.stop()
    assert await _queue_message_count(rabbitmq_url) == 0


async def test_processing_acks_after_durable_webhook_continuation(
    consumer_runtime: ConsumerRuntime,
    session_factory: async_sessionmaker[AsyncSession],
    rabbitmq_url: str,
) -> None:
    payment_id, correlation_id = await _insert_payment(session_factory)
    await _publish(
        consumer_runtime.broker,
        _created_payload(payment_id, correlation_id),
        consumer_runtime.settings,
    )
    await _wait_status(session_factory, payment_id, PaymentStatus.SUCCEEDED)
    assert consumer_runtime.gateway.calls == [payment_id]
    await consumer_runtime.stop()
    assert await _queue_message_count(rabbitmq_url) == 0


async def test_cancellation_leaves_message_unacknowledged(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url, consumer_concurrency=1)
    started = asyncio.Event()
    release = asyncio.Event()
    gateway = ControllableGateway(started=started, release=release)
    payments = SqlAlchemyProcessingPayments(session_factory)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
    )
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.2)
    PaymentConsumer(handler, prefetch=1, concurrency=1).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        payment_id, correlation_id = await _insert_payment(session_factory)
        await _publish(
            broker,
            _created_payload(payment_id, correlation_id),
            settings,
        )
        await started.wait()
        await broker.stop()
        loaded = await _load(session_factory, payment_id)
        assert loaded.status is PaymentStatus.PENDING
        await _wait_requeued(rabbitmq_url, minimum=1)
    finally:
        release.set()
        await _purge_main_queue(rabbitmq_url)


async def test_consumer_bounds_processing_concurrency(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(
        migrated_postgres,
        rabbitmq_url,
        consumer_concurrency=1,
        consumer_prefetch=2,
    )
    started = asyncio.Event()
    release = asyncio.Event()
    gateway = ControllableGateway(started=started, release=release)
    payments = SqlAlchemyProcessingPayments(session_factory)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
    )
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    PaymentConsumer(handler, prefetch=2, concurrency=1).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        first_id, first_corr = await _insert_payment(session_factory)
        second_id, second_corr = await _insert_payment(session_factory)
        await _publish(broker, _created_payload(first_id, first_corr), settings)
        await _publish(broker, _created_payload(second_id, second_corr), settings)
        await started.wait()
        await asyncio.sleep(0.3)
        assert gateway.max_inflight == 1
        assert len(gateway.calls) == 1
        release.set()
        await _wait_status(session_factory, first_id, PaymentStatus.SUCCEEDED)
        await _wait_status(session_factory, second_id, PaymentStatus.SUCCEEDED)
        assert set(gateway.calls) == {first_id, second_id}
        assert gateway.max_inflight == 1
    finally:
        release.set()
        await broker.stop()
        await _purge_main_queue(rabbitmq_url)


async def test_emulated_gateway_adapter_can_drive_consumer(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    emulator = GatewayEmulator.from_settings(
        settings,
        forced_outcome=PaymentStatus.SUCCEEDED,
        forced_delay=0.0,
    )
    gateway = EmulatedPaymentGateway(emulator)
    payments = SqlAlchemyProcessingPayments(session_factory)
    handler = HandlePaymentEvent(
        ProcessPayment(
            payments,
            gateway,
            lease_ttl_seconds=settings.processing_lease_ttl,
        ),
        payments,
    )
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    PaymentConsumer(
        handler,
        prefetch=settings.consumer_prefetch,
        concurrency=settings.consumer_concurrency,
    ).register(broker)
    await broker.start()
    try:
        await declare_topology(broker)
        await _purge_main_queue(rabbitmq_url)
        payment_id, correlation_id = await _insert_payment(session_factory)
        await _publish(
            broker,
            _created_payload(payment_id, correlation_id),
            settings,
        )
        loaded = await _wait_status(
            session_factory, payment_id, PaymentStatus.SUCCEEDED
        )
        assert loaded.webhook_status is WebhookStatus.PENDING
    finally:
        await broker.stop()
        await _purge_main_queue(rabbitmq_url)
