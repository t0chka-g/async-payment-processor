import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import aio_pika
import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.api import build_api_settings
from tests.helpers.payments import make_created_event, make_new_payment
from tests.helpers.polling import wait_until

from payment_processor.application.events import (
    EventType,
    deserialize_event,
    parse_event_envelope,
)
from payment_processor.core.config import Settings
from payment_processor.infrastructure.messaging.publisher import (
    ConfirmedPublisher,
    PublicationFailed,
)
from payment_processor.infrastructure.messaging.topology import (
    DEAD_EXCHANGE_NAME,
    DEAD_QUEUE_NAME,
    MAIN_EXCHANGE,
    MAIN_QUEUE_NAME,
    QUORUM_DELIVERY_LIMIT,
    create_rabbit_broker,
    declare_topology,
)
from payment_processor.infrastructure.persistence.outbox import OutboxRepository
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope
from payment_processor.workers.outbox_loop import OutboxPublisherLoop

pytestmark = [pytest.mark.integration, pytest.mark.resilience]


@pytest.fixture
async def broker(rabbitmq_url: str) -> AsyncIterator[object]:
    instance = create_rabbit_broker(rabbitmq_url)
    await instance.start()
    try:
        await declare_topology(instance)
        await _purge_queues(rabbitmq_url)
        yield instance
    finally:
        await instance.stop()


def _settings(database_url: str, rabbitmq_url: str, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "outbox_poll_interval": 0.1,
        "outbox_claim_ttl": 2.0,
        "outbox_publish_timeout": 1.0,
        "outbox_retry_base_delay": 0.1,
        "outbox_max_retry_delay": 0.2,
        "outbox_publish_concurrency": 4,
        "outbox_batch_size": 10,
    }
    values.update(overrides)
    return build_api_settings(
        database_url,
        rabbitmq_url=rabbitmq_url,
        **values,
    )


async def _purge_queues(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        for name in (MAIN_QUEUE_NAME, DEAD_QUEUE_NAME):
            queue = await channel.declare_queue(name, passive=True)
            await queue.purge()
    finally:
        await connection.close()


async def _queue_message_count(rabbitmq_url: str, queue_name: str) -> int:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(queue_name, passive=True)
        result = queue.declaration_result
        return int(result.message_count or 0)
    finally:
        await connection.close()


async def _get_one_message(rabbitmq_url: str, queue_name: str) -> bytes:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(queue_name, passive=True)
        message = await queue.get(timeout=5)
        body = message.body
        await message.ack()
        return body
    finally:
        await connection.close()


async def _insert_created_event(
    session_factory: async_sessionmaker[AsyncSession],
) -> tuple[object, object]:
    payment = make_new_payment()
    event = make_created_event(payment.id, payment.correlation_id)
    async with transaction_scope(session_factory) as session:
        assert await PaymentRepository(session).insert_idempotent(payment) is not None
        inserted = await OutboxRepository(session).insert_event(event)
        assert inserted is not None
    return payment, event


def _loop(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    broker: object,
) -> OutboxPublisherLoop:
    return OutboxPublisherLoop(
        settings=settings,
        session_factory=session_factory,
        publisher=ConfirmedPublisher(
            broker,  # type: ignore[arg-type]
            timeout_seconds=settings.outbox_publish_timeout,
        ),
        jitter_unit_factory=lambda: 0.0,
    )


async def test_topology_declares_quorum_queues_and_bindings(
    broker: object,
    rabbitmq_url: str,
) -> None:
    del broker
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        main = await channel.declare_queue(
            MAIN_QUEUE_NAME,
            durable=True,
            arguments={
                "x-queue-type": "quorum",
                "x-delivery-limit": QUORUM_DELIVERY_LIMIT,
                "x-dead-letter-exchange": DEAD_EXCHANGE_NAME,
                "x-dead-letter-routing-key": "payments.dead",
                "x-dead-letter-strategy": "at-least-once",
            },
        )
        dead = await channel.declare_queue(
            DEAD_QUEUE_NAME,
            durable=True,
            arguments={"x-queue-type": "quorum"},
        )
        assert main.name == MAIN_QUEUE_NAME
        assert dead.name == DEAD_QUEUE_NAME
    finally:
        await connection.close()


async def test_faststream_confirmed_publish_reaches_main_queue(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    publisher = ConfirmedPublisher(
        broker,  # type: ignore[arg-type]
        timeout_seconds=settings.outbox_publish_timeout,
    )
    payment_id = uuid4()
    event = make_created_event(payment_id, uuid4())
    envelope = parse_event_envelope(event.payload)
    await publisher.publish(envelope)

    body = await _get_one_message(rabbitmq_url, MAIN_QUEUE_NAME)
    received = deserialize_event(body)
    assert received.event_id == event.id
    assert received.payment_id == payment_id
    assert received.event_type is EventType.PAYMENT_CREATED


async def test_unroutable_publish_is_not_confirmed(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    publisher = ConfirmedPublisher(
        broker,  # type: ignore[arg-type]
        timeout_seconds=settings.outbox_publish_timeout,
    )
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
        exchange = await channel.declare_exchange(
            MAIN_EXCHANGE.name,
            aio_pika.ExchangeType.DIRECT,
            durable=True,
            passive=True,
        )
        await queue.unbind(exchange, routing_key="payments.new")
    finally:
        await connection.close()

    envelope = parse_event_envelope(make_created_event(uuid4(), uuid4()).payload)
    with pytest.raises(PublicationFailed):
        await publisher.publish(envelope)

    await declare_topology(broker)  # type: ignore[arg-type]


async def test_outbox_loop_publishes_created_event(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    _payment, event = await _insert_created_event(session_factory)
    published = await _loop(settings, session_factory, broker).publish_available()
    assert published == 1

    row = await postgres_connection.fetchrow(
        "SELECT published_at FROM outbox WHERE id = $1",
        event.id,
    )
    assert row is not None
    assert row["published_at"] is not None
    body = await _get_one_message(rabbitmq_url, MAIN_QUEUE_NAME)
    assert deserialize_event(body).event_id == event.id


async def test_broker_unavailability_keeps_outbox_event(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    settings = _settings(
        migrated_postgres,
        "amqp://payments:payments@127.0.0.1:1/",
    )
    _payment, event = await _insert_created_event(session_factory)
    dead_broker = create_rabbit_broker(settings.rabbitmq_url.get_secret_value())
    failing_loop = OutboxPublisherLoop(
        settings=settings,
        session_factory=session_factory,
        publisher=ConfirmedPublisher(dead_broker, timeout_seconds=1.0),
        jitter_unit_factory=lambda: 0.0,
    )
    processed = await failing_loop.publish_available()
    assert processed == 1
    row = await postgres_connection.fetchrow(
        "SELECT published_at, publish_attempts FROM outbox WHERE id = $1",
        event.id,
    )
    assert row is not None
    assert row["published_at"] is None
    assert row["publish_attempts"] == 1
    del rabbitmq_url


async def test_broker_recovery_publishes_pending_event(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    _payment, event = await _insert_created_event(session_factory)
    async with transaction_scope(session_factory) as session:
        claimed = await OutboxRepository(session).claim_batch(
            batch_size=1,
            claim_ttl_seconds=2,
        )
        token = claimed[0].claim_token
        assert token is not None
        await OutboxRepository(session).schedule_publication_failure(
            event.id,
            token,
            delay_seconds=0,
            last_error="broker_unavailable",
        )

    published = await _loop(settings, session_factory, broker).publish_available()
    assert published == 1
    row = await postgres_connection.fetchrow(
        "SELECT published_at FROM outbox WHERE id = $1",
        event.id,
    )
    assert row is not None
    assert row["published_at"] is not None


async def test_competing_publishers_finalize_each_event_once(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    for _ in range(6):
        await _insert_created_event(session_factory)

    first = _loop(settings, session_factory, broker)
    second = _loop(settings, session_factory, broker)
    await asyncio.gather(first.publish_available(), second.publish_available())

    unpublished = await postgres_connection.fetchval(
        "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"
    )
    published = await postgres_connection.fetchval(
        "SELECT COUNT(*) FROM outbox WHERE published_at IS NOT NULL"
    )
    assert unpublished == 0
    assert published == 6


async def test_expired_claim_can_be_recovered(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    _payment, event = await _insert_created_event(session_factory)
    async with transaction_scope(session_factory) as session:
        claimed = await OutboxRepository(session).claim_batch(
            batch_size=1,
            claim_ttl_seconds=1,
        )
    assert len(claimed) == 1

    async def _reclaimed() -> bool:
        async with transaction_scope(session_factory) as session:
            recovered = await OutboxRepository(session).claim_batch(
                batch_size=1,
                claim_ttl_seconds=5,
            )
            return len(recovered) == 1 and recovered[0].id == event.id

    await wait_until(_reclaimed, timeout_seconds=5, interval=0.2)


async def test_crash_after_confirm_allows_republish(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    _payment, event = await _insert_created_event(session_factory)
    async with transaction_scope(session_factory) as session:
        claimed = await OutboxRepository(session).claim_batch(
            batch_size=1,
            claim_ttl_seconds=1,
        )
    envelope = parse_event_envelope(claimed[0].payload)
    publisher = ConfirmedPublisher(
        broker,  # type: ignore[arg-type]
        timeout_seconds=settings.outbox_publish_timeout,
    )
    await publisher.publish(envelope)

    row = await postgres_connection.fetchrow(
        "SELECT published_at FROM outbox WHERE id = $1",
        event.id,
    )
    assert row is not None
    assert row["published_at"] is None

    async def _republished() -> bool:
        await _loop(settings, session_factory, broker).publish_available()
        published_at = await postgres_connection.fetchval(
            "SELECT published_at FROM outbox WHERE id = $1",
            event.id,
        )
        return published_at is not None

    await wait_until(_republished, timeout_seconds=5, interval=0.2)
    assert await _queue_message_count(rabbitmq_url, MAIN_QUEUE_NAME) >= 1


async def test_unroutable_outbox_event_stays_unpublished(
    broker: object,
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    settings = _settings(migrated_postgres, rabbitmq_url)
    _payment, event = await _insert_created_event(session_factory)
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
        exchange = await channel.declare_exchange(
            MAIN_EXCHANGE.name,
            aio_pika.ExchangeType.DIRECT,
            durable=True,
            passive=True,
        )
        await queue.unbind(exchange, routing_key="payments.new")
    finally:
        await connection.close()

    processed = await _loop(settings, session_factory, broker).publish_available()
    assert processed == 1
    row = await postgres_connection.fetchrow(
        "SELECT published_at, publish_attempts FROM outbox WHERE id = $1",
        event.id,
    )
    await declare_topology(broker)  # type: ignore[arg-type]
    assert row is not None
    assert row["published_at"] is None
    assert row["publish_attempts"] == 1
