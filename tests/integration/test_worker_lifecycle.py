"""Композиция worker, readiness и graceful shutdown на реальной инфраструктуре"""

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import aio_pika
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.api import build_api_settings
from tests.helpers.payments import make_new_payment
from tests.helpers.polling import wait_until
from tests.integration.test_consumer import ControllableGateway

from payment_processor.application.events import (
    EventType,
    build_event_envelope,
)
from payment_processor.core.config import Settings
from payment_processor.domain.enums import PaymentStatus
from payment_processor.infrastructure.messaging.publisher import ConfirmedPublisher
from payment_processor.infrastructure.messaging.topology import (
    MAIN_QUEUE_NAME,
    create_rabbit_broker,
    declare_topology,
)
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope
from payment_processor.workers.health import is_marked_ready
from payment_processor.workers.runtime import WorkerRuntime

pytestmark = [pytest.mark.integration, pytest.mark.resilience]


def _settings(
    database_url: str,
    rabbitmq_url: str,
    **overrides: object,
) -> Settings:
    values: dict[str, object] = {
        "gateway_min_delay": 0.0,
        "gateway_max_delay": 0.0,
        "processing_lease_ttl": 6.0,
        "webhook_timeout": 3.0,
        "webhook_connect_timeout": 1.0,
        "webhook_read_timeout": 2.0,
        "webhook_lease_ttl": 9.0,
        "shutdown_deadline": 5.0,
        "outbox_poll_interval": 0.1,
        "recovery_poll_interval": 0.2,
        "consumer_concurrency": 1,
        "consumer_prefetch": 2,
        "webhook_allow_http": True,
    }
    values.update(overrides)
    return build_api_settings(
        database_url,
        rabbitmq_url=rabbitmq_url,
        **values,
    )


async def _insert_payment(session_factory: async_sessionmaker[AsyncSession]) -> UUID:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        created = await PaymentRepository(session).insert_idempotent(payment)
        assert created is not None
    return payment.id


async def _publish_created(rabbitmq_url: str, payment_id: UUID) -> None:
    broker = create_rabbit_broker(rabbitmq_url, graceful_timeout=0.5)
    await broker.start()
    try:
        await declare_topology(broker)
        envelope = build_event_envelope(
            event_id=uuid4(),
            event_type=EventType.PAYMENT_CREATED,
            occurred_at=datetime.now(UTC),
            payment_id=payment_id,
            correlation_id=uuid4(),
        )
        publisher = ConfirmedPublisher(broker, timeout_seconds=5.0)
        await publisher.publish(envelope)
    finally:
        await broker.stop()


async def _queue_message_count(rabbitmq_url: str) -> int:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
        return int(queue.declaration_result.message_count or 0)
    finally:
        await connection.close()


async def _purge_main_queue(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(MAIN_QUEUE_NAME, passive=True)
        await queue.purge()
    finally:
        await connection.close()


async def test_worker_processes_payment_and_shuts_down(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WORKER_READY_FILE", str(tmp_path / "worker.ready"))
    settings = _settings(migrated_postgres, rabbitmq_url)
    gateway = ControllableGateway()
    runtime = WorkerRuntime(settings, gateway=gateway)
    await runtime.start()
    try:
        assert await runtime.is_ready() is True
        assert is_marked_ready() is True
        payment_id = await _insert_payment(session_factory)
        await _publish_created(rabbitmq_url, payment_id)

        async def _terminal() -> bool:
            async with transaction_scope(session_factory) as session:
                loaded = await PaymentRepository(session).get_by_id(payment_id)
            return loaded is not None and loaded.status is PaymentStatus.SUCCEEDED

        await wait_until(
            _terminal, timeout_seconds=8, message="Payment was not processed"
        )
        runtime.request_stop()
        await runtime.wait()
    finally:
        await runtime.shutdown()
        await _purge_main_queue(rabbitmq_url)

    assert is_marked_ready() is False
    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment_id)
    assert loaded is not None
    assert loaded.status is PaymentStatus.SUCCEEDED


async def test_worker_shutdown_keeps_unfinished_message_available(
    rabbitmq_url: str,
    migrated_postgres: str,
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WORKER_READY_FILE", str(tmp_path / "worker.ready"))
    settings = _settings(migrated_postgres, rabbitmq_url, shutdown_deadline=2.0)
    started = asyncio.Event()
    release = asyncio.Event()
    gateway = ControllableGateway(started=started, release=release)
    runtime = WorkerRuntime(settings, gateway=gateway)
    await _purge_main_queue(rabbitmq_url)
    await runtime.start()
    payment_id = await _insert_payment(session_factory)
    try:
        await _publish_created(rabbitmq_url, payment_id)
        await asyncio.wait_for(started.wait(), timeout=5)
        runtime.request_stop()
        await asyncio.wait_for(runtime.shutdown(), timeout=8)
    finally:
        release.set()
        await runtime.shutdown()

    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment_id)
    assert loaded is not None
    if loaded.status is PaymentStatus.PENDING:

        async def _available() -> bool:
            return await _queue_message_count(rabbitmq_url) >= 1

        await wait_until(
            _available,
            timeout_seconds=5,
            message="Unfinished message was not returned to the queue",
        )
    await _purge_main_queue(rabbitmq_url)


async def test_worker_critical_task_failure_stops_runtime(
    rabbitmq_url: str,
    migrated_postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WORKER_READY_FILE", str(tmp_path / "worker.ready"))
    settings = _settings(migrated_postgres, rabbitmq_url)
    runtime = WorkerRuntime(settings, gateway=ControllableGateway())
    await runtime.start()
    try:
        runtime._tasks["outbox"].cancel()
        with pytest.raises(RuntimeError, match="Critical worker task failed"):
            await asyncio.wait_for(runtime.wait(), timeout=3)
    finally:
        await runtime.shutdown()
