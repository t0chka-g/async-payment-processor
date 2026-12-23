"""Сборка полного API+worker стека для детерминированных E2E-сценариев"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from uuid import UUID

import aio_pika
import asyncpg
from httpx import ASGITransport, AsyncClient
from tests.helpers.api import TEST_API_KEY, api_headers, build_api_settings
from tests.helpers.cleanup import cleanup_database
from tests.helpers.polling import wait_until
from tests.helpers.webhook import LocalWebhookReceiver

from payment_processor.api.app import create_app
from payment_processor.application.ports import PaymentGateway
from payment_processor.core.config import Settings
from payment_processor.domain.enums import PaymentStatus
from payment_processor.infrastructure.messaging.topology import (
    DEAD_QUEUE_NAME,
    MAIN_QUEUE_NAME,
)
from payment_processor.infrastructure.persistence.session import (
    create_engine,
    create_session_factory,
)
from payment_processor.workers.runtime import WorkerRuntime


class FixedGateway:
    """Возвращает заранее заданный терминальный статус без вероятностного ожидания"""

    def __init__(self, status: PaymentStatus = PaymentStatus.SUCCEEDED) -> None:
        self.status = status
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        return self.status


class FailingGateway:
    """Шлюз, который всегда завершается технической ошибкой"""

    def __init__(self) -> None:
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        raise TimeoutError("gateway timeout")


class ControllableGateway:
    """Шлюз, который удерживает процессинг до внешнего сигнала"""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        self.started.set()
        await self.release.wait()
        return PaymentStatus.SUCCEEDED


def e2e_settings(database_url: str, rabbitmq_url: str, **overrides: object) -> Settings:
    """Собирает ускоренные, но инвариантно валидные настройки E2E"""
    values: dict[str, object] = {
        "gateway_min_delay": 0.0,
        "gateway_max_delay": 0.0,
        "processing_lease_ttl": 8.0,
        "webhook_timeout": 3.0,
        "webhook_connect_timeout": 1.0,
        "webhook_read_timeout": 2.0,
        "webhook_lease_ttl": 9.0,
        "shutdown_deadline": 5.0,
        "outbox_poll_interval": 0.1,
        "outbox_retry_base_delay": 0.1,
        "outbox_max_retry_delay": 0.2,
        "recovery_poll_interval": 0.2,
        "retry_base_delay": 0.2,
        "consumer_concurrency": 1,
        "consumer_prefetch": 2,
        "webhook_allow_http": True,
        "webhook_allowed_hosts": "127.0.0.1",
    }
    values.update(overrides)
    return build_api_settings(
        database_url,
        rabbitmq_url=rabbitmq_url,
        **values,
    )


@dataclass
class E2EStack:
    """Полный стек: HTTP API, worker runtime и доступ к PostgreSQL"""

    client: AsyncClient
    runtime: WorkerRuntime
    settings: Settings
    database_url: str
    rabbitmq_url: str
    gateway: PaymentGateway

    async def create_payment(
        self,
        webhook_url: str,
        *,
        idempotency_key: str,
    ) -> dict[str, object]:
        """Создает платеж через публичный POST и возвращает JSON"""
        response = await self.client.post(
            "/api/v1/payments",
            headers=api_headers(idempotency_key=idempotency_key),
            json={
                "amount": "1500.00",
                "currency": "RUB",
                "description": "E2E payment",
                "metadata": {"source": "e2e"},
                "webhook_url": webhook_url,
            },
        )
        assert response.status_code == 202, response.text
        payload = response.json()
        assert isinstance(payload, dict)
        return payload

    async def get_payment(self, payment_id: str) -> dict[str, object]:
        """Читает публичное состояние платежа"""
        response = await self.client.get(
            f"/api/v1/payments/{payment_id}",
            headers={"X-API-Key": TEST_API_KEY},
        )
        assert response.status_code == 200, response.text
        payload = response.json()
        assert isinstance(payload, dict)
        return payload

    async def wait_payment(
        self,
        payment_id: str,
        *,
        status: str | None = None,
        webhook_status: str | None = None,
        timeout_seconds: float = 12.0,
    ) -> dict[str, object]:
        """Ждет публичный статус платежа и webhook"""
        latest: dict[str, object] = {}

        async def _ready() -> bool:
            nonlocal latest
            latest = await self.get_payment(payment_id)
            status_matches = status is None or latest.get("status") == status
            webhook_matches = (
                webhook_status is None or latest.get("webhook_status") == webhook_status
            )
            return status_matches and webhook_matches

        await wait_until(
            _ready,
            timeout_seconds=timeout_seconds,
            message=f"Payment {payment_id} did not reach expected state",
        )
        return latest

    async def fetch_payment_row(self, payment_id: str) -> asyncpg.Record:
        """Читает техническую строку платежа напрямую из PostgreSQL"""
        connection = await asyncpg.connect(self.database_url)
        try:
            row = await connection.fetchrow(
                """
                SELECT status, webhook_status, webhook_attempts,
                       processing_attempts, processing_exhausted_at,
                       webhook_event_id
                FROM payments
                WHERE id = $1::uuid
                """,
                payment_id,
            )
        finally:
            await connection.close()
        assert row is not None
        return row

    async def unpublished_outbox_count(self) -> int:
        """Считает неопубликованные Outbox-события"""
        connection = await asyncpg.connect(self.database_url)
        try:
            value = await connection.fetchval(
                "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"
            )
        finally:
            await connection.close()
        return int(value or 0)

    async def restart_worker(self) -> None:
        """Останавливает worker и поднимает новый runtime на той же инфраструктуре"""
        await self.runtime.shutdown()
        self.runtime = WorkerRuntime(self.settings, gateway=self.gateway)
        await self.runtime.start()


async def purge_broker_queues(rabbitmq_url: str) -> None:
    """Очищает рабочие очереди после сценария"""
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        for name in (MAIN_QUEUE_NAME, DEAD_QUEUE_NAME):
            try:
                queue = await channel.declare_queue(name, passive=True)
            except Exception:
                continue
            await queue.purge()
    finally:
        await connection.close()


async def queue_message_count(rabbitmq_url: str, queue_name: str) -> int:
    """Возвращает число сообщений в очереди"""
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(queue_name, passive=True)
        return int(queue.declaration_result.message_count or 0)
    finally:
        await connection.close()


async def read_dlq_payloads(rabbitmq_url: str) -> list[bytes]:
    """Читает и подтверждает все доступные сообщения DLQ"""
    connection = await aio_pika.connect_robust(rabbitmq_url)
    payloads: list[bytes] = []
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(DEAD_QUEUE_NAME, passive=True)
        while True:
            message = await queue.get(fail=False, timeout=1)
            if message is None:
                break
            payloads.append(message.body)
            await message.ack()
    finally:
        await connection.close()
    return payloads


@asynccontextmanager
async def running_e2e_stack(
    *,
    database_url: str,
    rabbitmq_url: str,
    gateway: PaymentGateway,
    receiver: LocalWebhookReceiver,
    start_worker: bool = True,
    **settings_overrides: object,
) -> AsyncIterator[E2EStack]:
    """Поднимает API и worker поверх реальных PostgreSQL и RabbitMQ"""
    settings = e2e_settings(database_url, rabbitmq_url, **settings_overrides)
    engine = create_engine(database_url)
    session_factory = create_session_factory(engine)
    app = create_app(settings, engine=engine, session_factory=session_factory)
    runtime = WorkerRuntime(settings, gateway=gateway)
    transport = ASGITransport(app=app)
    try:
        if start_worker:
            await runtime.start()
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=transport, base_url="http://test") as client,
        ):
            stack = E2EStack(
                client=client,
                runtime=runtime,
                settings=settings,
                database_url=database_url,
                rabbitmq_url=rabbitmq_url,
                gateway=gateway,
            )
            try:
                yield stack
            finally:
                await stack.runtime.shutdown()
    finally:
        await engine.dispose()
        connection = await asyncpg.connect(database_url)
        try:
            await cleanup_database(connection)
        finally:
            await connection.close()
        with suppress(Exception):
            await purge_broker_queues(rabbitmq_url)
    del receiver
