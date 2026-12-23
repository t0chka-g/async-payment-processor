"""Композиция worker: consumer, Outbox, Recovery и контролируемое завершение"""

import asyncio
import logging
import time
from collections.abc import Callable

from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payment_processor.application.deliver_webhook import DeliverWebhook
from payment_processor.application.handle_event import HandlePaymentEvent
from payment_processor.application.ports import PaymentGateway
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.application.recover_operations import RecoverOperations
from payment_processor.core.config import Settings
from payment_processor.infrastructure.gateway.adapter import EmulatedPaymentGateway
from payment_processor.infrastructure.gateway.emulator import GatewayEmulator
from payment_processor.infrastructure.messaging.consumer import PaymentConsumer
from payment_processor.infrastructure.messaging.publisher import ConfirmedPublisher
from payment_processor.infrastructure.messaging.topology import (
    create_rabbit_broker,
    declare_topology,
)
from payment_processor.infrastructure.persistence.session import (
    create_engine,
    create_session_factory,
)
from payment_processor.infrastructure.persistence.uow import (
    SqlAlchemyProcessingPayments,
    SqlAlchemyRecoveryStore,
    SqlAlchemyWebhookPayments,
)
from payment_processor.infrastructure.webhook.client import WebhookHttpClient
from payment_processor.workers.health import (
    clear_ready,
    mark_ready,
    ping_broker,
    ping_database,
)
from payment_processor.workers.outbox_loop import OutboxPublisherLoop
from payment_processor.workers.recovery_loop import RecoveryLoop

logger = logging.getLogger(__name__)


class WorkerRuntime:
    """Собирает зависимости worker и управляет жизненным циклом фоновых задач"""

    def __init__(
        self,
        settings: Settings,
        *,
        gateway: PaymentGateway | None = None,
        webhook_client: WebhookHttpClient | None = None,
        engine: AsyncEngine | None = None,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        broker: RabbitBroker | None = None,
    ) -> None:
        self._settings = settings
        self._owns_engine = engine is None
        self._owns_webhook_client = webhook_client is None
        self.engine = engine or create_engine(settings.database_url.get_secret_value())
        self.session_factory = session_factory or create_session_factory(self.engine)
        self.broker = broker or create_rabbit_broker(
            settings.rabbitmq_url.get_secret_value(),
            graceful_timeout=settings.shutdown_deadline,
        )
        self._webhook_client = webhook_client or WebhookHttpClient(settings)
        processing_payments = SqlAlchemyProcessingPayments(self.session_factory)
        webhook_payments = SqlAlchemyWebhookPayments(self.session_factory)
        resolved_gateway = gateway or EmulatedPaymentGateway(
            GatewayEmulator.from_settings(settings)
        )
        publisher = ConfirmedPublisher(
            self.broker,
            timeout_seconds=settings.outbox_publish_timeout,
        )
        handler = HandlePaymentEvent(
            ProcessPayment(
                processing_payments,
                resolved_gateway,
                lease_ttl_seconds=settings.processing_lease_ttl,
                retry_base_delay=settings.retry_base_delay,
            ),
            processing_payments,
            DeliverWebhook(
                webhook_payments,
                self._webhook_client,
                lease_ttl_seconds=settings.webhook_lease_ttl,
                retry_base_delay=settings.retry_base_delay,
            ),
            dead_letters=publisher,
        )
        self.consumer = PaymentConsumer(
            handler,
            prefetch=settings.consumer_prefetch,
            concurrency=settings.consumer_concurrency,
        )
        self.consumer.register(self.broker)
        self.outbox_loop = OutboxPublisherLoop(
            settings=settings,
            session_factory=self.session_factory,
            publisher=publisher,
        )
        self.recovery_loop = RecoveryLoop(
            settings=settings,
            recover=RecoverOperations(
                SqlAlchemyRecoveryStore(self.session_factory),
                batch_size=settings.recovery_batch_size,
            ),
        )
        self._stop = asyncio.Event()
        self._started = False
        self._closed = False
        self._failure: BaseException | None = None
        self._tasks: dict[str, asyncio.Task[None]] = {}

    @property
    def started(self) -> bool:
        """Показывает, что worker запустил фоновые циклы"""
        return self._started

    def request_stop(self) -> None:
        """Останавливает прием новых операций и фоновый polling"""
        self.consumer.request_stop()
        self.outbox_loop.request_stop()
        self.recovery_loop.request_stop()
        self._stop.set()

    async def start(self) -> None:
        """Подключает брокер, объявляет topology и запускает циклы"""
        if self._started:
            raise RuntimeError("Worker is already started")
        clear_ready()
        await ping_database(self.engine)
        await ping_broker(self._settings.rabbitmq_url.get_secret_value())
        await self.broker.start()
        await declare_topology(self.broker)
        self._tasks = {
            "outbox": asyncio.create_task(self.outbox_loop.run(), name="outbox-loop"),
            "recovery": asyncio.create_task(
                self.recovery_loop.run(),
                name="recovery-loop",
            ),
        }
        for name, task in self._tasks.items():
            task.add_done_callback(self._on_task_done(name))
        self._started = True
        mark_ready()
        logger.info("worker.started", extra={"operation": "worker_start"})

    async def wait(self) -> None:
        """Ждет сигнал остановки или отказ критической фоновой задачи"""
        await self._stop.wait()
        if self._failure is not None:
            raise RuntimeError("Critical worker task failed") from self._failure

    async def shutdown(self) -> None:
        """Останавливает работу, дренирует операции и закрывает ресурсы"""
        if self._closed:
            return
        self.request_stop()
        clear_ready()
        deadline_at = time.monotonic() + self._settings.shutdown_deadline
        drained = await self.consumer.drain(self._remaining(deadline_at))
        if not drained:
            logger.warning(
                "worker.drain_timeout",
                extra={"operation": "worker_shutdown"},
            )
        await self._stop_background_tasks(self._remaining(deadline_at))
        try:
            await self.broker.stop()
        finally:
            if self._owns_webhook_client:
                await self._webhook_client.aclose()
            if self._owns_engine:
                await self.engine.dispose()
            self._closed = True
            self._started = False
            logger.info("worker.stopped", extra={"operation": "worker_shutdown"})

    async def is_ready(self) -> bool:
        """Проверяет живость циклов и доступность PostgreSQL с RabbitMQ"""
        if not self._started or self._stop.is_set() or self._failure is not None:
            return False
        if any(task.done() for task in self._tasks.values()):
            return False
        try:
            await ping_database(self.engine)
            await ping_broker(self._settings.rabbitmq_url.get_secret_value())
        except Exception:
            return False
        return True

    def _on_task_done(self, name: str) -> Callable[[asyncio.Task[None]], None]:
        """Возвращает callback наблюдения за критической фоновой задачей"""

        def _callback(task: asyncio.Task[None]) -> None:
            if self._stop.is_set():
                return
            if task.cancelled():
                error: BaseException = RuntimeError(f"{name} loop was cancelled")
            else:
                error = task.exception() or RuntimeError(
                    f"{name} loop exited unexpectedly"
                )
            logger.error(
                "worker.task_failed",
                extra={
                    "operation": "worker_supervise",
                    "error_code": type(error).__name__,
                },
            )
            self._failure = error
            self.request_stop()

        return _callback

    async def _stop_background_tasks(self, deadline: float) -> None:
        """Дожидается Outbox и Recovery в пределах shutdown deadline"""
        tasks = [task for task in self._tasks.values() if not task.done()]
        if not tasks:
            return
        _done, pending = await asyncio.wait(tasks, timeout=max(deadline, 0.0))
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    @staticmethod
    def _remaining(deadline_at: float) -> float:
        """Возвращает оставшееся время до shutdown deadline"""
        return max(0.0, deadline_at - time.monotonic())
