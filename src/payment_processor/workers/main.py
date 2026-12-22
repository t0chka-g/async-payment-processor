"""Точка входа worker-процесса: Outbox publisher и освобождение ресурсов"""

import asyncio
import logging
import signal

from payment_processor.core.config import get_settings
from payment_processor.core.logging import configure_logging
from payment_processor.infrastructure.messaging.publisher import ConfirmedPublisher
from payment_processor.infrastructure.messaging.topology import (
    create_rabbit_broker,
    declare_topology,
)
from payment_processor.infrastructure.persistence.session import (
    create_engine,
    create_session_factory,
)
from payment_processor.workers.outbox_loop import OutboxPublisherLoop

logger = logging.getLogger(__name__)


async def run_worker() -> None:
    """Запускает Outbox publisher до сигнала завершения"""
    settings = get_settings()
    configure_logging(settings)
    engine = create_engine(settings.database_url.get_secret_value())
    session_factory = create_session_factory(engine)
    broker = create_rabbit_broker(settings.rabbitmq_url.get_secret_value())
    loop = OutboxPublisherLoop(
        settings=settings,
        session_factory=session_factory,
        publisher=ConfirmedPublisher(
            broker,
            timeout_seconds=settings.outbox_publish_timeout,
        ),
    )

    stop = asyncio.Event()

    def _request_stop() -> None:
        loop.request_stop()
        stop.set()

    running = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        running.add_signal_handler(sig, _request_stop)

    await broker.start()
    try:
        await declare_topology(broker)
        publisher_task = asyncio.create_task(loop.run())
        await stop.wait()
        loop.request_stop()
        await publisher_task
    finally:
        await broker.stop()
        await engine.dispose()
        logger.info("worker.stopped", extra={"operation": "worker_shutdown"})


def main() -> None:
    """Запускает worker event loop"""
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
