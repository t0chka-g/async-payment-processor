"""Точка входа worker-процесса: consumer, Outbox, Recovery и shutdown"""

import asyncio
import logging
import signal

from payment_processor.core.config import get_settings
from payment_processor.core.logging import configure_logging
from payment_processor.workers.runtime import WorkerRuntime

logger = logging.getLogger(__name__)


async def run_worker() -> None:
    """Запускает worker до сигнала завершения или критического отказа"""
    settings = get_settings()
    configure_logging(settings)
    runtime = WorkerRuntime(settings)
    running = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        running.add_signal_handler(sig, runtime.request_stop)

    try:
        await runtime.start()
        await runtime.wait()
    finally:
        await runtime.shutdown()


def main() -> None:
    """Запускает worker event loop"""
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
