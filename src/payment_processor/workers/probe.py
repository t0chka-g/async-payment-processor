"""CLI healthcheck worker: маркер готовности, PostgreSQL и RabbitMQ"""

import asyncio
import sys

from payment_processor.core.config import get_settings
from payment_processor.infrastructure.persistence.session import create_engine
from payment_processor.workers.health import is_marked_ready, ping_broker, ping_database


async def check_worker_health() -> None:
    """Проверяет готовность worker без раскрытия секретов"""
    if not is_marked_ready():
        raise RuntimeError("Worker is not ready")
    settings = get_settings()
    engine = create_engine(settings.database_url.get_secret_value())
    try:
        await ping_database(engine)
        await ping_broker(settings.rabbitmq_url.get_secret_value())
    finally:
        await engine.dispose()


def main() -> None:
    """Возвращает код 0 только при живом и готовом worker"""
    try:
        asyncio.run(check_worker_health())
    except Exception:
        sys.exit(1)


if __name__ == "__main__":
    main()
