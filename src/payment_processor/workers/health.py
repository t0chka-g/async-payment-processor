"""Проверки готовности worker без публикации бизнес-API"""

import os
from pathlib import Path

import aio_pika
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

DEFAULT_READY_FILE = "/tmp/payment-processor-worker.ready"


def ready_file_path() -> Path:
    """Возвращает путь маркера готовности worker"""
    configured = os.environ.get("WORKER_READY_FILE", DEFAULT_READY_FILE)
    return Path(configured)


def mark_ready() -> None:
    """Создает маркер готовности после успешного запуска"""
    path = ready_file_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("ready\n", encoding="utf-8")


def clear_ready() -> None:
    """Удаляет маркер готовности при остановке"""
    ready_file_path().unlink(missing_ok=True)


def is_marked_ready() -> bool:
    """Проверяет наличие маркера готовности"""
    return ready_file_path().is_file()


async def ping_database(engine: AsyncEngine) -> None:
    """Проверяет доступность PostgreSQL"""
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1"))


async def ping_broker(rabbitmq_url: str, *, timeout_seconds: float = 5.0) -> None:
    """Проверяет доступность RabbitMQ"""
    connection = await aio_pika.connect(rabbitmq_url, timeout=timeout_seconds)
    await connection.close()
