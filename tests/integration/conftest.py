"""Фикстуры реальных PostgreSQL и RabbitMQ для интеграционных тестов"""

import os
from collections.abc import AsyncIterator, Iterator
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy
from tests.helpers.cleanup import cleanup_database

from payment_processor.infrastructure.persistence.migrate import upgrade_database
from payment_processor.infrastructure.persistence.session import (
    create_engine,
    create_session_factory,
)

POSTGRES_IMAGE = "postgres:16"
RABBITMQ_IMAGE = "rabbitmq:4.1-management"
RABBITMQ_USER = "guest"
RABBITMQ_PASSWORD = "guest"


def _to_asyncpg_dsn(url: str) -> str:
    """Преобразует URL контейнера в DSN asyncpg"""
    parsed = urlsplit(url)
    return urlunsplit(("postgresql", parsed.netloc, parsed.path, parsed.query, ""))


@pytest.fixture(scope="session")
def postgres_dsn() -> Iterator[str]:
    """Возвращает DSN PostgreSQL из окружения или testcontainers"""
    configured = os.getenv("INTEGRATION_DATABASE_URL")
    if configured:
        yield _to_asyncpg_dsn(configured)
        return

    with PostgresContainer(POSTGRES_IMAGE) as container:
        yield _to_asyncpg_dsn(container.get_connection_url())


@pytest.fixture(scope="session")
def rabbitmq_url() -> Iterator[str]:
    """Возвращает URL RabbitMQ из окружения или testcontainers"""
    configured = os.getenv("INTEGRATION_RABBITMQ_URL")
    if configured:
        yield configured
        return

    container = (
        DockerContainer(RABBITMQ_IMAGE)
        .with_exposed_ports(5672)
        .with_env("RABBITMQ_DEFAULT_USER", RABBITMQ_USER)
        .with_env("RABBITMQ_DEFAULT_PASS", RABBITMQ_PASSWORD)
        .waiting_for(
            LogMessageWaitStrategy("Server startup complete").with_startup_timeout(90)
        )
    )
    container.start()
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(5672)
        yield f"amqp://{RABBITMQ_USER}:{RABBITMQ_PASSWORD}@{host}:{port}/"
    finally:
        container.stop()


@pytest.fixture(scope="session")
def migrated_postgres(postgres_dsn: str) -> str:
    """Применяет Alembic-миграции к интеграционной базе"""
    upgrade_database(postgres_dsn)
    return postgres_dsn


@pytest.fixture
async def postgres_connection(
    migrated_postgres: str,
) -> AsyncIterator[asyncpg.Connection]:
    """Открывает соединение PostgreSQL и очищает публичные таблицы после теста"""
    connection = await asyncpg.connect(migrated_postgres)
    try:
        yield connection
    finally:
        await cleanup_database(connection)
        await connection.close()


@pytest.fixture
async def db_engine(migrated_postgres: str) -> AsyncIterator[AsyncEngine]:
    """Создает engine для интеграционных тестов persistence"""
    engine = create_engine(migrated_postgres)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def session_factory(
    db_engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    """Возвращает фабрику сессий поверх тестового engine"""
    return create_session_factory(db_engine)


@pytest.fixture(autouse=True)
async def cleanup_persistence(migrated_postgres: str) -> AsyncIterator[None]:
    """Очищает прикладные таблицы после каждого интеграционного теста"""
    yield
    connection = await asyncpg.connect(migrated_postgres)
    try:
        await cleanup_database(connection)
    finally:
        await connection.close()
