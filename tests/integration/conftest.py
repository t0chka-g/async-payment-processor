"""Фикстуры очистки persistence для интеграционных тестов"""

from collections.abc import AsyncIterator

import asyncpg
import pytest
from tests.helpers.cleanup import cleanup_database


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


@pytest.fixture(autouse=True)
async def cleanup_persistence(migrated_postgres: str) -> AsyncIterator[None]:
    """Очищает прикладные таблицы после каждого интеграционного теста"""
    yield
    connection = await asyncpg.connect(migrated_postgres)
    try:
        await cleanup_database(connection)
    finally:
        await connection.close()
