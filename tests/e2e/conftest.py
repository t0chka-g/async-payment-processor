"""Фикстуры очистки persistence для E2E-тестов"""

from collections.abc import AsyncIterator

import asyncpg
import pytest
from tests.helpers.cleanup import cleanup_database


@pytest.fixture(autouse=True)
async def cleanup_e2e_persistence(migrated_postgres: str) -> AsyncIterator[None]:
    """Очищает прикладные таблицы после каждого E2E-теста"""
    yield
    connection = await asyncpg.connect(migrated_postgres)
    try:
        await cleanup_database(connection)
    finally:
        await connection.close()
