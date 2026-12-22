import asyncio

import asyncpg
import pytest
from tests.helpers.cleanup import cleanup_database

from payment_processor.infrastructure.persistence.migrate import (
    downgrade_database,
    upgrade_database,
)

pytestmark = pytest.mark.integration


async def _table_names(dsn: str) -> set[str]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(
            """
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = 'public'
            """
        )
        return {row["tablename"] for row in rows}
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_clean_upgrade_creates_application_tables(
    postgres_dsn: str,
    migrated_postgres: str,
) -> None:
    tables = await _table_names(migrated_postgres)

    assert "payments" in tables
    assert "outbox" in tables
    assert "alembic_version" in tables
    assert postgres_dsn == migrated_postgres


@pytest.mark.asyncio
async def test_downgrade_and_repeated_upgrade(postgres_dsn: str) -> None:
    connection = await asyncpg.connect(postgres_dsn)
    try:
        await cleanup_database(connection)
    finally:
        await connection.close()

    try:
        await asyncio.to_thread(downgrade_database, postgres_dsn)
        tables_after_downgrade = await _table_names(postgres_dsn)
        assert "payments" not in tables_after_downgrade
        assert "outbox" not in tables_after_downgrade

        await asyncio.to_thread(upgrade_database, postgres_dsn)
        tables_after_upgrade = await _table_names(postgres_dsn)
        assert "payments" in tables_after_upgrade
        assert "outbox" in tables_after_upgrade

        await asyncio.to_thread(upgrade_database, postgres_dsn)
        tables_after_repeat = await _table_names(postgres_dsn)
        assert "payments" in tables_after_repeat
        assert "outbox" in tables_after_repeat
    finally:
        await asyncio.to_thread(upgrade_database, postgres_dsn)
