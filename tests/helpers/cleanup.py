"""Детерминированная очистка интеграционной базы данных"""

import asyncpg


async def cleanup_database(connection: asyncpg.Connection) -> None:
    """Удаляет данные из публичных таблиц, сохраняя схему"""
    rows = await connection.fetch(
        """
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = 'public'
        """
    )
    if not rows:
        return

    tables = [row["tablename"] for row in rows if row["tablename"] != "alembic_version"]
    if not tables:
        return

    table_list = ", ".join(f'"{name}"' for name in tables)
    await connection.execute(f"TRUNCATE {table_list} RESTART IDENTITY CASCADE")
