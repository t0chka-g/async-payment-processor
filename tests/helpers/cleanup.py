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

    table_list = ", ".join(f'"{row["tablename"]}"' for row in rows)
    await connection.execute(f"TRUNCATE {table_list} RESTART IDENTITY CASCADE")
