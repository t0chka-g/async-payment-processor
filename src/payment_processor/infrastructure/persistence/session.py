"""Асинхронный engine, фабрика сессий и явные границы транзакций"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, cast

from sqlalchemy.engine import CursorResult, Result
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


def updated_one(result: Result[Any]) -> bool:
    """Проверяет, что условный UPDATE затронул ровно одну строку"""
    cursor = cast(CursorResult[Any], result)
    return cursor.rowcount == 1


def normalize_database_url(database_url: str) -> str:
    """Приводит DATABASE_URL к схеме postgresql+asyncpg"""
    if database_url.startswith("postgresql+asyncpg://"):
        return database_url
    if database_url.startswith("postgresql://"):
        return "postgresql+asyncpg://" + database_url.removeprefix("postgresql://")
    if database_url.startswith("postgres://"):
        return "postgresql+asyncpg://" + database_url.removeprefix("postgres://")
    raise ValueError("DATABASE_URL must use a PostgreSQL scheme")


def create_engine(database_url: str) -> AsyncEngine:
    """Создает async engine с изоляцией READ COMMITTED"""
    return create_async_engine(
        normalize_database_url(database_url),
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=5,
        pool_timeout=30,
        isolation_level="READ COMMITTED",
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Создает фабрику изолированных AsyncSession"""
    return async_sessionmaker(
        engine,
        expire_on_commit=False,
        autoflush=False,
    )


@asynccontextmanager
async def session_scope(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Открывает сессию без самостоятельной фиксации транзакции"""
    session = session_factory()
    try:
        yield session
    finally:
        await session.close()


@asynccontextmanager
async def transaction_scope(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Выполняет работу в явной транзакции с rollback при ошибке"""
    session = session_factory()
    try:
        async with session.begin():
            yield session
    finally:
        await session.close()
