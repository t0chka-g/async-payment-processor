"""Инициализация и освобождение ресурсов процесса API"""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payment_processor.core.config import Settings
from payment_processor.core.logging import configure_logging
from payment_processor.infrastructure.persistence.session import (
    create_engine,
    create_session_factory,
)


class ApiResources:
    """Ресурсы API-процесса: engine и фабрика сессий"""

    def __init__(
        self,
        settings: Settings,
        *,
        engine: AsyncEngine | None = None,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
    ) -> None:
        self.settings = settings
        self._owns_engine = engine is None
        self.engine = engine or create_engine(settings.database_url.get_secret_value())
        self.session_factory = session_factory or create_session_factory(self.engine)

    async def ping_database(self) -> None:
        """Проверяет доступность PostgreSQL"""
        async with self.engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    async def dispose(self) -> None:
        """Освобождает engine, если он создан этим процессом"""
        if self._owns_engine:
            await self.engine.dispose()


def initialize_api_resources(
    settings: Settings,
    *,
    engine: AsyncEngine | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> ApiResources:
    """Настраивает логирование и создает ресурсы API"""
    configure_logging(settings)
    return ApiResources(
        settings,
        engine=engine,
        session_factory=session_factory,
    )
