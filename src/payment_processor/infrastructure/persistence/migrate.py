"""Программный запуск Alembic-миграций"""

from pathlib import Path

from alembic import command
from alembic.config import Config

from payment_processor.infrastructure.persistence.session import normalize_database_url

_PROJECT_ROOT = Path(__file__).resolve().parents[4]


def alembic_config(database_url: str) -> Config:
    """Собирает конфигурацию Alembic для указанной базы"""
    config = Config(str(_PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", normalize_database_url(database_url))
    config.set_main_option("script_location", str(_PROJECT_ROOT / "migrations"))
    return config


def upgrade_database(database_url: str, revision: str = "head") -> None:
    """Применяет миграции до указанной ревизии"""
    command.upgrade(alembic_config(database_url), revision)


def downgrade_database(database_url: str, revision: str = "base") -> None:
    """Откатывает миграции до указанной ревизии"""
    command.downgrade(alembic_config(database_url), revision)
