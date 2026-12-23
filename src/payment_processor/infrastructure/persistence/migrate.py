"""Программный запуск Alembic-миграций"""

import os
from pathlib import Path

from alembic import command
from alembic.config import Config

from payment_processor.infrastructure.persistence.session import normalize_database_url


def project_root() -> Path:
    """Находит каталог с alembic.ini и migrations"""
    candidates = (
        Path(__file__).resolve().parents[4],
        Path.cwd(),
        Path("/app"),
    )
    for root in candidates:
        if (root / "alembic.ini").is_file() and (root / "migrations").is_dir():
            return root
    raise RuntimeError("Alembic configuration files were not found")


def alembic_config(database_url: str) -> Config:
    """Собирает конфигурацию Alembic для указанной базы"""
    root = project_root()
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", normalize_database_url(database_url))
    config.set_main_option("script_location", str(root / "migrations"))
    return config


def upgrade_database(database_url: str, revision: str = "head") -> None:
    """Применяет миграции до указанной ревизии"""
    command.upgrade(alembic_config(database_url), revision)


def downgrade_database(database_url: str, revision: str = "base") -> None:
    """Откатывает миграции до указанной ревизии"""
    command.downgrade(alembic_config(database_url), revision)


def main() -> None:
    """Применяет миграции по DATABASE_URL из окружения"""
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise SystemExit("DATABASE_URL is required for migrations")
    upgrade_database(database_url)


if __name__ == "__main__":
    main()
