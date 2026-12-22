"""Композиция зависимостей API-процесса"""

from fastapi import FastAPI

from payment_processor.api.app import create_app
from payment_processor.core.config import get_settings
from payment_processor.core.logging import configure_logging


def create_api_app() -> FastAPI:
    """Создает приложение API с конфигурацией окружения"""
    settings = get_settings()
    configure_logging(settings)
    return create_app(settings)
