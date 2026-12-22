"""Зависимости API: настройки, аутентификация и correlation context"""

import hashlib
import hmac
from uuid import UUID, uuid4

from fastapi import Request

from payment_processor.api.errors import BadRequestError, UnauthorizedError
from payment_processor.api.schemas import is_valid_idempotency_key
from payment_processor.core.config import Settings


def get_settings(request: Request) -> Settings:
    """Возвращает настройки, сохраненные в приложении"""
    settings = request.app.state.settings
    if not isinstance(settings, Settings):
        raise RuntimeError("Application settings are not configured")
    return settings


def require_api_key(request: Request) -> None:
    """Проверяет заголовок X-API-Key безопасным сравнением

    Raises:
        UnauthorizedError: Если ключ отсутствует или не совпадает
    """
    provided = request.headers.get("X-API-Key")
    expected = get_settings(request).api_key.get_secret_value()
    if provided is None or not api_keys_match(provided, expected):
        raise UnauthorizedError


def require_idempotency_key(request: Request) -> str:
    """Возвращает валидный Idempotency-Key

    Raises:
        BadRequestError: Если заголовок отсутствует или имеет неверный формат
    """
    value = request.headers.get("Idempotency-Key")
    if value is None or not is_valid_idempotency_key(value):
        raise BadRequestError("Missing or malformed Idempotency-Key.")
    return value


def api_keys_match(provided: str, expected: str) -> bool:
    """Сравнивает API-ключи за постоянное время относительно digest"""
    provided_digest = hashlib.sha256(provided.encode("utf-8")).digest()
    expected_digest = hashlib.sha256(expected.encode("utf-8")).digest()
    return hmac.compare_digest(provided_digest, expected_digest)


def resolve_correlation_id(header_value: str | None) -> UUID:
    """Принимает валидный UUID из заголовка либо создает новый идентификатор"""
    if header_value is None:
        return uuid4()
    try:
        return UUID(header_value)
    except ValueError:
        return uuid4()
