"""Структурированное логирование, correlation context и редактирование секретов"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

from payment_processor.core.config import Settings

_correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)
_payment_id: ContextVar[str | None] = ContextVar("payment_id", default=None)
_event_id: ContextVar[str | None] = ContextVar("event_id", default=None)
_operation: ContextVar[str | None] = ContextVar("operation", default=None)
_attempt: ContextVar[int | None] = ContextVar("attempt", default=None)
_generation: ContextVar[int | None] = ContextVar("generation", default=None)

_SECRET_FIELD_NAMES = frozenset(
    {
        "api_key",
        "apikey",
        "authorization",
        "password",
        "secret",
        "token",
        "x-api-key",
        "x_api_key",
    }
)
_URL_CREDENTIALS_RE = re.compile(r"(://[^:/?#\s]+):([^@/?#\s]+)@")
_REDACTED = "***"

_CONTEXT_VARS: dict[str, ContextVar[Any]] = {
    "correlation_id": _correlation_id,
    "payment_id": _payment_id,
    "event_id": _event_id,
    "operation": _operation,
    "attempt": _attempt,
    "generation": _generation,
}


def get_correlation_context() -> dict[str, Any]:
    """Возвращает текущий correlation context без пустых полей"""
    context: dict[str, Any] = {}
    for name, variable in _CONTEXT_VARS.items():
        value = variable.get()
        if value is not None:
            context[name] = value
    return context


@contextmanager
def bind_correlation_context(**values: Any) -> Iterator[None]:
    """Устанавливает correlation context на время блока и восстанавливает его

    Args:
        values: Поля контекста, например correlation_id и payment_id
    """
    tokens: list[tuple[ContextVar[Any], Token[Any]]] = []
    try:
        for name, value in values.items():
            variable = _CONTEXT_VARS.get(name)
            if variable is None:
                raise KeyError(f"Unsupported correlation field: {name}")
            tokens.append((variable, variable.set(value)))
        yield
    finally:
        for variable, token in reversed(tokens):
            variable.reset(token)


def collect_secret_values(settings: Settings) -> tuple[str, ...]:
    """Собирает секретные значения конфигурации для редактирования логов"""
    secrets = [
        settings.api_key.get_secret_value(),
        settings.database_url.get_secret_value(),
        settings.rabbitmq_url.get_secret_value(),
    ]
    database_password = urlsplit(settings.database_url.get_secret_value()).password
    rabbitmq_password = urlsplit(settings.rabbitmq_url.get_secret_value()).password
    if database_password:
        secrets.append(database_password)
    if rabbitmq_password:
        secrets.append(rabbitmq_password)
    return tuple(secret for secret in secrets if secret)


def redact_text(value: str, secrets: Sequence[str] = ()) -> str:
    """Удаляет секреты и учетные данные URL из строки"""
    redacted = _URL_CREDENTIALS_RE.sub(rf"\1:{_REDACTED}@", value)
    for secret in sorted({item for item in secrets if item}, key=len, reverse=True):
        redacted = redacted.replace(secret, _REDACTED)
    return redacted


def redact_value(value: Any, secrets: Sequence[str] = ()) -> Any:
    """Рекурсивно редактирует секреты в структуре лога"""
    if isinstance(value, str):
        return redact_text(value, secrets)
    if isinstance(value, Mapping):
        redacted_mapping: dict[str, Any] = {}
        for key, item in value.items():
            key_text = str(key)
            if key_text.lower() in _SECRET_FIELD_NAMES:
                redacted_mapping[key_text] = _REDACTED
            else:
                redacted_mapping[key_text] = redact_value(item, secrets)
        return redacted_mapping
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [redact_value(item, secrets) for item in value]
    return value


class JsonFormatter(logging.Formatter):
    """Форматирует записи журнала в JSON с correlation-полями"""

    def __init__(self, service: str, secrets: Sequence[str] = ()) -> None:
        super().__init__()
        self._service = service
        self._secrets = tuple(secrets)

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "service": self._service,
            "message": record.getMessage(),
        }
        payload.update(get_correlation_context())

        for field in (
            "correlation_id",
            "payment_id",
            "event_id",
            "operation",
            "attempt",
            "generation",
            "duration_ms",
            "error_code",
        ):
            if hasattr(record, field):
                payload[field] = getattr(record, field)

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        redacted = redact_value(payload, self._secrets)
        if isinstance(redacted.get("message"), str):
            redacted["message"] = redact_text(redacted["message"], self._secrets)
        return json.dumps(redacted, ensure_ascii=False, default=str)


def configure_logging(settings: Settings) -> None:
    """Настраивает JSON-логирование процесса и редактирование секретов"""
    secrets = collect_secret_values(settings)
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(service=settings.service_name, secrets=secrets))

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(settings.log_level)

    # Не допускаем утечку URL с паролем через сторонние логгеры
    logging.getLogger("asyncio").setLevel(logging.WARNING)
