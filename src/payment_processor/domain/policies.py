"""Политики retry, бюджета попыток, классификации ошибок и eligibility"""

from datetime import datetime
from uuid import UUID

from payment_processor.domain.enums import (
    ErrorCategory,
    PaymentStatus,
    WebhookStatus,
)
from payment_processor.domain.transitions import is_terminal_payment_status

MAX_ATTEMPTS = 3

ERROR_GATEWAY_DECLINED = "gateway_declined"
ERROR_GATEWAY_TIMEOUT = "gateway_timeout"
ERROR_DATABASE_UNAVAILABLE = "database_unavailable"
ERROR_BROKER_UNAVAILABLE = "broker_unavailable"
ERROR_WEBHOOK_TIMEOUT = "webhook_timeout"
ERROR_WEBHOOK_NETWORK = "webhook_network_error"
ERROR_WEBHOOK_HTTP_408 = "webhook_http_408"
ERROR_WEBHOOK_HTTP_429 = "webhook_http_429"
ERROR_WEBHOOK_HTTP_5XX = "webhook_http_5xx"
ERROR_WEBHOOK_HTTP_4XX = "webhook_http_4xx"
ERROR_WEBHOOK_HTTP_3XX = "webhook_http_3xx"
ERROR_FORBIDDEN_WEBHOOK_DESTINATION = "forbidden_webhook_destination"
ERROR_INVALID_EVENT_SCHEMA = "invalid_event_schema"
ERROR_UNSUPPORTED_EVENT_VERSION = "unsupported_event_version"
ERROR_PAYMENT_MISSING = "payment_missing"
ERROR_INVALID_WEBHOOK_NOTIFICATION = "invalid_webhook_notification"

_ERROR_CATEGORIES: dict[str, ErrorCategory] = {
    ERROR_GATEWAY_DECLINED: ErrorCategory.BUSINESS,
    ERROR_GATEWAY_TIMEOUT: ErrorCategory.TRANSIENT,
    ERROR_DATABASE_UNAVAILABLE: ErrorCategory.TRANSIENT,
    ERROR_BROKER_UNAVAILABLE: ErrorCategory.TRANSIENT,
    ERROR_WEBHOOK_TIMEOUT: ErrorCategory.TRANSIENT,
    ERROR_WEBHOOK_NETWORK: ErrorCategory.TRANSIENT,
    ERROR_WEBHOOK_HTTP_408: ErrorCategory.TRANSIENT,
    ERROR_WEBHOOK_HTTP_429: ErrorCategory.TRANSIENT,
    ERROR_WEBHOOK_HTTP_5XX: ErrorCategory.TRANSIENT,
    ERROR_WEBHOOK_HTTP_4XX: ErrorCategory.PERMANENT,
    ERROR_WEBHOOK_HTTP_3XX: ErrorCategory.PERMANENT,
    ERROR_FORBIDDEN_WEBHOOK_DESTINATION: ErrorCategory.PERMANENT,
    ERROR_INVALID_EVENT_SCHEMA: ErrorCategory.PERMANENT,
    ERROR_UNSUPPORTED_EVENT_VERSION: ErrorCategory.PERMANENT,
    ERROR_PAYMENT_MISSING: ErrorCategory.PERMANENT,
    ERROR_INVALID_WEBHOOK_NOTIFICATION: ErrorCategory.PERMANENT,
}


def retry_delay_seconds(completed_attempts: int, base_delay: float) -> float:
    """Возвращает задержку перед следующей попыткой после completed_attempts

    Args:
        completed_attempts: Число уже начатых попыток
        base_delay: Базовая задержка перед второй попыткой

    Returns:
        Задержка в секундах; 0 для еще не начатой первой попытки
    """
    if completed_attempts <= 0:
        return 0.0
    return float(base_delay * (2 ** (completed_attempts - 1)))


def outbox_retry_delay_seconds(
    failed_attempts: int,
    *,
    base_delay: float,
    max_delay: float,
    jitter_unit: float | None = None,
) -> float:
    """Считает capped exponential backoff публикации Outbox

    Args:
        failed_attempts: Число неудачных попыток публикации, начиная с 1
        base_delay: Базовая задержка
        max_delay: Верхняя граница задержки
        jitter_unit: Доля equal jitter в диапазоне [0, 1]; None отключает jitter

    Returns:
        Задержка до следующей публикации
    """
    if failed_attempts < 1:
        raise ValueError("failed_attempts must be >= 1")
    if jitter_unit is not None and not 0.0 <= jitter_unit <= 1.0:
        raise ValueError("jitter_unit must be between 0 and 1")

    exponent = failed_attempts - 1
    delay: float = min(base_delay * float(2**exponent), max_delay)
    if jitter_unit is None:
        return delay
    half = delay / 2.0
    return half + half * jitter_unit


def has_remaining_attempts(
    attempts: int,
    max_attempts: int = MAX_ATTEMPTS,
) -> bool:
    """Показывает, что бюджет начатых попыток еще не исчерпан"""
    return attempts < max_attempts


def is_attempt_budget_exhausted(
    attempts: int,
    max_attempts: int = MAX_ATTEMPTS,
) -> bool:
    """Показывает, что новые попытки операции больше нельзя начинать"""
    return attempts >= max_attempts


def classify_error(error_code: str) -> ErrorCategory:
    """Классифицирует стабильный код ошибки

    Args:
        error_code: Стабильный код ошибки

    Returns:
        Категория ошибки

    Raises:
        ValueError: Если код неизвестен
    """
    try:
        return _ERROR_CATEGORIES[error_code]
    except KeyError as exc:
        raise ValueError(f"Unknown error code: {error_code}") from exc


def classify_webhook_http_status(status_code: int) -> ErrorCategory | None:
    """Классифицирует HTTP-ответ webhook

    Args:
        status_code: HTTP-статус ответа

    Returns:
        None для успешного 2xx, иначе категория ошибки
    """
    if 200 <= status_code <= 299:
        return None
    if status_code in {408, 429} or status_code >= 500:
        return ErrorCategory.TRANSIENT
    if 300 <= status_code <= 499:
        return ErrorCategory.PERMANENT
    return ErrorCategory.PERMANENT


def webhook_http_error_code(status_code: int) -> str:
    """Возвращает стабильный код ошибки для HTTP-статуса webhook"""
    if status_code in {408, 429}:
        if status_code == 408:
            return ERROR_WEBHOOK_HTTP_408
        return ERROR_WEBHOOK_HTTP_429
    if status_code >= 500:
        return ERROR_WEBHOOK_HTTP_5XX
    if 400 <= status_code <= 499:
        return ERROR_WEBHOOK_HTTP_4XX
    if 300 <= status_code <= 399:
        return ERROR_WEBHOOK_HTTP_3XX
    return ERROR_WEBHOOK_HTTP_4XX


def retry_deadline_reached(deadline: datetime | None, now: datetime) -> bool:
    """Показывает, что retry-gate отсутствует или уже наступил"""
    return deadline is None or deadline <= now


def lease_is_active(lease_until: datetime | None, now: datetime) -> bool:
    """Показывает, что lease еще действует"""
    return lease_until is not None and lease_until > now


def is_processing_eligible(
    *,
    status: PaymentStatus,
    processing_exhausted_at: datetime | None,
    processing_attempts: int,
    processing_next_attempt_at: datetime | None,
    processing_lease_until: datetime | None,
    now: datetime,
    max_attempts: int = MAX_ATTEMPTS,
) -> bool:
    """Проверяет, можно ли начинать processing-попытку"""
    return (
        status is PaymentStatus.PENDING
        and processing_exhausted_at is None
        and has_remaining_attempts(processing_attempts, max_attempts)
        and retry_deadline_reached(processing_next_attempt_at, now)
        and not lease_is_active(processing_lease_until, now)
    )


def is_webhook_eligible(
    *,
    status: PaymentStatus,
    webhook_status: WebhookStatus,
    webhook_attempts: int,
    webhook_next_attempt_at: datetime | None,
    webhook_lease_until: datetime | None,
    now: datetime,
    max_attempts: int = MAX_ATTEMPTS,
) -> bool:
    """Проверяет, можно ли начинать webhook-попытку"""
    return (
        is_terminal_payment_status(status)
        and webhook_status is WebhookStatus.PENDING
        and has_remaining_attempts(webhook_attempts, max_attempts)
        and retry_deadline_reached(webhook_next_attempt_at, now)
        and not lease_is_active(webhook_lease_until, now)
    )


def created_deduplication_key(payment_id: UUID) -> str:
    """Строит ключ первоначального Outbox-события"""
    return f"payment:{payment_id}:created"


def processing_retry_deduplication_key(payment_id: UUID, generation: int) -> str:
    """Строит ключ retry-события процессинга"""
    return f"payment:{payment_id}:processing:retry:{generation}"


def processing_recover_deduplication_key(payment_id: UUID, generation: int) -> str:
    """Строит ключ recovery-события процессинга"""
    return f"payment:{payment_id}:processing:recover:{generation}"


def processing_dead_deduplication_key(payment_id: UUID) -> str:
    """Строит ключ DLQ-события процессинга"""
    return f"payment:{payment_id}:processing:dead"


def webhook_retry_deduplication_key(payment_id: UUID, generation: int) -> str:
    """Строит ключ retry-события webhook"""
    return f"payment:{payment_id}:webhook:retry:{generation}"


def webhook_recover_deduplication_key(payment_id: UUID, generation: int) -> str:
    """Строит ключ recovery-события webhook"""
    return f"payment:{payment_id}:webhook:recover:{generation}"


def webhook_dead_deduplication_key(payment_id: UUID) -> str:
    """Строит ключ DLQ-события webhook"""
    return f"payment:{payment_id}:webhook:dead"
