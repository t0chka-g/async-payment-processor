"""Стабильный контракт webhook-уведомления и сериализация payload"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from payment_processor.domain.entities import Payment, validate_amount
from payment_processor.domain.transitions import is_terminal_payment_status

WEBHOOK_EVENT_TYPE = "payment.completed"
WEBHOOK_EVENT_VERSION = 1
WEBHOOK_CONTENT_TYPE = "application/json"
HEADER_EVENT_ID = "X-Event-ID"
HEADER_CORRELATION_ID = "X-Correlation-ID"
HEADER_CONTENT_TYPE = "Content-Type"


class InvalidWebhookNotification(ValueError):
    """Платеж нельзя превратить в стабильное webhook-уведомление"""


@dataclass(frozen=True, slots=True)
class WebhookNotification:
    """Стабильное уведомление с идентификатором, заголовками и payload"""

    event_id: UUID
    correlation_id: UUID
    payload: dict[str, object]

    def headers(self) -> dict[str, str]:
        """Возвращает обязательные заголовки webhook-запроса"""
        return {
            HEADER_EVENT_ID: str(self.event_id),
            HEADER_CORRELATION_ID: str(self.correlation_id),
            HEADER_CONTENT_TYPE: WEBHOOK_CONTENT_TYPE,
        }

    def serialize(self) -> bytes:
        """Сериализует payload в стабильные компактные UTF-8 байты"""
        return json.dumps(
            self.payload,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")


def format_webhook_datetime(value: datetime) -> str:
    """Форматирует timestamp webhook как UTC ISO 8601 с суффиксом Z"""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def build_webhook_notification(payment: Payment) -> WebhookNotification:
    """Строит уведомление из авторитетного терминального состояния платежа

    Args:
        payment: Авторитетный платеж после фиксации результата

    Returns:
        Стабильное уведомление для всех повторных отправок

    Raises:
        InvalidWebhookNotification: Если платеж еще не готов к уведомлению
    """
    if not is_terminal_payment_status(payment.status):
        raise InvalidWebhookNotification("payment status must be terminal")
    if payment.webhook_event_id is None:
        raise InvalidWebhookNotification("webhook_event_id is required")
    if payment.processed_at is None:
        raise InvalidWebhookNotification("processed_at is required")

    payload: dict[str, object] = {
        "event_id": str(payment.webhook_event_id),
        "event_type": WEBHOOK_EVENT_TYPE,
        "event_version": WEBHOOK_EVENT_VERSION,
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "amount": format(validate_amount(payment.amount), "f"),
        "currency": payment.currency.value,
        "metadata": dict(payment.metadata),
        "processed_at": format_webhook_datetime(payment.processed_at),
    }
    return WebhookNotification(
        event_id=payment.webhook_event_id,
        correlation_id=payment.correlation_id,
        payload=payload,
    )
