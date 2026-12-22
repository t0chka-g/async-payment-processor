"""Версионированный контракт событий платежей и стабильная сериализация"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID

SUPPORTED_EVENT_VERSION = 1
MAIN_ROUTING_KEY = "payments.new"
DEAD_ROUTING_KEY = "payments.dead"


class EventType(StrEnum):
    """Поддерживаемый тип события"""

    PAYMENT_CREATED = "payment.created"
    PROCESSING_RETRY = "payment.processing.retry"
    WEBHOOK_RETRY = "payment.webhook.retry"
    PROCESSING_DEAD = "payment.processing.dead"
    WEBHOOK_DEAD = "payment.webhook.dead"


WORK_EVENT_TYPES = frozenset(
    {
        EventType.PAYMENT_CREATED,
        EventType.PROCESSING_RETRY,
        EventType.WEBHOOK_RETRY,
    }
)
DEAD_EVENT_TYPES = frozenset(
    {
        EventType.PROCESSING_DEAD,
        EventType.WEBHOOK_DEAD,
    }
)
SUPPORTED_EVENT_TYPES = WORK_EVENT_TYPES | DEAD_EVENT_TYPES


class InvalidEvent(ValueError):
    """Событие нарушает контракт envelope"""


@dataclass(frozen=True, slots=True)
class EventEnvelope:
    """Канонический envelope рабочего или dead-события"""

    event_id: UUID
    event_type: EventType
    event_version: int
    occurred_at: datetime
    correlation_id: UUID
    aggregate_id: UUID
    payment_id: UUID

    def to_payload(self) -> dict[str, object]:
        """Возвращает JSON-совместимый envelope"""
        return {
            "event_id": str(self.event_id),
            "event_type": self.event_type.value,
            "event_version": self.event_version,
            "occurred_at": format_event_datetime(self.occurred_at),
            "correlation_id": str(self.correlation_id),
            "aggregate_id": str(self.aggregate_id),
            "data": {"payment_id": str(self.payment_id)},
        }


def format_event_datetime(value: datetime) -> str:
    """Форматирует timestamp события как UTC ISO 8601 с суффиксом Z"""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def build_event_envelope(
    *,
    event_id: UUID,
    event_type: EventType,
    occurred_at: datetime,
    correlation_id: UUID,
    payment_id: UUID,
    event_version: int = SUPPORTED_EVENT_VERSION,
) -> EventEnvelope:
    """Собирает envelope и проверяет инварианты идентификаторов"""
    envelope = EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        event_version=event_version,
        occurred_at=occurred_at,
        correlation_id=correlation_id,
        aggregate_id=payment_id,
        payment_id=payment_id,
    )
    parse_event_envelope(envelope.to_payload())
    return envelope


def parse_event_envelope(payload: object) -> EventEnvelope:
    """Проверяет структуру envelope и возвращает типизированное событие

    Args:
        payload: Разобранный JSON объекта события

    Returns:
        Валидный envelope

    Raises:
        InvalidEvent: Если контракт нарушен
    """
    if not isinstance(payload, dict):
        raise InvalidEvent("Event envelope must be an object")

    event_id = _require_uuid(payload, "event_id")
    correlation_id = _require_uuid(payload, "correlation_id")
    aggregate_id = _require_uuid(payload, "aggregate_id")
    event_type = _require_event_type(payload.get("event_type"))
    event_version = _require_event_version(payload.get("event_version"))
    occurred_at = _require_datetime(payload.get("occurred_at"))
    data = payload.get("data")
    if not isinstance(data, dict):
        raise InvalidEvent("Event data must be an object")
    payment_id = _require_uuid(data, "payment_id")
    if payment_id != aggregate_id:
        raise InvalidEvent("aggregate_id must match data.payment_id")

    return EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        event_version=event_version,
        occurred_at=occurred_at,
        correlation_id=correlation_id,
        aggregate_id=aggregate_id,
        payment_id=payment_id,
    )


def serialize_event(envelope: EventEnvelope) -> bytes:
    """Сериализует envelope в стабильные компактные UTF-8 байты"""
    return json.dumps(
        envelope.to_payload(),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def deserialize_event(raw: bytes | str) -> EventEnvelope:
    """Разбирает JSON события и проверяет контракт"""
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise InvalidEvent("Event body must be valid JSON") from exc
    return parse_event_envelope(payload)


def routing_key_for(event_type: EventType) -> str:
    """Возвращает routing key для рабочего или dead-события"""
    if event_type in DEAD_EVENT_TYPES:
        return DEAD_ROUTING_KEY
    if event_type in WORK_EVENT_TYPES:
        return MAIN_ROUTING_KEY
    raise InvalidEvent("Unsupported event type")


def _require_uuid(payload: dict[object, object], field: str) -> UUID:
    """Извлекает обязательный UUID из объекта"""
    value = payload.get(field)
    if not isinstance(value, str):
        raise InvalidEvent(f"{field} must be a UUID string")
    try:
        return UUID(value)
    except ValueError as exc:
        raise InvalidEvent(f"{field} must be a UUID string") from exc


def _require_event_type(value: object) -> EventType:
    """Проверяет поддерживаемый тип события"""
    if not isinstance(value, str):
        raise InvalidEvent("event_type must be a string")
    try:
        event_type = EventType(value)
    except ValueError as exc:
        raise InvalidEvent("Unsupported event type") from exc
    if event_type not in SUPPORTED_EVENT_TYPES:
        raise InvalidEvent("Unsupported event type")
    return event_type


def _require_event_version(value: object) -> int:
    """Проверяет поддерживаемую версию события"""
    if value != SUPPORTED_EVENT_VERSION:
        raise InvalidEvent("Unsupported event version")
    return SUPPORTED_EVENT_VERSION


def _require_datetime(value: object) -> datetime:
    """Разбирает обязательный timestamp события"""
    if not isinstance(value, str) or not value:
        raise InvalidEvent("occurred_at must be an ISO 8601 timestamp")
    normalized = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise InvalidEvent("occurred_at must be an ISO 8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise InvalidEvent("occurred_at must be timezone-aware")
    return parsed.astimezone(UTC)
