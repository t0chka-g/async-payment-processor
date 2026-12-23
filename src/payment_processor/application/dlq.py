"""Диагностический envelope окончательного технического отказа"""

from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

from payment_processor.application.events import format_event_datetime
from payment_processor.core.logging import redact_value


@dataclass(frozen=True, slots=True)
class DeadLetterEnvelope:
    """Диагностика DLQ без секретов и исходного webhook URL"""

    event_id: UUID
    payment_id: UUID | None
    operation: str
    attempts: int
    error_category: str
    error_code: str
    failed_at: datetime
    original_event_type: str | None
    original_event_version: int | None

    def to_payload(self) -> dict[str, object]:
        """Возвращает JSON-совместимый диагностический envelope"""
        original_event: dict[str, object] = {}
        if self.original_event_type is not None:
            original_event["event_type"] = self.original_event_type
        if self.original_event_version is not None:
            original_event["event_version"] = self.original_event_version
        payload: dict[str, object] = {
            "event_id": str(self.event_id),
            "payment_id": None if self.payment_id is None else str(self.payment_id),
            "operation": self.operation,
            "attempts": self.attempts,
            "error_category": self.error_category,
            "error_code": self.error_code,
            "failed_at": format_event_datetime(self.failed_at),
            "original_event": original_event,
        }
        redacted = redact_value(payload)
        if not isinstance(redacted, dict):
            raise TypeError("Dead letter payload must remain an object")
        return redacted


def build_dead_letter_envelope(
    *,
    payment_id: UUID | None,
    operation: str,
    attempts: int,
    error_category: str,
    error_code: str,
    failed_at: datetime,
    original_event_type: str | None = None,
    original_event_version: int | None = None,
    event_id: UUID | None = None,
) -> DeadLetterEnvelope:
    """Собирает диагностический envelope окончательного отказа"""
    occurred = (
        failed_at if failed_at.tzinfo is not None else failed_at.replace(tzinfo=UTC)
    )
    return DeadLetterEnvelope(
        event_id=event_id or uuid4(),
        payment_id=payment_id,
        operation=operation,
        attempts=attempts,
        error_category=error_category,
        error_code=error_code,
        failed_at=occurred,
        original_event_type=original_event_type,
        original_event_version=original_event_version,
    )
