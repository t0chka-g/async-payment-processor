"""Команды и результаты сценариев API"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus


@dataclass(frozen=True, slots=True)
class CreatePaymentCommand:
    """Валидированные данные создания платежа"""

    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    webhook_url: str
    idempotency_key: str
    correlation_id: UUID


@dataclass(frozen=True, slots=True)
class PaymentInsert:
    """Данные атомарной вставки платежа"""

    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    idempotency_key: str
    request_fingerprint: str
    webhook_url: str
    correlation_id: UUID


@dataclass(frozen=True, slots=True)
class OutboxInsert:
    """Данные нового Outbox-события"""

    id: UUID
    aggregate_id: UUID
    event_type: str
    event_version: int
    payload: dict[str, object]
    routing_key: str
    correlation_id: UUID
    deduplication_key: str
    available_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class CreatePaymentResult:
    """Результат создания или идемпотентного повтора"""

    payment_id: UUID
    status: PaymentStatus
    created_at: datetime
    replayed: bool


@dataclass(frozen=True, slots=True)
class PublicPayment:
    """Публичное представление платежа без внутренних полей исполнения"""

    payment_id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    status: PaymentStatus
    webhook_url: str
    webhook_status: WebhookStatus
    created_at: datetime
    processed_at: datetime | None


class ProcessingDisposition(StrEnum):
    """Исход сценария процессинга для решения об ACK"""

    COMPLETED = "completed"
    ALREADY_TERMINAL = "already_terminal"
    EXHAUSTED = "exhausted"
    RETRY_NOT_DUE = "retry_not_due"
    ACTIVE_OWNER = "active_owner"
    NOT_ELIGIBLE = "not_eligible"
    MISSING = "missing"
    STALE = "stale"
    RETRY_SCHEDULED = "retry_scheduled"


_ACKABLE_DISPOSITIONS = frozenset(
    {
        ProcessingDisposition.COMPLETED,
        ProcessingDisposition.ALREADY_TERMINAL,
        ProcessingDisposition.EXHAUSTED,
        ProcessingDisposition.RETRY_NOT_DUE,
        ProcessingDisposition.ACTIVE_OWNER,
        ProcessingDisposition.RETRY_SCHEDULED,
    }
)


@dataclass(frozen=True, slots=True)
class ProcessingLease:
    """Владение processing-попыткой после атомарного захвата lease"""

    token: UUID
    generation: int
    attempts: int


@dataclass(frozen=True, slots=True)
class WebhookLease:
    """Владение webhook-попыткой после атомарного захвата lease"""

    token: UUID
    generation: int
    attempts: int


class WebhookDisposition(StrEnum):
    """Исход сценария доставки webhook для решения об ACK"""

    DELIVERED = "delivered"
    ALREADY_DELIVERED = "already_delivered"
    EXHAUSTED = "exhausted"
    FAILED = "failed"
    RETRY_NOT_DUE = "retry_not_due"
    ACTIVE_OWNER = "active_owner"
    NOT_ELIGIBLE = "not_eligible"
    NOT_TERMINAL = "not_terminal"
    MISSING = "missing"
    STALE = "stale"
    RETRY_SCHEDULED = "retry_scheduled"


_WEBHOOK_ACKABLE_DISPOSITIONS = frozenset(
    {
        WebhookDisposition.DELIVERED,
        WebhookDisposition.ALREADY_DELIVERED,
        WebhookDisposition.EXHAUSTED,
        WebhookDisposition.RETRY_NOT_DUE,
        WebhookDisposition.ACTIVE_OWNER,
        WebhookDisposition.RETRY_SCHEDULED,
    }
)


@dataclass(frozen=True, slots=True)
class WebhookDeliveryResult:
    """Результат доставки webhook и допустимость подтверждения сообщения"""

    payment_id: UUID
    disposition: WebhookDisposition
    webhook_event_id: UUID | None = None
    error_code: str | None = None

    @property
    def ack_allowed(self) -> bool:
        """Показывает, что webhook завершен либо продолжение уже durable"""
        return self.disposition in _WEBHOOK_ACKABLE_DISPOSITIONS


@dataclass(frozen=True, slots=True)
class WebhookHttpResult:
    """Классифицированный исход HTTP-доставки без изменения бизнес-статуса"""

    delivered: bool
    error_code: str | None = None
    status_code: int | None = None


@dataclass(frozen=True, slots=True)
class ProcessingResult:
    """Результат сценария процессинга и допустимость подтверждения сообщения"""

    payment_id: UUID
    disposition: ProcessingDisposition
    status: PaymentStatus | None = None
    webhook_event_id: UUID | None = None

    @property
    def ack_allowed(self) -> bool:
        """Показывает, что durable результат или безопасный skip уже зафиксированы"""
        return self.disposition in _ACKABLE_DISPOSITIONS
