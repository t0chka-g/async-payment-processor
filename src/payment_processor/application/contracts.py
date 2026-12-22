"""Команды и результаты сценариев API"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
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
