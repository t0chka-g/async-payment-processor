"""Преобразование ORM-строк в доменные сущности"""

from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_processor.infrastructure.persistence.models import (
    OutboxModel,
    PaymentModel,
)


def payment_from_model(row: PaymentModel) -> Payment:
    """Собирает доменный платеж из ORM-модели"""
    return Payment(
        id=row.id,
        amount=row.amount,
        currency=Currency(row.currency),
        description=row.description,
        metadata=dict(row.metadata_),
        status=PaymentStatus(row.status),
        idempotency_key=row.idempotency_key,
        request_fingerprint=row.request_fingerprint,
        webhook_url=row.webhook_url,
        correlation_id=row.correlation_id,
        created_at=row.created_at,
        processed_at=row.processed_at,
        updated_at=row.updated_at,
        processing_token=row.processing_token,
        processing_lease_until=row.processing_lease_until,
        processing_attempts=row.processing_attempts,
        processing_generation=row.processing_generation,
        processing_next_attempt_at=row.processing_next_attempt_at,
        processing_exhausted_at=row.processing_exhausted_at,
        processing_last_error_code=row.processing_last_error_code,
        webhook_status=WebhookStatus(row.webhook_status),
        webhook_attempts=row.webhook_attempts,
        webhook_event_id=row.webhook_event_id,
        webhook_delivered_at=row.webhook_delivered_at,
        webhook_token=row.webhook_token,
        webhook_lease_until=row.webhook_lease_until,
        webhook_generation=row.webhook_generation,
        webhook_next_attempt_at=row.webhook_next_attempt_at,
        webhook_last_error_code=row.webhook_last_error_code,
    )


def outbox_payload(row: OutboxModel) -> dict[str, object]:
    """Возвращает копию payload Outbox-события"""
    return dict(row.payload)
