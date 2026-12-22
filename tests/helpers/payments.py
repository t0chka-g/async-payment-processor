"""Фабрики валидных платежей и Outbox-событий для интеграционных тестов"""

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from payment_processor.application.events import (
    EventType,
    build_event_envelope,
    routing_key_for,
)
from payment_processor.domain.enums import Currency
from payment_processor.domain.policies import created_deduplication_key
from payment_processor.infrastructure.persistence.outbox import NewOutboxEvent
from payment_processor.infrastructure.persistence.payments import NewPayment


def make_new_payment(
    *,
    payment_id: UUID | None = None,
    idempotency_key: str | None = None,
    fingerprint: str = "a" * 64,
    amount: Decimal = Decimal("10.50"),
) -> NewPayment:
    """Создает валидный новый платеж с уникальным ключом идемпотентности"""
    resolved_id = payment_id or uuid4()
    return NewPayment(
        id=resolved_id,
        amount=amount,
        currency=Currency.RUB,
        description="integration-order",
        metadata={"source": "test"},
        idempotency_key=idempotency_key or f"key-{resolved_id}",
        request_fingerprint=fingerprint,
        webhook_url="https://merchant.example/hooks",
        correlation_id=uuid4(),
    )


def make_created_event(payment_id: UUID, correlation_id: UUID) -> NewOutboxEvent:
    """Создает первоначальное Outbox-событие платежа"""
    event_id = uuid4()
    envelope = build_event_envelope(
        event_id=event_id,
        event_type=EventType.PAYMENT_CREATED,
        occurred_at=datetime.now(UTC),
        correlation_id=correlation_id,
        payment_id=payment_id,
    )
    return NewOutboxEvent(
        id=event_id,
        aggregate_id=payment_id,
        event_type=envelope.event_type.value,
        event_version=envelope.event_version,
        payload=envelope.to_payload(),
        routing_key=routing_key_for(envelope.event_type),
        correlation_id=correlation_id,
        deduplication_key=created_deduplication_key(payment_id),
    )
