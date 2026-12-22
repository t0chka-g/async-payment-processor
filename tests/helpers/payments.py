"""Фабрики валидных платежей и Outbox-событий для интеграционных тестов"""

from decimal import Decimal
from uuid import UUID, uuid4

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
    return NewOutboxEvent(
        id=uuid4(),
        aggregate_id=payment_id,
        event_type="payment.created",
        event_version=1,
        payload={"payment_id": str(payment_id)},
        routing_key="payments.new",
        correlation_id=correlation_id,
        deduplication_key=created_deduplication_key(payment_id),
    )
