from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from payment_processor.application.webhook_contract import (
    HEADER_CONTENT_TYPE,
    HEADER_CORRELATION_ID,
    HEADER_EVENT_ID,
    WEBHOOK_CONTENT_TYPE,
    WEBHOOK_EVENT_TYPE,
    WEBHOOK_EVENT_VERSION,
    InvalidWebhookNotification,
    build_webhook_notification,
)
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus

pytestmark = pytest.mark.unit


def _payment(**overrides: object) -> Payment:
    now = datetime(2026, 1, 1, 12, 0, 3, tzinfo=UTC)
    values: dict[str, object] = {
        "id": uuid4(),
        "amount": Decimal("1500.00"),
        "currency": Currency.RUB,
        "description": "Order payment",
        "metadata": {"order_id": "ORD-1001"},
        "status": PaymentStatus.SUCCEEDED,
        "idempotency_key": "key",
        "request_fingerprint": "a" * 64,
        "webhook_url": "https://merchant.example/hooks",
        "correlation_id": uuid4(),
        "created_at": now,
        "processed_at": now,
        "updated_at": now,
        "processing_token": None,
        "processing_lease_until": None,
        "processing_attempts": 1,
        "processing_generation": 1,
        "processing_next_attempt_at": None,
        "processing_exhausted_at": None,
        "processing_last_error_code": None,
        "webhook_status": WebhookStatus.PENDING,
        "webhook_attempts": 0,
        "webhook_event_id": uuid4(),
        "webhook_delivered_at": None,
        "webhook_token": None,
        "webhook_lease_until": None,
        "webhook_generation": 0,
        "webhook_next_attempt_at": now,
        "webhook_last_error_code": None,
    }
    values.update(overrides)
    return Payment(**values)  # type: ignore[arg-type]


def test_notification_contains_stable_contract_fields() -> None:
    payment = _payment()
    notification = build_webhook_notification(payment)

    assert notification.event_id == payment.webhook_event_id
    assert notification.payload["event_id"] == str(payment.webhook_event_id)
    assert notification.payload["event_type"] == WEBHOOK_EVENT_TYPE
    assert notification.payload["event_version"] == WEBHOOK_EVENT_VERSION
    assert notification.payload["payment_id"] == str(payment.id)
    assert notification.payload["status"] == "succeeded"
    assert notification.payload["amount"] == "1500.00"
    assert notification.payload["currency"] == "RUB"
    assert notification.payload["processed_at"] == "2026-01-01T12:00:03Z"
    headers = notification.headers()
    assert headers[HEADER_EVENT_ID] == str(payment.webhook_event_id)
    assert headers[HEADER_CORRELATION_ID] == str(payment.correlation_id)
    assert headers[HEADER_CONTENT_TYPE] == WEBHOOK_CONTENT_TYPE


def test_serialization_is_stable_across_retries() -> None:
    payment = _payment()
    first = build_webhook_notification(payment).serialize()
    second = build_webhook_notification(payment).serialize()
    assert first == second
    assert b" " not in first


def test_pending_payment_cannot_build_notification() -> None:
    with pytest.raises(InvalidWebhookNotification):
        build_webhook_notification(
            _payment(
                status=PaymentStatus.PENDING,
                processed_at=None,
                webhook_event_id=None,
                webhook_status=WebhookStatus.NOT_READY,
            )
        )
