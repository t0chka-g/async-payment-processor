from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from payment_processor.domain.entities import Payment, parse_currency, validate_amount
from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_processor.domain.errors import InvalidPayment, InvalidStateTransition
from payment_processor.domain.transitions import (
    is_terminal_payment_status,
    is_terminal_webhook_status,
    transition_payment_status,
    transition_webhook_status,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (Decimal("1500"), Decimal("1500.00")),
        (Decimal("1500.0"), Decimal("1500.00")),
        (Decimal("1500.00"), Decimal("1500.00")),
        (Decimal("0.01"), Decimal("0.01")),
        (Decimal("9999999999999999.99"), Decimal("9999999999999999.99")),
    ],
)
def test_validate_amount_accepts_canonical_values(
    raw: Decimal,
    expected: Decimal,
) -> None:
    assert validate_amount(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        Decimal("0"),
        Decimal("-1.00"),
        Decimal("1500.000"),
        Decimal("1.001"),
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        Decimal("10000000000000000.00"),
        1500.0,
        1500,
        "1500.00",
    ],
)
def test_validate_amount_rejects_invalid_values(raw: object) -> None:
    with pytest.raises(InvalidPayment):
        validate_amount(raw)


def test_parse_currency_accepts_supported_codes() -> None:
    assert parse_currency("RUB") is Currency.RUB
    assert parse_currency("USD") is Currency.USD
    assert parse_currency("EUR") is Currency.EUR


def test_parse_currency_rejects_unknown_code() -> None:
    with pytest.raises(InvalidPayment):
        parse_currency("GBP")


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (PaymentStatus.PENDING, PaymentStatus.SUCCEEDED),
        (PaymentStatus.PENDING, PaymentStatus.FAILED),
    ],
)
def test_allowed_payment_transitions(
    current: PaymentStatus,
    target: PaymentStatus,
) -> None:
    assert transition_payment_status(current, target) is target


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (PaymentStatus.PENDING, PaymentStatus.PENDING),
        (PaymentStatus.SUCCEEDED, PaymentStatus.FAILED),
        (PaymentStatus.SUCCEEDED, PaymentStatus.PENDING),
        (PaymentStatus.FAILED, PaymentStatus.SUCCEEDED),
        (PaymentStatus.FAILED, PaymentStatus.PENDING),
    ],
)
def test_forbidden_payment_transitions(
    current: PaymentStatus,
    target: PaymentStatus,
) -> None:
    with pytest.raises(InvalidStateTransition):
        transition_payment_status(current, target)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (WebhookStatus.NOT_READY, WebhookStatus.PENDING),
        (WebhookStatus.PENDING, WebhookStatus.DELIVERED),
        (WebhookStatus.PENDING, WebhookStatus.EXHAUSTED),
    ],
)
def test_allowed_webhook_transitions(
    current: WebhookStatus,
    target: WebhookStatus,
) -> None:
    assert transition_webhook_status(current, target) is target


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (WebhookStatus.NOT_READY, WebhookStatus.DELIVERED),
        (WebhookStatus.NOT_READY, WebhookStatus.EXHAUSTED),
        (WebhookStatus.PENDING, WebhookStatus.NOT_READY),
        (WebhookStatus.DELIVERED, WebhookStatus.PENDING),
        (WebhookStatus.EXHAUSTED, WebhookStatus.PENDING),
        (WebhookStatus.DELIVERED, WebhookStatus.EXHAUSTED),
    ],
)
def test_forbidden_webhook_transitions(
    current: WebhookStatus,
    target: WebhookStatus,
) -> None:
    with pytest.raises(InvalidStateTransition):
        transition_webhook_status(current, target)


def test_terminal_status_helpers() -> None:
    assert is_terminal_payment_status(PaymentStatus.SUCCEEDED)
    assert is_terminal_payment_status(PaymentStatus.FAILED)
    assert not is_terminal_payment_status(PaymentStatus.PENDING)
    assert is_terminal_webhook_status(WebhookStatus.DELIVERED)
    assert is_terminal_webhook_status(WebhookStatus.EXHAUSTED)
    assert not is_terminal_webhook_status(WebhookStatus.PENDING)


def test_payment_entity_rejects_invalid_amount() -> None:
    now = datetime.now(UTC)
    with pytest.raises(InvalidPayment):
        Payment(
            id=uuid4(),
            amount=Decimal("0"),
            currency=Currency.RUB,
            description="order",
            metadata={},
            status=PaymentStatus.PENDING,
            idempotency_key="key-1",
            request_fingerprint="a" * 64,
            webhook_url="https://example.test/hook",
            correlation_id=uuid4(),
            created_at=now,
            processed_at=None,
            updated_at=now,
            processing_token=None,
            processing_lease_until=None,
            processing_attempts=0,
            processing_generation=0,
            processing_next_attempt_at=None,
            processing_exhausted_at=None,
            processing_last_error_code=None,
            webhook_status=WebhookStatus.NOT_READY,
            webhook_attempts=0,
            webhook_event_id=None,
            webhook_delivered_at=None,
            webhook_token=None,
            webhook_lease_until=None,
            webhook_generation=0,
            webhook_next_attempt_at=None,
            webhook_last_error_code=None,
        )


def test_payment_entity_normalizes_amount() -> None:
    now = datetime.now(UTC) + timedelta(seconds=0)
    payment = Payment(
        id=uuid4(),
        amount=Decimal("10.5"),
        currency=Currency.USD,
        description="order",
        metadata={"sku": "1"},
        status=PaymentStatus.PENDING,
        idempotency_key="key-1",
        request_fingerprint="b" * 64,
        webhook_url="https://example.test/hook",
        correlation_id=uuid4(),
        created_at=now,
        processed_at=None,
        updated_at=now,
        processing_token=None,
        processing_lease_until=None,
        processing_attempts=0,
        processing_generation=0,
        processing_next_attempt_at=None,
        processing_exhausted_at=None,
        processing_last_error_code=None,
        webhook_status=WebhookStatus.NOT_READY,
        webhook_attempts=0,
        webhook_event_id=None,
        webhook_delivered_at=None,
        webhook_token=None,
        webhook_lease_until=None,
        webhook_generation=0,
        webhook_next_attempt_at=None,
        webhook_last_error_code=None,
    )

    assert payment.amount == Decimal("10.50")
