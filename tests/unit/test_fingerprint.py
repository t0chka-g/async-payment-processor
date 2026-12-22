from decimal import Decimal

import pytest

from payment_processor.application.fingerprint import (
    compute_request_fingerprint,
    normalize_webhook_url,
)
from payment_processor.domain.enums import Currency

pytestmark = pytest.mark.unit


def _fingerprint(
    *,
    amount: Decimal = Decimal("1500.00"),
    currency: Currency = Currency.RUB,
    description: str = "Order payment",
    metadata: dict[str, object] | None = None,
    webhook_url: str = "https://merchant.example/hooks",
) -> str:
    return compute_request_fingerprint(
        amount=amount,
        currency=currency,
        description=description,
        metadata={"b": 2, "a": 1} if metadata is None else metadata,
        webhook_url=webhook_url,
    )


def test_equivalent_amounts_share_fingerprint() -> None:
    assert _fingerprint(amount=Decimal("1500")) == _fingerprint(
        amount=Decimal("1500.00")
    )


def test_metadata_key_order_does_not_change_fingerprint() -> None:
    left = _fingerprint(metadata={"b": 2, "a": {"d": 4, "c": 3}})
    right = _fingerprint(metadata={"a": {"c": 3, "d": 4}, "b": 2})
    assert left == right


def test_url_normalization_shares_fingerprint() -> None:
    left = _fingerprint(webhook_url="HTTPS://Merchant.Example:443/hooks")
    right = _fingerprint(webhook_url="https://merchant.example/hooks")
    assert left == right
    assert (
        normalize_webhook_url("HTTPS://Merchant.Example:443/hooks?b=2&a=1")
        == "https://merchant.example/hooks?b=2&a=1"
    )


def test_conflicting_payloads_have_different_fingerprints() -> None:
    baseline = _fingerprint()
    assert _fingerprint(amount=Decimal("1500.01")) != baseline
    assert _fingerprint(description="Other") != baseline
    assert _fingerprint(metadata={"a": 1}) != baseline
    assert _fingerprint(webhook_url="https://merchant.example/other") != baseline
    assert _fingerprint(currency=Currency.USD) != baseline


def test_array_order_in_metadata_changes_fingerprint() -> None:
    left = _fingerprint(metadata={"items": [1, 2]})
    right = _fingerprint(metadata={"items": [2, 1]})
    assert left != right
