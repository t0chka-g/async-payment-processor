from decimal import Decimal

import pytest
from pydantic import ValidationError
from tests.helpers.api import payment_payload

from payment_processor.api.schemas import (
    CreatePaymentRequest,
    is_valid_idempotency_key,
    parse_amount,
    parse_request_json,
)
from payment_processor.infrastructure.webhook.network_policy import (
    InvalidWebhookUrl,
    validate_webhook_url,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "raw",
    [1500, "1500", "1500.0", "1500.00", Decimal("1500.00")],
)
def test_parse_amount_accepts_equivalent_values(raw: object) -> None:
    assert parse_amount(raw) == Decimal("1500.00")


@pytest.mark.parametrize(
    "raw",
    [
        1500.0,
        True,
        "1500.000",
        "1.5e3",
        "NaN",
        "Infinity",
        "-1.00",
        "0",
        "0.001",
        Decimal("1.5E+3"),
    ],
)
def test_parse_amount_rejects_invalid_values(raw: object) -> None:
    with pytest.raises(ValueError):
        parse_amount(raw)


def test_parse_request_json_preserves_decimal_amount() -> None:
    payload = parse_request_json(
        b'{"amount":1500.00,"currency":"RUB","description":"x",'
        b'"webhook_url":"https://merchant.example/hooks"}'
    )
    assert payload["amount"] == Decimal("1500.00")
    assert not isinstance(payload["amount"], float)


def test_parse_request_json_keeps_extra_fraction_digits() -> None:
    payload = parse_request_json(b'{"amount":1500.000}')
    assert payload["amount"] == Decimal("1500.000")
    with pytest.raises(ValidationError):
        CreatePaymentRequest.model_validate(
            {
                **payment_payload(),
                "amount": payload["amount"],
            }
        )


def test_parse_request_json_rejects_nan() -> None:
    with pytest.raises(ValueError):
        parse_request_json(b'{"amount": NaN}')


def test_create_request_rejects_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        CreatePaymentRequest.model_validate({**payment_payload(), "extra": 1})


def test_missing_metadata_defaults_to_empty_object() -> None:
    body = payment_payload()
    del body["metadata"]
    parsed = CreatePaymentRequest.model_validate(body)
    assert parsed.metadata == {}


def test_metadata_size_limit() -> None:
    oversized = {"blob": "x" * (16 * 1024)}
    with pytest.raises(ValidationError):
        CreatePaymentRequest.model_validate(payment_payload(metadata=oversized))


def test_description_is_not_trimmed() -> None:
    parsed = CreatePaymentRequest.model_validate(payment_payload(description="  "))
    assert parsed.description == "  "


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("order-1", True),
        ("A" * 128, True),
        ("", False),
        ("has space", False),
        ("ключ", False),
        ("a" * 129, False),
        ("tab\there", False),
    ],
)
def test_idempotency_key_alphabet(value: str, expected: bool) -> None:
    assert is_valid_idempotency_key(value) is expected


def test_webhook_url_requires_https_by_default() -> None:
    with pytest.raises(InvalidWebhookUrl):
        validate_webhook_url(
            "http://merchant.example/hooks",
            allow_http=False,
            allowed_hosts=frozenset(),
            allowlist_enabled=False,
        )


def test_webhook_url_rejects_credentials_and_fragments() -> None:
    with pytest.raises(InvalidWebhookUrl):
        validate_webhook_url(
            "https://user:pass@merchant.example/hooks",
            allow_http=False,
            allowed_hosts=frozenset(),
            allowlist_enabled=False,
        )
    with pytest.raises(InvalidWebhookUrl):
        validate_webhook_url(
            "https://merchant.example/hooks#frag",
            allow_http=False,
            allowed_hosts=frozenset(),
            allowlist_enabled=False,
        )


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/hooks",
        "https://10.0.0.8/hooks",
        "https://192.168.1.10/hooks",
        "https://169.254.169.254/latest",
        "https://[::1]/hooks",
        "https://[fc00::1]/hooks",
    ],
)
def test_webhook_url_rejects_forbidden_literal_ips(url: str) -> None:
    with pytest.raises(InvalidWebhookUrl):
        validate_webhook_url(
            url,
            allow_http=False,
            allowed_hosts=frozenset(),
            allowlist_enabled=False,
        )


def test_webhook_url_allows_literal_ip_from_test_allowlist() -> None:
    assert (
        validate_webhook_url(
            "https://127.0.0.1/hooks",
            allow_http=False,
            allowed_hosts=frozenset({"127.0.0.1"}),
            allowlist_enabled=True,
        )
        == "https://127.0.0.1/hooks"
    )
