import pytest

from payment_processor.api.dependencies import api_keys_match, resolve_correlation_id

pytestmark = pytest.mark.unit


def test_api_keys_match_accepts_equal_values() -> None:
    assert api_keys_match("test-api-key-value", "test-api-key-value")


def test_api_keys_match_rejects_different_values_and_lengths() -> None:
    assert not api_keys_match("short", "test-api-key-value")
    assert not api_keys_match("test-api-key-valuE", "test-api-key-value")


def test_invalid_correlation_header_generates_new_uuid() -> None:
    generated = resolve_correlation_id("not-a-uuid")
    assert generated.version == 4
