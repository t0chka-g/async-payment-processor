from datetime import UTC, datetime
from uuid import uuid4

import pytest

from payment_processor.application.dlq import build_dead_letter_envelope

pytestmark = pytest.mark.unit


def test_dead_letter_envelope_omits_secrets_and_raw_payload() -> None:
    envelope = build_dead_letter_envelope(
        payment_id=uuid4(),
        operation="webhook",
        attempts=3,
        error_category="permanent",
        error_code="webhook_http_4xx",
        failed_at=datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
        original_event_type="payment.created",
        original_event_version=1,
    )
    payload = envelope.to_payload()

    assert payload["operation"] == "webhook"
    assert payload["attempts"] == 3
    assert payload["error_code"] == "webhook_http_4xx"
    assert payload["original_event"] == {
        "event_type": "payment.created",
        "event_version": 1,
    }
    serialized = str(payload)
    assert "api_key" not in serialized
    assert "webhook_url" not in serialized
    assert "authorization" not in serialized
