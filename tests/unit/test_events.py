from datetime import UTC, datetime
from uuid import uuid4

import pytest

from payment_processor.application.events import (
    EventType,
    InvalidEvent,
    build_event_envelope,
    deserialize_event,
    parse_event_envelope,
    routing_key_for,
    serialize_event,
)

pytestmark = pytest.mark.unit


def _envelope(**overrides: object):
    payment_id = uuid4()
    payload = build_event_envelope(
        event_id=uuid4(),
        event_type=EventType.PAYMENT_CREATED,
        occurred_at=datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
        correlation_id=uuid4(),
        payment_id=payment_id,
    ).to_payload()
    payload.update(overrides)
    return payload


def test_roundtrip_serialization_is_stable() -> None:
    envelope = parse_event_envelope(_envelope())
    first = serialize_event(envelope)
    second = serialize_event(deserialize_event(first))
    assert first == second
    assert b" " not in first


def test_rejects_unsupported_version_and_type() -> None:
    with pytest.raises(InvalidEvent):
        parse_event_envelope(_envelope(event_version=2))
    with pytest.raises(InvalidEvent):
        parse_event_envelope(_envelope(event_type="payment.unknown"))


def test_rejects_invalid_identifiers_and_mismatch() -> None:
    with pytest.raises(InvalidEvent):
        parse_event_envelope(_envelope(event_id="not-a-uuid"))
    payload = _envelope()
    payload["data"] = {"payment_id": str(uuid4())}
    with pytest.raises(InvalidEvent):
        parse_event_envelope(payload)


def test_dead_events_use_dead_routing_key() -> None:
    assert routing_key_for(EventType.PAYMENT_CREATED) == "payments.new"
    assert routing_key_for(EventType.PROCESSING_DEAD) == "payments.dead"
    assert routing_key_for(EventType.WEBHOOK_DEAD) == "payments.dead"


def test_naive_timestamp_is_rejected() -> None:
    with pytest.raises(InvalidEvent):
        parse_event_envelope(_envelope(occurred_at="2026-01-01T12:00:00"))
