from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from payment_processor.domain.enums import (
    ErrorCategory,
    PaymentStatus,
    WebhookStatus,
)
from payment_processor.domain.policies import (
    ERROR_BROKER_UNAVAILABLE,
    ERROR_DATABASE_UNAVAILABLE,
    ERROR_FORBIDDEN_WEBHOOK_DESTINATION,
    ERROR_GATEWAY_DECLINED,
    ERROR_GATEWAY_TIMEOUT,
    ERROR_INVALID_EVENT_SCHEMA,
    ERROR_UNSUPPORTED_EVENT_VERSION,
    ERROR_WEBHOOK_HTTP_3XX,
    ERROR_WEBHOOK_HTTP_4XX,
    ERROR_WEBHOOK_NETWORK,
    ERROR_WEBHOOK_TIMEOUT,
    MAX_ATTEMPTS,
    classify_error,
    classify_webhook_http_status,
    created_deduplication_key,
    has_remaining_attempts,
    is_attempt_budget_exhausted,
    is_processing_eligible,
    is_webhook_eligible,
    outbox_retry_delay_seconds,
    processing_dead_deduplication_key,
    processing_recover_deduplication_key,
    processing_retry_deduplication_key,
    retry_delay_seconds,
    webhook_dead_deduplication_key,
    webhook_http_error_code,
    webhook_recover_deduplication_key,
    webhook_retry_deduplication_key,
)

pytestmark = pytest.mark.unit


def test_retry_delay_matches_specification() -> None:
    assert retry_delay_seconds(0, 2.0) == 0.0
    assert retry_delay_seconds(1, 2.0) == 2.0
    assert retry_delay_seconds(2, 2.0) == 4.0


def test_outbox_retry_delay_is_capped_and_supports_jitter() -> None:
    assert outbox_retry_delay_seconds(1, base_delay=1.0, max_delay=60.0) == 1.0
    assert outbox_retry_delay_seconds(2, base_delay=1.0, max_delay=60.0) == 2.0
    assert outbox_retry_delay_seconds(8, base_delay=1.0, max_delay=60.0) == 60.0
    assert (
        outbox_retry_delay_seconds(
            3,
            base_delay=1.0,
            max_delay=60.0,
            jitter_unit=0.0,
        )
        == 2.0
    )
    assert (
        outbox_retry_delay_seconds(
            3,
            base_delay=1.0,
            max_delay=60.0,
            jitter_unit=1.0,
        )
        == 4.0
    )


def test_attempt_budget_policy() -> None:
    assert MAX_ATTEMPTS == 3
    assert has_remaining_attempts(0)
    assert has_remaining_attempts(2)
    assert not has_remaining_attempts(3)
    assert is_attempt_budget_exhausted(3)
    assert not is_attempt_budget_exhausted(2)


@pytest.mark.parametrize(
    ("code", "category"),
    [
        (ERROR_GATEWAY_DECLINED, ErrorCategory.BUSINESS),
        (ERROR_GATEWAY_TIMEOUT, ErrorCategory.TRANSIENT),
        (ERROR_DATABASE_UNAVAILABLE, ErrorCategory.TRANSIENT),
        (ERROR_BROKER_UNAVAILABLE, ErrorCategory.TRANSIENT),
        (ERROR_WEBHOOK_TIMEOUT, ErrorCategory.TRANSIENT),
        (ERROR_WEBHOOK_HTTP_4XX, ErrorCategory.PERMANENT),
        (ERROR_WEBHOOK_HTTP_3XX, ErrorCategory.PERMANENT),
        (ERROR_FORBIDDEN_WEBHOOK_DESTINATION, ErrorCategory.PERMANENT),
        (ERROR_INVALID_EVENT_SCHEMA, ErrorCategory.PERMANENT),
        (ERROR_UNSUPPORTED_EVENT_VERSION, ErrorCategory.PERMANENT),
    ],
)
def test_error_classification(code: str, category: ErrorCategory) -> None:
    assert classify_error(code) is category


def test_webhook_network_error_is_transient() -> None:
    assert classify_error(ERROR_WEBHOOK_NETWORK) is ErrorCategory.TRANSIENT
    assert classify_error(ERROR_WEBHOOK_TIMEOUT) is ErrorCategory.TRANSIENT


def test_unknown_error_code_is_rejected() -> None:
    with pytest.raises(ValueError, match="Unknown error code"):
        classify_error("not-a-real-code")


@pytest.mark.parametrize(
    ("status_code", "category"),
    [
        (200, None),
        (204, None),
        (301, ErrorCategory.PERMANENT),
        (400, ErrorCategory.PERMANENT),
        (404, ErrorCategory.PERMANENT),
        (408, ErrorCategory.TRANSIENT),
        (429, ErrorCategory.TRANSIENT),
        (500, ErrorCategory.TRANSIENT),
        (503, ErrorCategory.TRANSIENT),
    ],
)
def test_webhook_http_classification(
    status_code: int,
    category: ErrorCategory | None,
) -> None:
    assert classify_webhook_http_status(status_code) is category


def test_webhook_http_error_codes() -> None:
    assert webhook_http_error_code(408) == "webhook_http_408"
    assert webhook_http_error_code(429) == "webhook_http_429"
    assert webhook_http_error_code(503) == "webhook_http_5xx"
    assert webhook_http_error_code(422) == "webhook_http_4xx"
    assert webhook_http_error_code(302) == "webhook_http_3xx"


def test_processing_eligibility_rules() -> None:
    now = datetime.now(UTC)
    eligible = {
        "status": PaymentStatus.PENDING,
        "processing_exhausted_at": None,
        "processing_attempts": 0,
        "processing_next_attempt_at": None,
        "processing_lease_until": None,
        "now": now,
    }
    assert is_processing_eligible(**eligible)
    assert not is_processing_eligible(**{**eligible, "status": PaymentStatus.SUCCEEDED})
    assert not is_processing_eligible(**{**eligible, "processing_exhausted_at": now})
    assert not is_processing_eligible(**{**eligible, "processing_attempts": 3})
    assert not is_processing_eligible(
        **{**eligible, "processing_next_attempt_at": now + timedelta(seconds=2)}
    )
    assert is_processing_eligible(
        **{**eligible, "processing_next_attempt_at": now - timedelta(seconds=1)}
    )
    assert not is_processing_eligible(
        **{**eligible, "processing_lease_until": now + timedelta(seconds=5)}
    )
    assert is_processing_eligible(
        **{**eligible, "processing_lease_until": now - timedelta(seconds=1)}
    )


def test_webhook_eligibility_rules() -> None:
    now = datetime.now(UTC)
    eligible = {
        "status": PaymentStatus.SUCCEEDED,
        "webhook_status": WebhookStatus.PENDING,
        "webhook_attempts": 1,
        "webhook_next_attempt_at": None,
        "webhook_lease_until": None,
        "now": now,
    }
    assert is_webhook_eligible(**eligible)
    assert not is_webhook_eligible(**{**eligible, "status": PaymentStatus.PENDING})
    assert not is_webhook_eligible(
        **{**eligible, "webhook_status": WebhookStatus.DELIVERED}
    )
    assert not is_webhook_eligible(**{**eligible, "webhook_attempts": 3})
    assert not is_webhook_eligible(
        **{**eligible, "webhook_next_attempt_at": now + timedelta(seconds=4)}
    )
    assert not is_webhook_eligible(
        **{**eligible, "webhook_lease_until": now + timedelta(seconds=5)}
    )


def test_deduplication_keys_are_stable() -> None:
    payment_id = uuid4()
    assert created_deduplication_key(payment_id) == f"payment:{payment_id}:created"
    assert (
        processing_retry_deduplication_key(payment_id, 2)
        == f"payment:{payment_id}:processing:retry:2"
    )
    assert (
        processing_recover_deduplication_key(payment_id, 2)
        == f"payment:{payment_id}:processing:recover:2"
    )
    assert (
        processing_dead_deduplication_key(payment_id)
        == f"payment:{payment_id}:processing:dead"
    )
    assert (
        webhook_retry_deduplication_key(payment_id, 4)
        == f"payment:{payment_id}:webhook:retry:4"
    )
    assert (
        webhook_recover_deduplication_key(payment_id, 4)
        == f"payment:{payment_id}:webhook:recover:4"
    )
    assert (
        webhook_dead_deduplication_key(payment_id)
        == f"payment:{payment_id}:webhook:dead"
    )
