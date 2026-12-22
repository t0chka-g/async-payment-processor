import pytest

from payment_processor.workers.outbox_loop import safe_claim_batch_size

pytestmark = pytest.mark.unit


def test_safe_claim_batch_size_fits_claim_ttl() -> None:
    size = safe_claim_batch_size(
        batch_size=50,
        concurrency=8,
        claim_ttl_seconds=30,
        publish_timeout_seconds=5,
    )
    assert size == 40
    waves = (size + 7) // 8
    assert waves * 5 < 30
