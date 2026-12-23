from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from payment_processor.application.contracts import (
    WebhookDisposition,
    WebhookHttpResult,
    WebhookLease,
)
from payment_processor.application.deliver_webhook import DeliverWebhook
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus

pytestmark = pytest.mark.unit


class MemoryWebhookPayments:
    """Память одного платежа с управляемым lease и fencing"""

    def __init__(self, payment: Payment) -> None:
        self.payment = payment
        self.finalized = False

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        if self.payment.id != payment_id:
            return None
        return self.payment

    async def current_time(self) -> datetime:
        return datetime.now(UTC)

    async def acquire_webhook_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
    ) -> WebhookLease | None:
        if self.payment.webhook_status is not WebhookStatus.PENDING:
            return None
        token = uuid4()
        self.payment = replace(
            self.payment,
            webhook_token=token,
            webhook_generation=self.payment.webhook_generation + 1,
            webhook_attempts=self.payment.webhook_attempts + 1,
            webhook_lease_until=datetime.now(UTC)
            + timedelta(seconds=lease_ttl_seconds),
        )
        return WebhookLease(
            token=token,
            generation=self.payment.webhook_generation,
            attempts=self.payment.webhook_attempts,
        )

    async def finalize_webhook_delivery(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
    ) -> bool:
        if (
            self.payment.webhook_token != token
            or self.payment.webhook_generation != generation
        ):
            return False
        self.finalized = True
        self.payment = replace(
            self.payment,
            webhook_status=WebhookStatus.DELIVERED,
            webhook_delivered_at=datetime.now(UTC),
            webhook_token=None,
            webhook_lease_until=None,
        )
        return True

    async def schedule_webhook_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        if (
            self.payment.webhook_token != token
            or self.payment.webhook_generation != generation
        ):
            return False
        self.payment = replace(
            self.payment,
            webhook_token=None,
            webhook_lease_until=None,
            webhook_next_attempt_at=datetime.now(UTC)
            + timedelta(seconds=delay_seconds),
            webhook_last_error_code=error_code,
        )
        return True

    async def exhaust_webhook(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
    ) -> bool:
        if (
            self.payment.webhook_token != token
            or self.payment.webhook_generation != generation
        ):
            return False
        self.payment = replace(
            self.payment,
            webhook_status=WebhookStatus.EXHAUSTED,
            webhook_token=None,
            webhook_lease_until=None,
            webhook_next_attempt_at=None,
            webhook_last_error_code=error_code,
        )
        return True

    async def exhaust_webhook_if_unowned(
        self,
        payment_id: UUID,
        *,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
        max_attempts: int,
    ) -> bool:
        if self.payment.webhook_attempts < max_attempts:
            return False
        self.payment = replace(
            self.payment,
            webhook_status=WebhookStatus.EXHAUSTED,
            webhook_token=None,
            webhook_lease_until=None,
            webhook_last_error_code=error_code,
        )
        return True


class ScriptedSender:
    """Возвращает заранее заданный HTTP-исход и сохраняет payload"""

    def __init__(self, result: WebhookHttpResult) -> None:
        self.result = result
        self.bodies: list[bytes] = []
        self.headers: list[dict[str, str]] = []

    async def send(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
    ) -> WebhookHttpResult:
        self.bodies.append(body)
        self.headers.append(headers)
        return self.result


def _payment(**overrides: object) -> Payment:
    now = datetime.now(UTC)
    values: dict[str, object] = {
        "id": uuid4(),
        "amount": Decimal("10.00"),
        "currency": Currency.RUB,
        "description": "unit",
        "metadata": {},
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


async def test_successful_delivery_preserves_business_status() -> None:
    payment = _payment()
    store = MemoryWebhookPayments(payment)
    sender = ScriptedSender(WebhookHttpResult(delivered=True, status_code=200))
    result = await DeliverWebhook(store, sender, lease_ttl_seconds=30).execute(
        payment.id
    )

    assert result.disposition is WebhookDisposition.DELIVERED
    assert result.ack_allowed is True
    assert store.payment.status is PaymentStatus.SUCCEEDED
    assert store.payment.webhook_status is WebhookStatus.DELIVERED
    assert sender.headers[0]["X-Event-ID"] == str(payment.webhook_event_id)


async def test_failed_delivery_does_not_change_payment_status() -> None:
    payment = _payment(status=PaymentStatus.FAILED)
    store = MemoryWebhookPayments(payment)
    sender = ScriptedSender(
        WebhookHttpResult(delivered=False, error_code="webhook_http_5xx")
    )
    result = await DeliverWebhook(store, sender, lease_ttl_seconds=30).execute(
        payment.id
    )

    assert result.disposition is WebhookDisposition.RETRY_SCHEDULED
    assert result.ack_allowed is True
    assert store.finalized is False
    assert store.payment.status is PaymentStatus.FAILED
    assert store.payment.webhook_status is WebhookStatus.PENDING
    assert store.payment.webhook_last_error_code == "webhook_http_5xx"


async def test_already_delivered_notification_is_skipped() -> None:
    payment = _payment(
        webhook_status=WebhookStatus.DELIVERED,
        webhook_delivered_at=datetime.now(UTC),
    )
    store = MemoryWebhookPayments(payment)
    sender = ScriptedSender(WebhookHttpResult(delivered=True, status_code=200))
    result = await DeliverWebhook(store, sender, lease_ttl_seconds=30).execute(
        payment.id
    )

    assert result.disposition is WebhookDisposition.ALREADY_DELIVERED
    assert result.ack_allowed is True
    assert sender.bodies == []


async def test_retry_deadline_blocks_delivery() -> None:
    payment = _payment(webhook_next_attempt_at=datetime.now(UTC) + timedelta(minutes=5))
    store = MemoryWebhookPayments(payment)
    sender = ScriptedSender(WebhookHttpResult(delivered=True, status_code=200))
    result = await DeliverWebhook(store, sender, lease_ttl_seconds=30).execute(
        payment.id
    )

    assert result.disposition is WebhookDisposition.RETRY_NOT_DUE
    assert result.ack_allowed is True
    assert sender.bodies == []
