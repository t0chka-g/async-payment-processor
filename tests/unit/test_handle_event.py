from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from payment_processor.application.contracts import (
    ProcessingDisposition,
    ProcessingResult,
    WebhookDeliveryResult,
    WebhookDisposition,
)
from payment_processor.application.events import (
    EventType,
    build_event_envelope,
    serialize_event,
)
from payment_processor.application.handle_event import HandlePaymentEvent
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus

pytestmark = pytest.mark.unit


class ScriptedProcessor:
    """Возвращает заранее заданный исход процессинга"""

    def __init__(self, result: ProcessingResult) -> None:
        self.result = result
        self.calls: list[UUID] = []

    async def execute(self, payment_id: UUID) -> ProcessingResult:
        self.calls.append(payment_id)
        return self.result


class ScriptedDeliverer:
    """Возвращает заранее заданный исход доставки webhook"""

    def __init__(self, result: WebhookDeliveryResult) -> None:
        self.result = result
        self.calls: list[UUID] = []

    async def execute(self, payment_id: UUID) -> WebhookDeliveryResult:
        self.calls.append(payment_id)
        return self.result


class MemoryPayments:
    """Хранит один платеж для решения об ACK"""

    def __init__(self, payment: Payment | None) -> None:
        self.payment = payment

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        if self.payment is None or self.payment.id != payment_id:
            return None
        return self.payment


class RecordingDeadLetters:
    """Запоминает подтвержденные DLQ публикации"""

    def __init__(self, *, fail: bool = False) -> None:
        self.payloads: list[dict[str, object]] = []
        self.fail = fail

    async def publish_dead_letter(self, payload: dict[str, object]) -> None:
        if self.fail:
            raise RuntimeError("dlq unavailable")
        self.payloads.append(payload)


def _payment(
    *,
    status: PaymentStatus = PaymentStatus.SUCCEEDED,
    webhook_status: WebhookStatus = WebhookStatus.PENDING,
    exhausted: bool = False,
) -> Payment:
    now = datetime.now(UTC)
    return Payment(
        id=uuid4(),
        amount=Decimal("10.00"),
        currency=Currency.RUB,
        description="unit",
        metadata={},
        status=status,
        idempotency_key="key",
        request_fingerprint="a" * 64,
        webhook_url="https://merchant.example/hooks",
        correlation_id=uuid4(),
        created_at=now,
        processed_at=now if status is not PaymentStatus.PENDING else None,
        updated_at=now,
        processing_token=None,
        processing_lease_until=None,
        processing_attempts=1,
        processing_generation=1,
        processing_next_attempt_at=None,
        processing_exhausted_at=now if exhausted else None,
        processing_last_error_code=None,
        webhook_status=webhook_status,
        webhook_attempts=0,
        webhook_event_id=uuid4() if status is not PaymentStatus.PENDING else None,
        webhook_delivered_at=None,
        webhook_token=None,
        webhook_lease_until=None,
        webhook_generation=0,
        webhook_next_attempt_at=None,
        webhook_last_error_code=None,
    )


def _raw(payment_id: UUID, event_type: EventType = EventType.PAYMENT_CREATED) -> bytes:
    envelope = build_event_envelope(
        event_id=uuid4(),
        event_type=event_type,
        occurred_at=datetime.now(UTC),
        correlation_id=uuid4(),
        payment_id=payment_id,
    )
    return serialize_event(envelope)


def _handler(
    processor: ScriptedProcessor,
    payment: Payment | None,
    dead_letters: RecordingDeadLetters | None = None,
) -> HandlePaymentEvent:
    return HandlePaymentEvent(
        processor,  # type: ignore[arg-type]
        MemoryPayments(payment),  # type: ignore[arg-type]
        dead_letters=dead_letters,  # type: ignore[arg-type]
    )


async def test_invalid_envelope_is_not_acknowledged_without_dlq() -> None:
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=uuid4(), disposition=ProcessingDisposition.COMPLETED
        )
    )
    result = await _handler(processor, None).execute(b"{not-json")
    assert result.acknowledge is False
    assert processor.calls == []


async def test_invalid_envelope_acks_after_confirmed_dlq() -> None:
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=uuid4(), disposition=ProcessingDisposition.COMPLETED
        )
    )
    dead_letters = RecordingDeadLetters()
    result = await _handler(processor, None, dead_letters).execute(b"{not-json")
    assert result.acknowledge is True
    assert processor.calls == []
    assert dead_letters.payloads[0]["error_code"] == "invalid_event_schema"
    assert "api_key" not in dead_letters.payloads[0]


async def test_webhook_retry_does_not_start_processing() -> None:
    payment = _payment()
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.COMPLETED,
        )
    )
    result = await _handler(processor, payment).execute(
        _raw(payment.id, EventType.WEBHOOK_RETRY)
    )
    assert result.acknowledge is True
    assert processor.calls == []


async def test_webhook_retry_delivers_without_processing() -> None:
    payment = _payment(webhook_status=WebhookStatus.DELIVERED)
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.COMPLETED,
        )
    )
    deliverer = ScriptedDeliverer(
        WebhookDeliveryResult(
            payment_id=payment.id,
            disposition=WebhookDisposition.ALREADY_DELIVERED,
            webhook_event_id=payment.webhook_event_id,
        )
    )
    handler = HandlePaymentEvent(
        processor,  # type: ignore[arg-type]
        MemoryPayments(payment),  # type: ignore[arg-type]
        deliverer,  # type: ignore[arg-type]
    )
    result = await handler.execute(_raw(payment.id, EventType.WEBHOOK_RETRY))
    assert result.acknowledge is True
    assert processor.calls == []
    assert deliverer.calls == [payment.id]


async def test_completed_processing_acks_only_after_webhook_delivery() -> None:
    payment = _payment(webhook_status=WebhookStatus.PENDING)
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.COMPLETED,
            status=PaymentStatus.SUCCEEDED,
        )
    )
    deliverer = ScriptedDeliverer(
        WebhookDeliveryResult(
            payment_id=payment.id,
            disposition=WebhookDisposition.DELIVERED,
            webhook_event_id=payment.webhook_event_id,
        )
    )
    handler = HandlePaymentEvent(
        processor,  # type: ignore[arg-type]
        MemoryPayments(payment),  # type: ignore[arg-type]
        deliverer,  # type: ignore[arg-type]
    )
    result = await handler.execute(_raw(payment.id))
    assert result.acknowledge is True
    assert deliverer.calls == [payment.id]


async def test_failed_webhook_is_not_acknowledged() -> None:
    payment = _payment(webhook_status=WebhookStatus.PENDING)
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.COMPLETED,
            status=PaymentStatus.SUCCEEDED,
        )
    )
    deliverer = ScriptedDeliverer(
        WebhookDeliveryResult(
            payment_id=payment.id,
            disposition=WebhookDisposition.RETRY_SCHEDULED,
            error_code="webhook_http_5xx",
        )
    )
    handler = HandlePaymentEvent(
        processor,  # type: ignore[arg-type]
        MemoryPayments(payment),  # type: ignore[arg-type]
        deliverer,  # type: ignore[arg-type]
    )
    result = await handler.execute(_raw(payment.id))
    assert result.acknowledge is True
    assert deliverer.calls == [payment.id]


async def test_dead_event_is_not_treated_as_work() -> None:
    payment = _payment()
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.COMPLETED,
        )
    )
    dead_letters = RecordingDeadLetters()
    result = await _handler(processor, payment, dead_letters).execute(
        _raw(payment.id, EventType.PROCESSING_DEAD)
    )
    assert result.acknowledge is True
    assert processor.calls == []
    assert dead_letters.payloads


async def test_completed_pending_webhook_is_acknowledged_as_continuation() -> None:
    payment = _payment(webhook_status=WebhookStatus.PENDING)
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.COMPLETED,
            status=PaymentStatus.SUCCEEDED,
        )
    )
    result = await _handler(processor, payment).execute(_raw(payment.id))
    assert result.acknowledge is True
    assert processor.calls == [payment.id]


async def test_terminal_delivered_webhook_can_be_acknowledged() -> None:
    payment = _payment(webhook_status=WebhookStatus.DELIVERED)
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.ALREADY_TERMINAL,
            status=PaymentStatus.SUCCEEDED,
        )
    )
    result = await _handler(processor, payment).execute(_raw(payment.id))
    assert result.acknowledge is True


async def test_exhausted_processing_can_be_acknowledged() -> None:
    payment = _payment(status=PaymentStatus.PENDING, exhausted=True)
    processor = ScriptedProcessor(
        ProcessingResult(
            payment_id=payment.id,
            disposition=ProcessingDisposition.EXHAUSTED,
            status=PaymentStatus.PENDING,
        )
    )
    result = await _handler(processor, payment).execute(_raw(payment.id))
    assert result.acknowledge is True


async def test_skip_acks_only_with_durable_continuation() -> None:
    payment = _payment(status=PaymentStatus.PENDING)
    for disposition in (
        ProcessingDisposition.RETRY_NOT_DUE,
        ProcessingDisposition.ACTIVE_OWNER,
        ProcessingDisposition.RETRY_SCHEDULED,
    ):
        processor = ScriptedProcessor(
            ProcessingResult(payment_id=payment.id, disposition=disposition)
        )
        result = await _handler(processor, payment).execute(_raw(payment.id))
        assert result.acknowledge is True

    for disposition in (
        ProcessingDisposition.NOT_ELIGIBLE,
        ProcessingDisposition.STALE,
    ):
        processor = ScriptedProcessor(
            ProcessingResult(payment_id=payment.id, disposition=disposition)
        )
        result = await _handler(processor, payment).execute(_raw(payment.id))
        assert result.acknowledge is False
