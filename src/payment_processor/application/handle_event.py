"""Диспетчеризация рабочего события и решение о допустимости ACK"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from payment_processor.application.contracts import (
    ProcessingDisposition,
    ProcessingResult,
    WebhookDeliveryResult,
)
from payment_processor.application.deliver_webhook import DeliverWebhook
from payment_processor.application.dlq import build_dead_letter_envelope
from payment_processor.application.events import (
    DEAD_EVENT_TYPES,
    EventEnvelope,
    EventType,
    InvalidEvent,
    deserialize_event,
)
from payment_processor.application.ports import DeadLetterPublisher, ProcessingPayments
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.core.logging import bind_correlation_context
from payment_processor.domain.enums import ErrorCategory, WebhookStatus
from payment_processor.domain.policies import (
    ERROR_INVALID_EVENT_SCHEMA,
    ERROR_PAYMENT_MISSING,
    ERROR_UNSUPPORTED_EVENT_VERSION,
)
from payment_processor.domain.transitions import is_terminal_payment_status

logger = logging.getLogger(__name__)

_PROCESSING_EVENT_TYPES = frozenset(
    {
        EventType.PAYMENT_CREATED,
        EventType.PROCESSING_RETRY,
    }
)
_WEBHOOK_CONTINUATION_STATUSES = frozenset(
    {
        WebhookStatus.PENDING,
        WebhookStatus.DELIVERED,
        WebhookStatus.EXHAUSTED,
    }
)


@dataclass(frozen=True, slots=True)
class EventHandlingResult:
    """Результат обработки сообщения и допустимость явного ACK"""

    acknowledge: bool
    envelope: EventEnvelope | None = None
    processing: ProcessingResult | None = None
    webhook: WebhookDeliveryResult | None = None


class HandlePaymentEvent:
    """Проверяет envelope и направляет событие в процессинг или доставку webhook"""

    def __init__(
        self,
        processor: ProcessPayment,
        payments: ProcessingPayments,
        deliverer: DeliverWebhook | None = None,
        dead_letters: DeadLetterPublisher | None = None,
    ) -> None:
        self._processor = processor
        self._payments = payments
        self._deliverer = deliverer
        self._dead_letters = dead_letters

    async def execute(self, raw: bytes) -> EventHandlingResult:
        """Валидирует событие и возвращает, можно ли подтверждать сообщение

        Args:
            raw: Тело сообщения очереди payments.new

        Returns:
            Решение об ACK после durable completion или continuation
        """
        try:
            envelope = deserialize_event(raw)
        except InvalidEvent as exc:
            logger.info(
                "payment.event.invalid",
                extra={"operation": "handle_event"},
            )
            acknowledged = await self._handoff_invalid(exc)
            return EventHandlingResult(acknowledge=acknowledged)

        with bind_correlation_context(
            event_id=str(envelope.event_id),
            payment_id=str(envelope.payment_id),
            correlation_id=str(envelope.correlation_id),
            operation="handle_event",
        ):
            return await self._dispatch(envelope)

    async def _dispatch(self, envelope: EventEnvelope) -> EventHandlingResult:
        """Выбирает обработчик по типу события"""
        if envelope.event_type in DEAD_EVENT_TYPES:
            logger.info(
                "payment.event.dead_ignored",
                extra={"event_type": envelope.event_type.value},
            )
            acknowledged = await self._handoff_dead_letter(
                payment_id=envelope.payment_id,
                operation="event",
                attempts=0,
                error_code=ERROR_INVALID_EVENT_SCHEMA,
                original_event_type=envelope.event_type.value,
                original_event_version=envelope.event_version,
            )
            return EventHandlingResult(acknowledge=acknowledged, envelope=envelope)

        payment = await self._payments.get_by_id(envelope.payment_id)
        if payment is None:
            acknowledged = await self._handoff_dead_letter(
                payment_id=envelope.payment_id,
                operation="processing",
                attempts=0,
                error_code=ERROR_PAYMENT_MISSING,
                original_event_type=envelope.event_type.value,
                original_event_version=envelope.event_version,
            )
            return EventHandlingResult(acknowledge=acknowledged, envelope=envelope)

        if envelope.event_type is EventType.WEBHOOK_RETRY:
            return await self._dispatch_webhook_retry(envelope)

        if envelope.event_type in _PROCESSING_EVENT_TYPES:
            processing = await self._processor.execute(envelope.payment_id)
            webhook = await self._deliver_if_ready(processing)
            acknowledge = await self._ack_after_processing(processing, webhook)
            return EventHandlingResult(
                acknowledge=acknowledge,
                envelope=envelope,
                processing=processing,
                webhook=webhook,
            )

        logger.info(
            "payment.event.unsupported",
            extra={"event_type": envelope.event_type.value},
        )
        acknowledged = await self._handoff_dead_letter(
            payment_id=envelope.payment_id,
            operation="event",
            attempts=0,
            error_code=ERROR_INVALID_EVENT_SCHEMA,
            original_event_type=envelope.event_type.value,
            original_event_version=envelope.event_version,
        )
        return EventHandlingResult(acknowledge=acknowledged, envelope=envelope)

    async def _dispatch_webhook_retry(
        self,
        envelope: EventEnvelope,
    ) -> EventHandlingResult:
        """Доставляет webhook без повторного процессинга платежа"""
        if self._deliverer is None:
            payment = await self._payments.get_by_id(envelope.payment_id)
            acknowledge = (
                payment is not None
                and is_terminal_payment_status(payment.status)
                and payment.webhook_status in _WEBHOOK_CONTINUATION_STATUSES
            )
            return EventHandlingResult(acknowledge=acknowledge, envelope=envelope)

        webhook = await self._deliverer.execute(envelope.payment_id)
        return EventHandlingResult(
            acknowledge=webhook.ack_allowed,
            envelope=envelope,
            webhook=webhook,
        )

    async def _deliver_if_ready(
        self,
        processing: ProcessingResult,
    ) -> WebhookDeliveryResult | None:
        """Запускает доставку только после терминального результата процессинга"""
        if self._deliverer is None:
            return None
        if processing.disposition not in {
            ProcessingDisposition.COMPLETED,
            ProcessingDisposition.ALREADY_TERMINAL,
        }:
            return None
        return await self._deliverer.execute(processing.payment_id)

    async def _ack_after_processing(
        self,
        result: ProcessingResult,
        webhook: WebhookDeliveryResult | None,
    ) -> bool:
        """Разрешает ACK при durable completion либо durable continuation"""
        if result.disposition is ProcessingDisposition.MISSING:
            return await self._handoff_dead_letter(
                payment_id=result.payment_id,
                operation="processing",
                attempts=0,
                error_code=ERROR_PAYMENT_MISSING,
                original_event_type=self._processor_event_type(),
                original_event_version=1,
            )
        if result.disposition in {
            ProcessingDisposition.EXHAUSTED,
            ProcessingDisposition.RETRY_SCHEDULED,
            ProcessingDisposition.RETRY_NOT_DUE,
            ProcessingDisposition.ACTIVE_OWNER,
        }:
            return True
        if result.disposition not in {
            ProcessingDisposition.COMPLETED,
            ProcessingDisposition.ALREADY_TERMINAL,
        }:
            return False

        if webhook is not None:
            return webhook.ack_allowed

        payment = await self._payments.get_by_id(result.payment_id)
        if payment is None or not is_terminal_payment_status(payment.status):
            return False
        return payment.webhook_status in _WEBHOOK_CONTINUATION_STATUSES

    async def _handoff_invalid(self, error: InvalidEvent) -> bool:
        """Надежно передает невалидное событие в DLQ"""
        message = str(error).lower()
        error_code = (
            ERROR_UNSUPPORTED_EVENT_VERSION
            if "version" in message
            else ERROR_INVALID_EVENT_SCHEMA
        )
        return await self._handoff_dead_letter(
            payment_id=None,
            operation="event",
            attempts=0,
            error_code=error_code,
            original_event_type=None,
            original_event_version=None,
        )

    async def _handoff_dead_letter(
        self,
        *,
        payment_id: UUID | None,
        operation: str,
        attempts: int,
        error_code: str,
        original_event_type: str | None,
        original_event_version: int | None,
    ) -> bool:
        """Публикует диагностику в DLQ только после publisher confirm"""
        if self._dead_letters is None:
            return False
        envelope = build_dead_letter_envelope(
            payment_id=payment_id,
            operation=operation,
            attempts=attempts,
            error_category=ErrorCategory.PERMANENT.value,
            error_code=error_code,
            failed_at=datetime.now(UTC),
            original_event_type=original_event_type,
            original_event_version=original_event_version,
        )
        try:
            await self._dead_letters.publish_dead_letter(envelope.to_payload())
        except Exception:
            logger.info(
                "payment.event.dlq_publish_failed",
                extra={"operation": "handle_event", "error_code": error_code},
            )
            return False
        return True

    def _processor_event_type(self) -> str:
        """Возвращает тип исходного события процессинга для диагностики"""
        return EventType.PAYMENT_CREATED.value
