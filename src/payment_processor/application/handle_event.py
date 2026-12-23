"""Диспетчеризация рабочего события и решение о допустимости ACK"""

import logging
from dataclasses import dataclass

from payment_processor.application.contracts import (
    ProcessingDisposition,
    ProcessingResult,
)
from payment_processor.application.events import (
    DEAD_EVENT_TYPES,
    EventEnvelope,
    EventType,
    InvalidEvent,
    deserialize_event,
)
from payment_processor.application.ports import ProcessingPayments
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.core.logging import bind_correlation_context
from payment_processor.domain.enums import WebhookStatus
from payment_processor.domain.transitions import is_terminal_payment_status

logger = logging.getLogger(__name__)

_PROCESSING_EVENT_TYPES = frozenset(
    {
        EventType.PAYMENT_CREATED,
        EventType.PROCESSING_RETRY,
    }
)
_WEBHOOK_TERMINAL_STATUSES = frozenset(
    {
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


class HandlePaymentEvent:
    """Проверяет envelope и направляет событие в сценарий процессинга"""

    def __init__(
        self,
        processor: ProcessPayment,
        payments: ProcessingPayments,
    ) -> None:
        self._processor = processor
        self._payments = payments

    async def execute(self, raw: bytes) -> EventHandlingResult:
        """Валидирует событие и возвращает, можно ли подтверждать сообщение

        Args:
            raw: Тело сообщения очереди payments.new

        Returns:
            Решение об ACK без побочных гарантий следующих фаз
        """
        try:
            envelope = deserialize_event(raw)
        except InvalidEvent:
            logger.info(
                "payment.event.invalid",
                extra={"operation": "handle_event"},
            )
            return EventHandlingResult(acknowledge=False)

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
            return EventHandlingResult(acknowledge=False, envelope=envelope)

        if envelope.event_type is EventType.WEBHOOK_RETRY:
            logger.info("payment.event.webhook_deferred")
            return EventHandlingResult(acknowledge=False, envelope=envelope)

        if envelope.event_type in _PROCESSING_EVENT_TYPES:
            processing = await self._processor.execute(envelope.payment_id)
            acknowledge = await self._ack_after_processing(processing)
            return EventHandlingResult(
                acknowledge=acknowledge,
                envelope=envelope,
                processing=processing,
            )

        logger.info(
            "payment.event.unsupported",
            extra={"event_type": envelope.event_type.value},
        )
        return EventHandlingResult(acknowledge=False, envelope=envelope)

    async def _ack_after_processing(self, result: ProcessingResult) -> bool:
        """Разрешает ACK только при durable состоянии без ложного continuation"""
        if result.disposition is ProcessingDisposition.EXHAUSTED:
            return True
        if result.disposition not in {
            ProcessingDisposition.COMPLETED,
            ProcessingDisposition.ALREADY_TERMINAL,
        }:
            return False

        payment = await self._payments.get_by_id(result.payment_id)
        if payment is None or not is_terminal_payment_status(payment.status):
            return False
        return payment.webhook_status in _WEBHOOK_TERMINAL_STATUSES
