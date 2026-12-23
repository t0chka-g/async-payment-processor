"""Диспетчеризация рабочего события и решение о допустимости ACK"""

import logging
from dataclasses import dataclass

from payment_processor.application.contracts import (
    ProcessingDisposition,
    ProcessingResult,
    WebhookDeliveryResult,
)
from payment_processor.application.deliver_webhook import DeliverWebhook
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
    webhook: WebhookDeliveryResult | None = None


class HandlePaymentEvent:
    """Проверяет envelope и направляет событие в процессинг или доставку webhook"""

    def __init__(
        self,
        processor: ProcessPayment,
        payments: ProcessingPayments,
        deliverer: DeliverWebhook | None = None,
    ) -> None:
        self._processor = processor
        self._payments = payments
        self._deliverer = deliverer

    async def execute(self, raw: bytes) -> EventHandlingResult:
        """Валидирует событие и возвращает, можно ли подтверждать сообщение

        Args:
            raw: Тело сообщения очереди payments.new

        Returns:
            Решение об ACK без ложного durable continuation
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
        return EventHandlingResult(acknowledge=False, envelope=envelope)

    async def _dispatch_webhook_retry(
        self,
        envelope: EventEnvelope,
    ) -> EventHandlingResult:
        """Доставляет webhook без повторного процессинга платежа"""
        if self._deliverer is None:
            logger.info("payment.event.webhook_deferred")
            return EventHandlingResult(acknowledge=False, envelope=envelope)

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
        """Разрешает ACK только при durable состоянии без ложного continuation"""
        if result.disposition is ProcessingDisposition.EXHAUSTED:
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
        return payment.webhook_status in _WEBHOOK_TERMINAL_STATUSES
