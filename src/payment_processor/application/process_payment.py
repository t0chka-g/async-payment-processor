"""Сценарий процессинга платежа с lease, fencing и вызовом шлюза вне транзакции"""

import logging
from uuid import UUID, uuid4

from payment_processor.application.contracts import (
    ProcessingDisposition,
    ProcessingResult,
)
from payment_processor.application.ports import PaymentGateway, ProcessingPayments
from payment_processor.core.logging import bind_correlation_context
from payment_processor.domain.entities import Payment
from payment_processor.domain.policies import (
    MAX_ATTEMPTS,
    lease_is_active,
    retry_deadline_reached,
)
from payment_processor.domain.transitions import is_terminal_payment_status

logger = logging.getLogger(__name__)


class ProcessPayment:
    """Обрабатывает pending-платеж и фиксирует терминальный результат"""

    def __init__(
        self,
        payments: ProcessingPayments,
        gateway: PaymentGateway,
        *,
        lease_ttl_seconds: float,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> None:
        self._payments = payments
        self._gateway = gateway
        self._lease_ttl_seconds = lease_ttl_seconds
        self._max_attempts = max_attempts

    async def execute(self, payment_id: UUID) -> ProcessingResult:
        """Загружает платеж, получает lease и сохраняет результат шлюза

        Args:
            payment_id: Идентификатор платежа из авторитетного хранилища

        Returns:
            Исход процессинга и признак допустимости ACK
        """
        payment = await self._payments.get_by_id(payment_id)
        if payment is None:
            logger.info(
                "payment.processing.missing",
                extra={"payment_id": str(payment_id), "operation": "process_payment"},
            )
            return ProcessingResult(
                payment_id=payment_id,
                disposition=ProcessingDisposition.MISSING,
            )

        with bind_correlation_context(
            payment_id=str(payment.id),
            correlation_id=str(payment.correlation_id),
            operation="process_payment",
        ):
            skipped = await self._skip_if_ineligible(payment)
            if skipped is not None:
                return skipped

            lease = await self._payments.acquire_processing_lease(
                payment.id,
                lease_ttl_seconds=self._lease_ttl_seconds,
            )
            if lease is None:
                reloaded = await self._payments.get_by_id(payment.id)
                if reloaded is None:
                    return ProcessingResult(
                        payment_id=payment.id,
                        disposition=ProcessingDisposition.MISSING,
                    )
                classified = await self._skip_if_ineligible(reloaded)
                if classified is not None:
                    return classified
                return ProcessingResult(
                    payment_id=payment.id,
                    disposition=ProcessingDisposition.NOT_ELIGIBLE,
                    status=reloaded.status,
                )

            logger.info(
                "payment.processing.started",
                extra={
                    "attempt": lease.attempts,
                    "generation": lease.generation,
                },
            )
            gateway_status = await self._gateway.process(payment.id)
            webhook_event_id = uuid4()
            committed = await self._payments.finalize_processing(
                payment.id,
                token=lease.token,
                generation=lease.generation,
                result=gateway_status,
                webhook_event_id=webhook_event_id,
            )
            if not committed:
                return await self._discard_stale_result(payment.id)

            logger.info(
                "payment.processing.completed",
                extra={
                    "attempt": lease.attempts,
                    "generation": lease.generation,
                    "status": gateway_status.value,
                },
            )
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.COMPLETED,
                status=gateway_status,
                webhook_event_id=webhook_event_id,
            )

    async def _skip_if_ineligible(
        self,
        payment: Payment,
    ) -> ProcessingResult | None:
        """Возвращает skip-исход, если процессинг сейчас нельзя начинать"""
        if is_terminal_payment_status(payment.status):
            logger.info(
                "payment.processing.skipped_terminal",
                extra={"status": payment.status.value},
            )
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.ALREADY_TERMINAL,
                status=payment.status,
                webhook_event_id=payment.webhook_event_id,
            )
        if payment.processing_exhausted_at is not None:
            logger.info("payment.processing.skipped_exhausted")
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.EXHAUSTED,
                status=payment.status,
            )

        now = await self._payments.current_time()
        if not retry_deadline_reached(payment.processing_next_attempt_at, now):
            logger.info("payment.processing.skipped_retry_gate")
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.RETRY_NOT_DUE,
                status=payment.status,
            )
        if lease_is_active(payment.processing_lease_until, now):
            logger.info("payment.processing.skipped_active_owner")
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.ACTIVE_OWNER,
                status=payment.status,
            )
        if payment.processing_attempts >= self._max_attempts:
            logger.info("payment.processing.skipped_budget")
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.NOT_ELIGIBLE,
                status=payment.status,
            )
        return None

    async def _discard_stale_result(self, payment_id: UUID) -> ProcessingResult:
        """Отбрасывает результат с устаревшим fencing и перечитывает состояние"""
        logger.info("payment.processing.stale_result")
        payment = await self._payments.get_by_id(payment_id)
        if payment is None:
            return ProcessingResult(
                payment_id=payment_id,
                disposition=ProcessingDisposition.MISSING,
            )
        skipped = await self._skip_if_ineligible(payment)
        if skipped is not None:
            return skipped
        return ProcessingResult(
            payment_id=payment_id,
            disposition=ProcessingDisposition.STALE,
            status=payment.status,
        )
