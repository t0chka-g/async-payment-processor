"""Сценарий процессинга платежа с lease, fencing и вызовом шлюза вне транзакции"""

import asyncio
import logging
from uuid import UUID, uuid4

from payment_processor.application.contracts import (
    ProcessingDisposition,
    ProcessingResult,
)
from payment_processor.application.events import SUPPORTED_EVENT_VERSION, EventType
from payment_processor.application.ports import PaymentGateway, ProcessingPayments
from payment_processor.core.logging import bind_correlation_context
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import ErrorCategory
from payment_processor.domain.policies import (
    ERROR_GATEWAY_TIMEOUT,
    MAX_ATTEMPTS,
    classify_error,
    has_remaining_attempts,
    lease_is_active,
    retry_deadline_reached,
    retry_delay_seconds,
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
        retry_base_delay: float = 2.0,
        original_event_type: str = EventType.PAYMENT_CREATED.value,
        original_event_version: int = SUPPORTED_EVENT_VERSION,
    ) -> None:
        self._payments = payments
        self._gateway = gateway
        self._lease_ttl_seconds = lease_ttl_seconds
        self._max_attempts = max_attempts
        self._retry_base_delay = retry_base_delay
        self._original_event_type = original_event_type
        self._original_event_version = original_event_version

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
            try:
                gateway_status = await self._gateway.process(payment.id)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.info(
                    "payment.processing.gateway_failed",
                    extra={
                        "attempt": lease.attempts,
                        "generation": lease.generation,
                        "error_code": ERROR_GATEWAY_TIMEOUT,
                    },
                )
                return await self._schedule_failure(
                    payment.id,
                    token=lease.token,
                    generation=lease.generation,
                    attempts=lease.attempts,
                    error_code=ERROR_GATEWAY_TIMEOUT,
                )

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
            exhausted = await self._payments.exhaust_processing_if_unowned(
                payment.id,
                error_code=payment.processing_last_error_code or ERROR_GATEWAY_TIMEOUT,
                error_category=ErrorCategory.TRANSIENT.value,
                original_event_type=self._original_event_type,
                original_event_version=self._original_event_version,
                max_attempts=self._max_attempts,
            )
            if exhausted:
                logger.info("payment.processing.exhausted")
                return ProcessingResult(
                    payment_id=payment.id,
                    disposition=ProcessingDisposition.EXHAUSTED,
                    status=payment.status,
                )
            logger.info("payment.processing.skipped_budget")
            return ProcessingResult(
                payment_id=payment.id,
                disposition=ProcessingDisposition.NOT_ELIGIBLE,
                status=payment.status,
            )
        return None

    async def _schedule_failure(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        attempts: int,
        error_code: str,
    ) -> ProcessingResult:
        """Планирует retry либо exhaustion после технической ошибки шлюза"""
        category = classify_error(error_code)
        if category is ErrorCategory.PERMANENT or not has_remaining_attempts(
            attempts,
            self._max_attempts,
        ):
            committed = await self._payments.exhaust_processing(
                payment_id,
                token=token,
                generation=generation,
                error_code=error_code,
                error_category=category.value,
                original_event_type=self._original_event_type,
                original_event_version=self._original_event_version,
            )
            if not committed:
                return await self._discard_stale_result(payment_id)
            logger.info(
                "payment.processing.exhausted",
                extra={"attempt": attempts, "generation": generation},
            )
            return ProcessingResult(
                payment_id=payment_id,
                disposition=ProcessingDisposition.EXHAUSTED,
            )

        delay = retry_delay_seconds(attempts, self._retry_base_delay)
        committed = await self._payments.schedule_processing_retry(
            payment_id,
            token=token,
            generation=generation,
            delay_seconds=delay,
            error_code=error_code,
        )
        if not committed:
            return await self._discard_stale_result(payment_id)
        logger.info(
            "payment.processing.retry_scheduled",
            extra={"attempt": attempts, "generation": generation},
        )
        return ProcessingResult(
            payment_id=payment_id,
            disposition=ProcessingDisposition.RETRY_SCHEDULED,
        )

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
