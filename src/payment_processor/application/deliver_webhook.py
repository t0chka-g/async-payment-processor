"""Сценарий доставки webhook с lease, fencing и HTTP вне транзакции"""

import logging
from uuid import UUID

from payment_processor.application.contracts import (
    WebhookDeliveryResult,
    WebhookDisposition,
)
from payment_processor.application.events import SUPPORTED_EVENT_VERSION, EventType
from payment_processor.application.ports import WebhookPayments, WebhookSender
from payment_processor.application.webhook_contract import (
    InvalidWebhookNotification,
    build_webhook_notification,
)
from payment_processor.core.logging import bind_correlation_context
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import ErrorCategory, WebhookStatus
from payment_processor.domain.policies import (
    ERROR_INVALID_WEBHOOK_NOTIFICATION,
    ERROR_WEBHOOK_TIMEOUT,
    MAX_ATTEMPTS,
    classify_error,
    has_remaining_attempts,
    lease_is_active,
    retry_deadline_reached,
    retry_delay_seconds,
)
from payment_processor.domain.transitions import is_terminal_payment_status

logger = logging.getLogger(__name__)


class DeliverWebhook:
    """Доставляет уведомление терминального платежа и фиксирует успех fencing-ом"""

    def __init__(
        self,
        payments: WebhookPayments,
        sender: WebhookSender,
        *,
        lease_ttl_seconds: float,
        max_attempts: int = MAX_ATTEMPTS,
        retry_base_delay: float = 2.0,
        original_event_type: str = EventType.WEBHOOK_RETRY.value,
        original_event_version: int = SUPPORTED_EVENT_VERSION,
    ) -> None:
        self._payments = payments
        self._sender = sender
        self._lease_ttl_seconds = lease_ttl_seconds
        self._max_attempts = max_attempts
        self._retry_base_delay = retry_base_delay
        self._original_event_type = original_event_type
        self._original_event_version = original_event_version

    async def execute(self, payment_id: UUID) -> WebhookDeliveryResult:
        """Проверяет eligibility, отправляет webhook и сохраняет успешный результат

        Args:
            payment_id: Идентификатор платежа из авторитетного хранилища

        Returns:
            Исход доставки без изменения бизнес-статуса платежа
        """
        payment = await self._payments.get_by_id(payment_id)
        if payment is None:
            logger.info(
                "webhook.missing",
                extra={"payment_id": str(payment_id), "operation": "deliver_webhook"},
            )
            return WebhookDeliveryResult(
                payment_id=payment_id,
                disposition=WebhookDisposition.MISSING,
            )

        with bind_correlation_context(
            payment_id=str(payment.id),
            correlation_id=str(payment.correlation_id),
            operation="deliver_webhook",
        ):
            skipped = await self._skip_if_ineligible(payment)
            if skipped is not None:
                return skipped

            lease = await self._payments.acquire_webhook_lease(
                payment.id,
                lease_ttl_seconds=self._lease_ttl_seconds,
            )
            if lease is None:
                reloaded = await self._payments.get_by_id(payment.id)
                if reloaded is None:
                    return WebhookDeliveryResult(
                        payment_id=payment.id,
                        disposition=WebhookDisposition.MISSING,
                    )
                classified = await self._skip_if_ineligible(reloaded)
                if classified is not None:
                    return classified
                return WebhookDeliveryResult(
                    payment_id=payment.id,
                    disposition=WebhookDisposition.NOT_ELIGIBLE,
                    webhook_event_id=reloaded.webhook_event_id,
                )

            logger.info(
                "webhook.started",
                extra={
                    "attempt": lease.attempts,
                    "generation": lease.generation,
                },
            )
            current = await self._payments.get_by_id(payment.id)
            if current is None:
                return WebhookDeliveryResult(
                    payment_id=payment.id,
                    disposition=WebhookDisposition.MISSING,
                )

            try:
                notification = build_webhook_notification(current)
            except InvalidWebhookNotification:
                return await self._schedule_failure(
                    payment.id,
                    token=lease.token,
                    generation=lease.generation,
                    attempts=lease.attempts,
                    error_code=ERROR_INVALID_WEBHOOK_NOTIFICATION,
                    webhook_event_id=current.webhook_event_id,
                )

            http_result = await self._sender.send(
                current.webhook_url,
                headers=notification.headers(),
                body=notification.serialize(),
            )
            if not http_result.delivered:
                logger.info(
                    "webhook.failed",
                    extra={
                        "attempt": lease.attempts,
                        "generation": lease.generation,
                        "error_code": http_result.error_code,
                    },
                )
                return await self._schedule_failure(
                    payment.id,
                    token=lease.token,
                    generation=lease.generation,
                    attempts=lease.attempts,
                    error_code=http_result.error_code or ERROR_WEBHOOK_TIMEOUT,
                    webhook_event_id=notification.event_id,
                )

            committed = await self._payments.finalize_webhook_delivery(
                payment.id,
                token=lease.token,
                generation=lease.generation,
            )
            if not committed:
                return await self._discard_stale_result(payment.id)

            logger.info(
                "webhook.delivered",
                extra={
                    "attempt": lease.attempts,
                    "generation": lease.generation,
                },
            )
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.DELIVERED,
                webhook_event_id=notification.event_id,
            )

    async def _skip_if_ineligible(
        self,
        payment: Payment,
    ) -> WebhookDeliveryResult | None:
        """Возвращает skip-исход, если доставку сейчас нельзя начинать"""
        if not is_terminal_payment_status(payment.status):
            logger.info("webhook.skipped_not_terminal")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.NOT_TERMINAL,
            )
        if payment.webhook_status is WebhookStatus.DELIVERED:
            logger.info("webhook.skipped_delivered")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.ALREADY_DELIVERED,
                webhook_event_id=payment.webhook_event_id,
            )
        if payment.webhook_status is WebhookStatus.EXHAUSTED:
            logger.info("webhook.skipped_exhausted")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.EXHAUSTED,
                webhook_event_id=payment.webhook_event_id,
            )
        if payment.webhook_status is not WebhookStatus.PENDING:
            logger.info("webhook.skipped_not_ready")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.NOT_ELIGIBLE,
                webhook_event_id=payment.webhook_event_id,
            )

        now = await self._payments.current_time()
        if not retry_deadline_reached(payment.webhook_next_attempt_at, now):
            logger.info("webhook.skipped_retry_gate")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.RETRY_NOT_DUE,
                webhook_event_id=payment.webhook_event_id,
            )
        if lease_is_active(payment.webhook_lease_until, now):
            logger.info("webhook.skipped_active_owner")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.ACTIVE_OWNER,
                webhook_event_id=payment.webhook_event_id,
            )
        if payment.webhook_attempts >= self._max_attempts:
            exhausted = await self._payments.exhaust_webhook_if_unowned(
                payment.id,
                error_code=payment.webhook_last_error_code or ERROR_WEBHOOK_TIMEOUT,
                error_category=ErrorCategory.TRANSIENT.value,
                original_event_type=self._original_event_type,
                original_event_version=self._original_event_version,
                max_attempts=self._max_attempts,
            )
            if exhausted:
                logger.info("webhook.exhausted")
                return WebhookDeliveryResult(
                    payment_id=payment.id,
                    disposition=WebhookDisposition.EXHAUSTED,
                    webhook_event_id=payment.webhook_event_id,
                )
            logger.info("webhook.skipped_budget")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.NOT_ELIGIBLE,
                webhook_event_id=payment.webhook_event_id,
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
        webhook_event_id: UUID | None,
    ) -> WebhookDeliveryResult:
        """Планирует retry либо exhaustion после ошибки доставки"""
        try:
            category = classify_error(error_code)
        except ValueError:
            category = ErrorCategory.TRANSIENT
            error_code = ERROR_WEBHOOK_TIMEOUT

        if category is ErrorCategory.PERMANENT or not has_remaining_attempts(
            attempts,
            self._max_attempts,
        ):
            committed = await self._payments.exhaust_webhook(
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
                "webhook.exhausted",
                extra={"attempt": attempts, "generation": generation},
            )
            return WebhookDeliveryResult(
                payment_id=payment_id,
                disposition=WebhookDisposition.EXHAUSTED,
                webhook_event_id=webhook_event_id,
                error_code=error_code,
            )

        delay = retry_delay_seconds(attempts, self._retry_base_delay)
        committed = await self._payments.schedule_webhook_retry(
            payment_id,
            token=token,
            generation=generation,
            delay_seconds=delay,
            error_code=error_code,
        )
        if not committed:
            return await self._discard_stale_result(payment_id)
        logger.info(
            "webhook.retry_scheduled",
            extra={"attempt": attempts, "generation": generation},
        )
        return WebhookDeliveryResult(
            payment_id=payment_id,
            disposition=WebhookDisposition.RETRY_SCHEDULED,
            webhook_event_id=webhook_event_id,
            error_code=error_code,
        )

    async def _discard_stale_result(self, payment_id: UUID) -> WebhookDeliveryResult:
        """Отбрасывает результат с устаревшим fencing и перечитывает состояние"""
        logger.info("webhook.stale_result")
        payment = await self._payments.get_by_id(payment_id)
        if payment is None:
            return WebhookDeliveryResult(
                payment_id=payment_id,
                disposition=WebhookDisposition.MISSING,
            )
        skipped = await self._skip_if_ineligible(payment)
        if skipped is not None:
            return skipped
        return WebhookDeliveryResult(
            payment_id=payment_id,
            disposition=WebhookDisposition.STALE,
            webhook_event_id=payment.webhook_event_id,
        )
