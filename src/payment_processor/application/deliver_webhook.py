"""Сценарий доставки webhook с lease, fencing и HTTP вне транзакции"""

import logging
from uuid import UUID

from payment_processor.application.contracts import (
    WebhookDeliveryResult,
    WebhookDisposition,
)
from payment_processor.application.ports import WebhookPayments, WebhookSender
from payment_processor.application.webhook_contract import (
    InvalidWebhookNotification,
    build_webhook_notification,
)
from payment_processor.core.logging import bind_correlation_context
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import WebhookStatus
from payment_processor.domain.policies import (
    MAX_ATTEMPTS,
    lease_is_active,
    retry_deadline_reached,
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
    ) -> None:
        self._payments = payments
        self._sender = sender
        self._lease_ttl_seconds = lease_ttl_seconds
        self._max_attempts = max_attempts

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
                return WebhookDeliveryResult(
                    payment_id=payment.id,
                    disposition=WebhookDisposition.FAILED,
                    webhook_event_id=current.webhook_event_id,
                    error_code="invalid_webhook_notification",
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
                return WebhookDeliveryResult(
                    payment_id=payment.id,
                    disposition=WebhookDisposition.FAILED,
                    webhook_event_id=notification.event_id,
                    error_code=http_result.error_code,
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
            logger.info("webhook.skipped_budget")
            return WebhookDeliveryResult(
                payment_id=payment.id,
                disposition=WebhookDisposition.NOT_ELIGIBLE,
                webhook_event_id=payment.webhook_event_id,
            )
        return None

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
