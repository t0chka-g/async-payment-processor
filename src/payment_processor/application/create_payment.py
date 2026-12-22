"""Сценарий атомарного создания платежа и первоначального Outbox-события"""

import logging
from datetime import UTC
from uuid import uuid4

from payment_processor.application.contracts import (
    CreatePaymentCommand,
    CreatePaymentResult,
    OutboxInsert,
    PaymentInsert,
)
from payment_processor.application.fingerprint import compute_request_fingerprint
from payment_processor.application.ports import UnitOfWorkFactory
from payment_processor.domain.entities import Payment, validate_amount
from payment_processor.domain.errors import IdempotencyConflict
from payment_processor.domain.policies import created_deduplication_key

logger = logging.getLogger(__name__)

CREATED_EVENT_TYPE = "payment.created"
CREATED_EVENT_VERSION = 1
CREATED_ROUTING_KEY = "payments.new"


class CreatePayment:
    """Создает платеж идемпотентно в одной транзакции с Outbox"""

    def __init__(self, uow_factory: UnitOfWorkFactory) -> None:
        self._uow_factory = uow_factory

    async def execute(self, command: CreatePaymentCommand) -> CreatePaymentResult:
        """Выполняет создание платежа или возвращает существующий результат

        Args:
            command: Валидированная команда создания

        Returns:
            Идентификатор, статус и время создания платежа

        Raises:
            IdempotencyConflict: Если ключ уже использован с другим payload
        """
        amount = validate_amount(command.amount)
        fingerprint = compute_request_fingerprint(
            amount=amount,
            currency=command.currency,
            description=command.description,
            metadata=command.metadata,
            webhook_url=command.webhook_url,
        )
        payment_id = uuid4()

        async with self._uow_factory() as uow:
            inserted = await uow.payments.insert_idempotent(
                PaymentInsert(
                    id=payment_id,
                    amount=amount,
                    currency=command.currency,
                    description=command.description,
                    metadata=command.metadata,
                    idempotency_key=command.idempotency_key,
                    request_fingerprint=fingerprint,
                    webhook_url=command.webhook_url,
                    correlation_id=command.correlation_id,
                )
            )
            if inserted is not None:
                await uow.outbox.insert_event(_created_event(inserted))
                logger.info(
                    "payment.created",
                    extra={
                        "payment_id": str(inserted.id),
                        "operation": "create_payment",
                    },
                )
                return _result(inserted, replayed=False)

            existing = await uow.payments.get_by_idempotency_key(
                command.idempotency_key
            )
            if existing is None:
                raise RuntimeError("Idempotency conflict row is missing")
            if existing.request_fingerprint != fingerprint:
                logger.info(
                    "payment.idempotency.conflict",
                    extra={
                        "payment_id": str(existing.id),
                        "operation": "create_payment",
                    },
                )
                raise IdempotencyConflict(
                    "The idempotency key was already used with a different payload."
                )

            logger.info(
                "payment.idempotency.replayed",
                extra={
                    "payment_id": str(existing.id),
                    "operation": "create_payment",
                },
            )
            return _result(existing, replayed=True)


def _created_event(payment: Payment) -> OutboxInsert:
    """Собирает первоначальное событие payment.created"""
    event_id = uuid4()
    occurred_at = payment.created_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    payload: dict[str, object] = {
        "event_id": str(event_id),
        "event_type": CREATED_EVENT_TYPE,
        "event_version": CREATED_EVENT_VERSION,
        "occurred_at": occurred_at,
        "correlation_id": str(payment.correlation_id),
        "aggregate_id": str(payment.id),
        "data": {"payment_id": str(payment.id)},
    }
    return OutboxInsert(
        id=event_id,
        aggregate_id=payment.id,
        event_type=CREATED_EVENT_TYPE,
        event_version=CREATED_EVENT_VERSION,
        payload=payload,
        routing_key=CREATED_ROUTING_KEY,
        correlation_id=payment.correlation_id,
        deduplication_key=created_deduplication_key(payment.id),
    )


def _result(payment: Payment, *, replayed: bool) -> CreatePaymentResult:
    """Преобразует платеж в результат сценария создания"""
    return CreatePaymentResult(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
        replayed=replayed,
    )
