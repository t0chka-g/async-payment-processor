"""Сценарий атомарного создания платежа и первоначального Outbox-события"""

import logging
from uuid import uuid4

from payment_processor.application.contracts import (
    CreatePaymentCommand,
    CreatePaymentResult,
    OutboxInsert,
    PaymentInsert,
)
from payment_processor.application.events import (
    EventType,
    build_event_envelope,
    routing_key_for,
)
from payment_processor.application.fingerprint import compute_request_fingerprint
from payment_processor.application.ports import UnitOfWorkFactory
from payment_processor.domain.entities import Payment, validate_amount
from payment_processor.domain.errors import IdempotencyConflict
from payment_processor.domain.policies import created_deduplication_key

logger = logging.getLogger(__name__)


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
    envelope = build_event_envelope(
        event_id=event_id,
        event_type=EventType.PAYMENT_CREATED,
        occurred_at=payment.created_at,
        correlation_id=payment.correlation_id,
        payment_id=payment.id,
    )
    return OutboxInsert(
        id=event_id,
        aggregate_id=payment.id,
        event_type=envelope.event_type.value,
        event_version=envelope.event_version,
        payload=envelope.to_payload(),
        routing_key=routing_key_for(envelope.event_type),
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
