"""Репозиторий платежей: чтение, идемпотентная вставка, lease и fencing"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payment_processor.domain.entities import Payment, validate_amount
from payment_processor.domain.enums import Currency, PaymentStatus
from payment_processor.domain.policies import MAX_ATTEMPTS
from payment_processor.infrastructure.persistence.mapping import payment_from_model
from payment_processor.infrastructure.persistence.models import PaymentModel
from payment_processor.infrastructure.persistence.session import updated_one


@dataclass(frozen=True, slots=True)
class NewPayment:
    """Данные для атомарной вставки платежа"""

    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    idempotency_key: str
    request_fingerprint: str
    webhook_url: str
    correlation_id: UUID


@dataclass(frozen=True, slots=True)
class LeaseGrant:
    """Результат успешного получения lease"""

    token: UUID
    generation: int
    attempts: int


class PaymentRepository:
    """Атомарные операции над таблицей payments без самостоятельного commit"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""
        row = await self._session.get(PaymentModel, payment_id)
        if row is None:
            return None
        return payment_from_model(row)

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        """Возвращает платеж по ключу идемпотентности"""
        row = await self._session.scalar(
            select(PaymentModel).where(PaymentModel.idempotency_key == idempotency_key)
        )
        if row is None:
            return None
        return payment_from_model(row)

    async def current_timestamp(self) -> datetime:
        """Возвращает clock_timestamp() PostgreSQL"""
        value = await self._session.scalar(select(func.clock_timestamp()))
        if not isinstance(value, datetime):
            raise RuntimeError("PostgreSQL clock_timestamp() did not return datetime")
        return value

    async def insert_idempotent(self, payment: NewPayment) -> Payment | None:
        """Вставляет платеж или возвращает None при конфликте ключа

        Args:
            payment: Данные нового платежа

        Returns:
            Созданный платеж либо None, если ключ уже существует
        """
        amount = validate_amount(payment.amount)
        statement = (
            insert(PaymentModel)
            .values(
                id=payment.id,
                amount=amount,
                currency=payment.currency.value,
                description=payment.description,
                metadata_=payment.metadata,
                status=PaymentStatus.PENDING.value,
                idempotency_key=payment.idempotency_key,
                request_fingerprint=payment.request_fingerprint,
                webhook_url=payment.webhook_url,
                correlation_id=payment.correlation_id,
                created_at=func.clock_timestamp(),
                updated_at=func.clock_timestamp(),
            )
            .on_conflict_do_nothing(index_elements=["idempotency_key"])
            .returning(PaymentModel)
        )
        row = await self._session.scalar(statement)
        if row is None:
            return None
        return payment_from_model(row)

    async def acquire_processing_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> LeaseGrant | None:
        """Атомарно получает processing lease, если операция eligible"""
        token = uuid4()
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status == PaymentStatus.PENDING.value,
                PaymentModel.processing_exhausted_at.is_(None),
                PaymentModel.processing_attempts < max_attempts,
                or_(
                    PaymentModel.processing_next_attempt_at.is_(None),
                    PaymentModel.processing_next_attempt_at <= func.clock_timestamp(),
                ),
                or_(
                    PaymentModel.processing_lease_until.is_(None),
                    PaymentModel.processing_lease_until <= func.clock_timestamp(),
                ),
            )
            .values(
                processing_token=token,
                processing_generation=PaymentModel.processing_generation + 1,
                processing_attempts=PaymentModel.processing_attempts + 1,
                processing_lease_until=func.clock_timestamp()
                + func.make_interval(0, 0, 0, 0, 0, 0, lease_ttl_seconds),
                updated_at=func.clock_timestamp(),
            )
            .returning(
                PaymentModel.processing_generation,
                PaymentModel.processing_attempts,
            )
        )
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return LeaseGrant(token=token, generation=row[0], attempts=row[1])

    async def finalize_processing(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        result: PaymentStatus,
        webhook_event_id: UUID,
    ) -> bool:
        """Фиксирует терминальный результат процессинга при совпадении fencing"""
        if result not in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}:
            raise ValueError("Processing result must be terminal")

        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status == PaymentStatus.PENDING.value,
                PaymentModel.processing_token == token,
                PaymentModel.processing_generation == generation,
                PaymentModel.processing_lease_until > func.clock_timestamp(),
            )
            .values(
                status=result.value,
                processed_at=func.clock_timestamp(),
                webhook_status="pending",
                webhook_event_id=webhook_event_id,
                webhook_next_attempt_at=func.clock_timestamp(),
                processing_token=None,
                processing_lease_until=None,
                processing_next_attempt_at=None,
                updated_at=func.clock_timestamp(),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)

    async def acquire_webhook_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> LeaseGrant | None:
        """Атомарно получает webhook lease, если доставка eligible"""
        token = uuid4()
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status.in_(
                    (PaymentStatus.SUCCEEDED.value, PaymentStatus.FAILED.value)
                ),
                PaymentModel.webhook_status == "pending",
                PaymentModel.webhook_attempts < max_attempts,
                or_(
                    PaymentModel.webhook_next_attempt_at.is_(None),
                    PaymentModel.webhook_next_attempt_at <= func.clock_timestamp(),
                ),
                or_(
                    PaymentModel.webhook_lease_until.is_(None),
                    PaymentModel.webhook_lease_until <= func.clock_timestamp(),
                ),
            )
            .values(
                webhook_token=token,
                webhook_generation=PaymentModel.webhook_generation + 1,
                webhook_attempts=PaymentModel.webhook_attempts + 1,
                webhook_lease_until=func.clock_timestamp()
                + func.make_interval(0, 0, 0, 0, 0, 0, lease_ttl_seconds),
                updated_at=func.clock_timestamp(),
            )
            .returning(
                PaymentModel.webhook_generation,
                PaymentModel.webhook_attempts,
            )
        )
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return LeaseGrant(token=token, generation=row[0], attempts=row[1])

    async def finalize_webhook_delivery(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
    ) -> bool:
        """Фиксирует успешную доставку webhook при совпадении fencing"""
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.webhook_status == "pending",
                PaymentModel.webhook_token == token,
                PaymentModel.webhook_generation == generation,
                PaymentModel.webhook_lease_until > func.clock_timestamp(),
            )
            .values(
                webhook_status="delivered",
                webhook_delivered_at=func.clock_timestamp(),
                webhook_token=None,
                webhook_lease_until=None,
                webhook_next_attempt_at=None,
                updated_at=func.clock_timestamp(),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)

    async def schedule_processing_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        """Освобождает processing lease и ставит авторитетный retry-gate"""
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status == PaymentStatus.PENDING.value,
                PaymentModel.processing_token == token,
                PaymentModel.processing_generation == generation,
                PaymentModel.processing_lease_until > func.clock_timestamp(),
            )
            .values(
                processing_token=None,
                processing_lease_until=None,
                processing_next_attempt_at=func.clock_timestamp()
                + func.make_interval(0, 0, 0, 0, 0, 0, delay_seconds),
                processing_last_error_code=error_code,
                updated_at=func.clock_timestamp(),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)

    async def exhaust_processing(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
    ) -> bool:
        """Фиксирует окончательный технический отказ процессинга"""
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status == PaymentStatus.PENDING.value,
                PaymentModel.processing_token == token,
                PaymentModel.processing_generation == generation,
                PaymentModel.processing_lease_until > func.clock_timestamp(),
            )
            .values(
                processing_exhausted_at=func.clock_timestamp(),
                processing_token=None,
                processing_lease_until=None,
                processing_next_attempt_at=None,
                processing_last_error_code=error_code,
                updated_at=func.clock_timestamp(),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)

    async def schedule_webhook_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        """Освобождает webhook lease и ставит авторитетный retry-gate"""
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.webhook_status == "pending",
                PaymentModel.webhook_token == token,
                PaymentModel.webhook_generation == generation,
                PaymentModel.webhook_lease_until > func.clock_timestamp(),
            )
            .values(
                webhook_token=None,
                webhook_lease_until=None,
                webhook_next_attempt_at=func.clock_timestamp()
                + func.make_interval(0, 0, 0, 0, 0, 0, delay_seconds),
                webhook_last_error_code=error_code,
                updated_at=func.clock_timestamp(),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)

    async def exhaust_webhook(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
    ) -> bool:
        """Фиксирует окончательный отказ доставки webhook"""
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.webhook_status == "pending",
                PaymentModel.webhook_token == token,
                PaymentModel.webhook_generation == generation,
                PaymentModel.webhook_lease_until > func.clock_timestamp(),
            )
            .values(
                webhook_status="exhausted",
                webhook_token=None,
                webhook_lease_until=None,
                webhook_next_attempt_at=None,
                webhook_last_error_code=error_code,
                updated_at=func.clock_timestamp(),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)
