"""SQLAlchemy unit of work и адаптеры репозиториев к портам приложения"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_processor.application.contracts import (
    OutboxInsert,
    PaymentInsert,
    ProcessingLease,
    WebhookLease,
)
from payment_processor.application.ports import OutboxStore, PaymentReader, PaymentStore
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import PaymentStatus
from payment_processor.infrastructure.persistence.outbox import (
    NewOutboxEvent,
    OutboxEvent,
    OutboxRepository,
)
from payment_processor.infrastructure.persistence.payments import (
    NewPayment,
    PaymentRepository,
)
from payment_processor.infrastructure.persistence.session import (
    session_scope,
    transaction_scope,
)


class PaymentStoreAdapter:
    """Адаптер PaymentRepository к порту PaymentStore"""

    def __init__(self, repository: PaymentRepository) -> None:
        self._repository = repository

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""
        return await self._repository.get_by_id(payment_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        """Возвращает платеж по ключу идемпотентности"""
        return await self._repository.get_by_idempotency_key(idempotency_key)

    async def insert_idempotent(self, payment: PaymentInsert) -> Payment | None:
        """Вставляет платеж через инфраструктурный репозиторий"""
        return await self._repository.insert_idempotent(
            NewPayment(
                id=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                idempotency_key=payment.idempotency_key,
                request_fingerprint=payment.request_fingerprint,
                webhook_url=payment.webhook_url,
                correlation_id=payment.correlation_id,
            )
        )


class OutboxStoreAdapter:
    """Адаптер OutboxRepository к порту OutboxStore"""

    def __init__(self, repository: OutboxRepository) -> None:
        self._repository = repository

    async def insert_event(self, event: OutboxInsert) -> OutboxEvent | None:
        """Вставляет Outbox-событие через инфраструктурный репозиторий"""
        return await self._repository.insert_event(
            NewOutboxEvent(
                id=event.id,
                aggregate_id=event.aggregate_id,
                event_type=event.event_type,
                event_version=event.event_version,
                payload=event.payload,
                routing_key=event.routing_key,
                correlation_id=event.correlation_id,
                deduplication_key=event.deduplication_key,
            )
        )


class SqlAlchemyUnitOfWork:
    """Единица работы поверх одной AsyncSession"""

    payments: PaymentStore
    outbox: OutboxStore

    def __init__(self, session: AsyncSession) -> None:
        self.payments = PaymentStoreAdapter(PaymentRepository(session))
        self.outbox = OutboxStoreAdapter(OutboxRepository(session))


class SqlAlchemyUnitOfWorkFactory:
    """Открывает транзакцию READ COMMITTED для сценария создания платежа"""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[SqlAlchemyUnitOfWork]:
        """Открывает транзакционную единицу работы"""
        async with transaction_scope(self._session_factory) as session:
            yield SqlAlchemyUnitOfWork(session)


class SqlAlchemyPaymentReaderFactory:
    """Открывает сессию чтения платежа"""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[PaymentReader]:
        """Открывает сессию чтения без самостоятельной фиксации"""
        async with session_scope(self._session_factory) as session:
            reader: PaymentReader = PaymentStoreAdapter(PaymentRepository(session))
            yield reader


class SqlAlchemyProcessingPayments:
    """Короткие транзакции чтения, lease и fenced-финализации процессинга"""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""
        async with session_scope(self._session_factory) as session:
            return await PaymentRepository(session).get_by_id(payment_id)

    async def current_time(self) -> datetime:
        """Возвращает авторитетное время PostgreSQL"""
        async with session_scope(self._session_factory) as session:
            return await PaymentRepository(session).current_timestamp()

    async def acquire_processing_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
    ) -> ProcessingLease | None:
        """Фиксирует processing lease отдельной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            grant = await PaymentRepository(session).acquire_processing_lease(
                payment_id,
                lease_ttl_seconds=lease_ttl_seconds,
            )
        if grant is None:
            return None
        return ProcessingLease(
            token=grant.token,
            generation=grant.generation,
            attempts=grant.attempts,
        )

    async def finalize_processing(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        result: PaymentStatus,
        webhook_event_id: UUID,
    ) -> bool:
        """Фиксирует терминальный результат и pending webhook одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            return await PaymentRepository(session).finalize_processing(
                payment_id,
                token=token,
                generation=generation,
                result=result,
                webhook_event_id=webhook_event_id,
            )


class SqlAlchemyWebhookPayments:
    """Короткие транзакции чтения, lease и fenced-финализации webhook"""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""
        async with session_scope(self._session_factory) as session:
            return await PaymentRepository(session).get_by_id(payment_id)

    async def current_time(self) -> datetime:
        """Возвращает авторитетное время PostgreSQL"""
        async with session_scope(self._session_factory) as session:
            return await PaymentRepository(session).current_timestamp()

    async def acquire_webhook_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
    ) -> WebhookLease | None:
        """Фиксирует webhook lease отдельной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            grant = await PaymentRepository(session).acquire_webhook_lease(
                payment_id,
                lease_ttl_seconds=lease_ttl_seconds,
            )
        if grant is None:
            return None
        return WebhookLease(
            token=grant.token,
            generation=grant.generation,
            attempts=grant.attempts,
        )

    async def finalize_webhook_delivery(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
    ) -> bool:
        """Фиксирует успешную доставку webhook отдельной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            return await PaymentRepository(session).finalize_webhook_delivery(
                payment_id,
                token=token,
                generation=generation,
            )
