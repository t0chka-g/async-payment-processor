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
from payment_processor.application.outbox_events import (
    PROCESSING_CONTINUATION_TYPES,
    WEBHOOK_CONTINUATION_TYPES,
    build_processing_dead_event,
    build_processing_recover_event,
    build_processing_retry_event,
    build_webhook_dead_event,
    build_webhook_recover_event,
    build_webhook_retry_event,
)
from payment_processor.application.ports import OutboxStore, PaymentReader, PaymentStore
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.domain.policies import (
    lease_is_active,
    processing_recover_deduplication_key,
    retry_deadline_reached,
    webhook_recover_deduplication_key,
)
from payment_processor.domain.transitions import is_terminal_payment_status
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
                available_at=event.available_at,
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

    async def schedule_processing_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        """Фиксирует retry-gate и Outbox retry-событие одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            scheduled = await payments.schedule_processing_retry(
                payment_id,
                token=token,
                generation=generation,
                delay_seconds=delay_seconds,
                error_code=error_code,
            )
            if not scheduled:
                return False
            payment = await payments.get_by_id(payment_id)
            if payment is None or payment.processing_next_attempt_at is None:
                raise RuntimeError("Scheduled processing retry is missing deadline")
            await _insert_outbox(
                session,
                build_processing_retry_event(
                    payment_id=payment.id,
                    correlation_id=payment.correlation_id,
                    generation=generation,
                    occurred_at=payment.updated_at,
                    available_at=payment.processing_next_attempt_at,
                ),
            )
            return True

    async def exhaust_processing(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
    ) -> bool:
        """Фиксирует exhaustion процессинга и DLQ Outbox-событие одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            exhausted = await payments.exhaust_processing(
                payment_id,
                token=token,
                generation=generation,
                error_code=error_code,
            )
            if not exhausted:
                return False
            payment = await payments.get_by_id(payment_id)
            if payment is None or payment.processing_exhausted_at is None:
                raise RuntimeError("Exhausted processing is missing marker")
            await _insert_outbox(
                session,
                build_processing_dead_event(
                    payment_id=payment.id,
                    correlation_id=payment.correlation_id,
                    attempts=payment.processing_attempts,
                    error_code=error_code,
                    error_category=error_category,
                    failed_at=payment.processing_exhausted_at,
                    original_event_type=original_event_type,
                    original_event_version=original_event_version,
                ),
            )
            return True

    async def exhaust_processing_if_unowned(
        self,
        payment_id: UUID,
        *,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
        max_attempts: int,
    ) -> bool:
        """Исчерпывает процессинг без владельца и пишет DLQ одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            exhausted = await payments.exhaust_processing_if_unowned(
                payment_id,
                error_code=error_code,
                max_attempts=max_attempts,
            )
            if not exhausted:
                current = await payments.get_by_id(payment_id)
                return (
                    current is not None and current.processing_exhausted_at is not None
                )
            payment = await payments.get_by_id(payment_id)
            if payment is None or payment.processing_exhausted_at is None:
                raise RuntimeError("Exhausted processing is missing marker")
            await _insert_outbox(
                session,
                build_processing_dead_event(
                    payment_id=payment.id,
                    correlation_id=payment.correlation_id,
                    attempts=payment.processing_attempts,
                    error_code=error_code,
                    error_category=error_category,
                    failed_at=payment.processing_exhausted_at,
                    original_event_type=original_event_type,
                    original_event_version=original_event_version,
                ),
            )
            return True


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

    async def schedule_webhook_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        """Фиксирует webhook retry-gate и Outbox retry-событие одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            scheduled = await payments.schedule_webhook_retry(
                payment_id,
                token=token,
                generation=generation,
                delay_seconds=delay_seconds,
                error_code=error_code,
            )
            if not scheduled:
                return False
            payment = await payments.get_by_id(payment_id)
            if payment is None or payment.webhook_next_attempt_at is None:
                raise RuntimeError("Scheduled webhook retry is missing deadline")
            await _insert_outbox(
                session,
                build_webhook_retry_event(
                    payment_id=payment.id,
                    correlation_id=payment.correlation_id,
                    generation=generation,
                    occurred_at=payment.updated_at,
                    available_at=payment.webhook_next_attempt_at,
                ),
            )
            return True

    async def exhaust_webhook(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
    ) -> bool:
        """Фиксирует exhaustion webhook и DLQ Outbox-событие одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            exhausted = await payments.exhaust_webhook(
                payment_id,
                token=token,
                generation=generation,
                error_code=error_code,
            )
            if not exhausted:
                return False
            payment = await payments.get_by_id(payment_id)
            if payment is None:
                raise RuntimeError("Exhausted webhook payment is missing")
            failed_at = payment.updated_at
            await _insert_outbox(
                session,
                build_webhook_dead_event(
                    payment_id=payment.id,
                    correlation_id=payment.correlation_id,
                    attempts=payment.webhook_attempts,
                    error_code=error_code,
                    error_category=error_category,
                    failed_at=failed_at,
                    original_event_type=original_event_type,
                    original_event_version=original_event_version,
                ),
            )
            return True

    async def exhaust_webhook_if_unowned(
        self,
        payment_id: UUID,
        *,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
        max_attempts: int,
    ) -> bool:
        """Исчерпывает webhook без владельца и пишет DLQ одной транзакцией"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            exhausted = await payments.exhaust_webhook_if_unowned(
                payment_id,
                error_code=error_code,
                max_attempts=max_attempts,
            )
            if not exhausted:
                current = await payments.get_by_id(payment_id)
                return (
                    current is not None
                    and current.webhook_status is WebhookStatus.EXHAUSTED
                )
            payment = await payments.get_by_id(payment_id)
            if payment is None:
                raise RuntimeError("Exhausted webhook payment is missing")
            await _insert_outbox(
                session,
                build_webhook_dead_event(
                    payment_id=payment.id,
                    correlation_id=payment.correlation_id,
                    attempts=payment.webhook_attempts,
                    error_code=error_code,
                    error_category=error_category,
                    failed_at=payment.updated_at,
                    original_event_type=original_event_type,
                    original_event_version=original_event_version,
                ),
            )
            return True


class SqlAlchemyRecoveryStore:
    """Транзакционное восстановление незавершенных операций без третьей таблицы"""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def list_recovery_candidate_ids(self, *, batch_size: int) -> list[UUID]:
        """Возвращает ограниченную пачку кандидатов recovery"""
        async with session_scope(self._session_factory) as session:
            return await PaymentRepository(session).list_recovery_candidate_ids(
                batch_size=batch_size,
            )

    async def recover_payment(self, payment_id: UUID, *, max_attempts: int) -> bool:
        """Блокирует платеж и планирует continuation либо окончательный отказ"""
        async with transaction_scope(self._session_factory) as session:
            payments = PaymentRepository(session)
            outbox = OutboxRepository(session)
            payment = await payments.lock_by_id(payment_id)
            if payment is None:
                return False
            now = await payments.current_timestamp()
            changed = False
            if (
                payment.status is PaymentStatus.PENDING
                and payment.processing_exhausted_at is None
            ):
                changed = await _recover_processing(
                    session,
                    payments,
                    outbox,
                    payment,
                    now=now,
                    max_attempts=max_attempts,
                )
                payment = await payments.get_by_id(payment_id)
                if payment is None:
                    return changed
            if (
                is_terminal_payment_status(payment.status)
                and payment.webhook_status is WebhookStatus.PENDING
            ):
                webhook_changed = await _recover_webhook(
                    session,
                    payments,
                    outbox,
                    payment,
                    now=now,
                    max_attempts=max_attempts,
                )
                changed = changed or webhook_changed
            return changed


async def _insert_outbox(session: AsyncSession, event: OutboxInsert) -> None:
    """Вставляет Outbox-событие, игнорируя повтор того же deduplication_key"""
    await OutboxRepository(session).insert_event(
        NewOutboxEvent(
            id=event.id,
            aggregate_id=event.aggregate_id,
            event_type=event.event_type,
            event_version=event.event_version,
            payload=event.payload,
            routing_key=event.routing_key,
            correlation_id=event.correlation_id,
            deduplication_key=event.deduplication_key,
            available_at=event.available_at,
        )
    )


async def _recover_processing(
    session: AsyncSession,
    payments: PaymentRepository,
    outbox: OutboxRepository,
    payment: Payment,
    *,
    now: datetime,
    max_attempts: int,
) -> bool:
    """Восстанавливает незавершенный процессинг после повторной проверки состояния"""
    if lease_is_active(payment.processing_lease_until, now):
        return False
    await payments.clear_expired_processing_lease(payment.id)
    if payment.processing_attempts >= max_attempts:
        exhausted = await payments.exhaust_processing_if_unowned(
            payment.id,
            error_code=payment.processing_last_error_code or "gateway_timeout",
            max_attempts=max_attempts,
        )
        if not exhausted:
            current = await payments.get_by_id(payment.id)
            return current is not None and current.processing_exhausted_at is not None
        current = await payments.get_by_id(payment.id)
        if current is None or current.processing_exhausted_at is None:
            raise RuntimeError("Recovered processing exhaustion is missing marker")
        await _insert_outbox(
            session,
            build_processing_dead_event(
                payment_id=current.id,
                correlation_id=current.correlation_id,
                attempts=current.processing_attempts,
                error_code=current.processing_last_error_code or "gateway_timeout",
                error_category="transient",
                failed_at=current.processing_exhausted_at,
                original_event_type="payment.processing.retry",
                original_event_version=1,
            ),
        )
        return True

    available_at = now
    if not retry_deadline_reached(payment.processing_next_attempt_at, now):
        if payment.processing_next_attempt_at is None:
            return False
        available_at = payment.processing_next_attempt_at

    if await outbox.has_unpublished_event(payment.id, PROCESSING_CONTINUATION_TYPES):
        return False
    recover_key = processing_recover_deduplication_key(
        payment.id,
        payment.processing_generation,
    )
    if await outbox.get_by_deduplication_key(recover_key) is not None:
        return False
    await _insert_outbox(
        session,
        build_processing_recover_event(
            payment_id=payment.id,
            correlation_id=payment.correlation_id,
            generation=payment.processing_generation,
            occurred_at=now,
            available_at=available_at,
        ),
    )
    return True


async def _recover_webhook(
    session: AsyncSession,
    payments: PaymentRepository,
    outbox: OutboxRepository,
    payment: Payment,
    *,
    now: datetime,
    max_attempts: int,
) -> bool:
    """Восстанавливает незавершенную доставку webhook после повторной проверки"""
    if lease_is_active(payment.webhook_lease_until, now):
        return False
    await payments.clear_expired_webhook_lease(payment.id)
    if payment.webhook_attempts >= max_attempts:
        exhausted = await payments.exhaust_webhook_if_unowned(
            payment.id,
            error_code=payment.webhook_last_error_code or "webhook_timeout",
            max_attempts=max_attempts,
        )
        if not exhausted:
            current = await payments.get_by_id(payment.id)
            return (
                current is not None
                and current.webhook_status is WebhookStatus.EXHAUSTED
            )
        current = await payments.get_by_id(payment.id)
        if current is None:
            raise RuntimeError("Recovered webhook exhaustion payment is missing")
        await _insert_outbox(
            session,
            build_webhook_dead_event(
                payment_id=current.id,
                correlation_id=current.correlation_id,
                attempts=current.webhook_attempts,
                error_code=current.webhook_last_error_code or "webhook_timeout",
                error_category="transient",
                failed_at=current.updated_at,
                original_event_type="payment.webhook.retry",
                original_event_version=1,
            ),
        )
        return True

    available_at = now
    if not retry_deadline_reached(payment.webhook_next_attempt_at, now):
        if payment.webhook_next_attempt_at is None:
            available_at = now
        else:
            available_at = payment.webhook_next_attempt_at

    if await outbox.has_unpublished_event(payment.id, WEBHOOK_CONTINUATION_TYPES):
        return False
    recover_key = webhook_recover_deduplication_key(
        payment.id,
        payment.webhook_generation,
    )
    if await outbox.get_by_deduplication_key(recover_key) is not None:
        return False
    await _insert_outbox(
        session,
        build_webhook_recover_event(
            payment_id=payment.id,
            correlation_id=payment.correlation_id,
            generation=payment.webhook_generation,
            occurred_at=now,
            available_at=available_at,
        ),
    )
    return True
