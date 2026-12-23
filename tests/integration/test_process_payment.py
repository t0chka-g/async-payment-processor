import asyncio
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.payments import make_new_payment

from payment_processor.application.contracts import ProcessingDisposition
from payment_processor.application.process_payment import ProcessPayment
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope
from payment_processor.infrastructure.persistence.uow import (
    SqlAlchemyProcessingPayments,
)

pytestmark = pytest.mark.integration


class ScriptedGateway:
    """Управляемый шлюз для интеграционных тестов процессинга"""

    def __init__(
        self,
        status: PaymentStatus = PaymentStatus.SUCCEEDED,
        *,
        started: asyncio.Event | None = None,
        release: asyncio.Event | None = None,
        on_call: asyncio.Event | None = None,
    ) -> None:
        self.status = status
        self.calls: list[UUID] = []
        self.started = started
        self.release = release
        self.on_call = on_call
        self.lease_seen_during_call = False
        self._session_factory: async_sessionmaker[AsyncSession] | None = None

    def bind_session_factory(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def process(self, payment_id: UUID) -> PaymentStatus:
        self.calls.append(payment_id)
        if self.on_call is not None:
            self.on_call.set()
        if self._session_factory is not None:
            async with transaction_scope(self._session_factory) as session:
                payment = await PaymentRepository(session).get_by_id(payment_id)
            self.lease_seen_during_call = (
                payment is not None and payment.processing_token is not None
            )
        if self.started is not None:
            self.started.set()
        if self.release is not None:
            await self.release.wait()
        return self.status


def _processor(
    session_factory: async_sessionmaker[AsyncSession],
    gateway: ScriptedGateway,
    *,
    lease_ttl_seconds: float = 30.0,
) -> ProcessPayment:
    gateway.bind_session_factory(session_factory)
    return ProcessPayment(
        SqlAlchemyProcessingPayments(session_factory),
        gateway,
        lease_ttl_seconds=lease_ttl_seconds,
    )


async def _insert_payment(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        created = await PaymentRepository(session).insert_idempotent(payment)
        assert created is not None
    return payment.id


async def _load(
    session_factory: async_sessionmaker[AsyncSession],
    payment_id: UUID,
) -> Payment:
    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment_id)
    assert loaded is not None
    return loaded


async def test_successful_processing_commits_terminal_and_pending_webhook(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    gateway = ScriptedGateway(PaymentStatus.SUCCEEDED)
    result = await _processor(session_factory, gateway).execute(payment_id)
    loaded = await _load(session_factory, payment_id)

    assert result.disposition is ProcessingDisposition.COMPLETED
    assert result.ack_allowed is True
    assert result.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == [payment_id]
    assert gateway.lease_seen_during_call is True
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_status is WebhookStatus.PENDING
    assert loaded.webhook_event_id == result.webhook_event_id
    assert loaded.processed_at is not None
    assert loaded.processing_token is None
    assert loaded.processing_attempts == 1


async def test_business_decline_persists_failed_without_retry(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    gateway = ScriptedGateway(PaymentStatus.FAILED)
    result = await _processor(session_factory, gateway).execute(payment_id)
    loaded = await _load(session_factory, payment_id)

    assert result.disposition is ProcessingDisposition.COMPLETED
    assert loaded.status is PaymentStatus.FAILED
    assert loaded.webhook_status is WebhookStatus.PENDING
    assert loaded.processing_exhausted_at is None
    assert gateway.calls == [payment_id]


async def test_terminal_payment_is_not_reprocessed(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    gateway = ScriptedGateway(PaymentStatus.SUCCEEDED)
    processor = _processor(session_factory, gateway)
    first = await processor.execute(payment_id)
    second = await processor.execute(payment_id)
    loaded = await _load(session_factory, payment_id)

    assert first.disposition is ProcessingDisposition.COMPLETED
    assert second.disposition is ProcessingDisposition.ALREADY_TERMINAL
    assert second.ack_allowed is True
    assert gateway.calls == [payment_id]
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_event_id == first.webhook_event_id


async def test_concurrent_processing_grants_one_lease(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    started = asyncio.Event()
    release = asyncio.Event()
    gateway = ScriptedGateway(
        PaymentStatus.SUCCEEDED,
        started=started,
        release=release,
    )
    processor = _processor(session_factory, gateway)

    first = asyncio.create_task(processor.execute(payment_id))
    await started.wait()
    second = await processor.execute(payment_id)
    release.set()
    first_result = await first
    loaded = await _load(session_factory, payment_id)

    assert first_result.disposition is ProcessingDisposition.COMPLETED
    assert second.disposition is ProcessingDisposition.ACTIVE_OWNER
    assert second.ack_allowed is True
    assert gateway.calls == [payment_id]
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.processing_attempts == 1


async def test_stale_fencing_token_cannot_commit_result(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    started = asyncio.Event()
    release = asyncio.Event()
    stale_gateway = ScriptedGateway(
        PaymentStatus.FAILED,
        started=started,
        release=release,
    )
    stale_task = asyncio.create_task(
        _processor(session_factory, stale_gateway).execute(payment_id)
    )
    await started.wait()

    async with transaction_scope(session_factory) as session:
        await session.execute(
            text(
                """
                UPDATE payments
                SET processing_lease_until = clock_timestamp() - interval '1 second'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )

    fresh_gateway = ScriptedGateway(PaymentStatus.SUCCEEDED)
    fresh = await _processor(session_factory, fresh_gateway).execute(payment_id)
    release.set()
    stale = await stale_task
    loaded = await _load(session_factory, payment_id)

    assert fresh.disposition is ProcessingDisposition.COMPLETED
    assert stale.disposition is ProcessingDisposition.ALREADY_TERMINAL
    assert stale.ack_allowed is True
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_event_id == fresh.webhook_event_id
    assert fresh_gateway.calls == [payment_id]
    assert stale_gateway.calls == [payment_id]


async def test_retry_deadline_is_not_bypassed(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    async with transaction_scope(session_factory) as session:
        await session.execute(
            text(
                """
                UPDATE payments
                SET processing_next_attempt_at =
                    clock_timestamp() + interval '30 seconds'
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )

    gateway = ScriptedGateway(PaymentStatus.SUCCEEDED)
    result = await _processor(session_factory, gateway).execute(payment_id)
    loaded = await _load(session_factory, payment_id)

    assert result.disposition is ProcessingDisposition.RETRY_NOT_DUE
    assert result.ack_allowed is True
    assert gateway.calls == []
    assert loaded.status is PaymentStatus.PENDING
    assert loaded.processing_attempts == 0


async def test_attempt_budget_blocks_new_processing(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment_id = await _insert_payment(session_factory)
    async with transaction_scope(session_factory) as session:
        await session.execute(
            text(
                """
                UPDATE payments
                SET processing_attempts = 3
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment_id},
        )

    gateway = ScriptedGateway(PaymentStatus.SUCCEEDED)
    result = await _processor(session_factory, gateway).execute(payment_id)
    loaded = await _load(session_factory, payment_id)

    assert result.disposition is ProcessingDisposition.EXHAUSTED
    assert result.ack_allowed is True
    assert gateway.calls == []
    assert loaded.status is PaymentStatus.PENDING
    assert loaded.processing_attempts == 3
    assert loaded.processing_exhausted_at is not None


async def test_missing_payment_is_not_ackable(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = ScriptedGateway(PaymentStatus.SUCCEEDED)
    result = await _processor(session_factory, gateway).execute(uuid4())

    assert result.disposition is ProcessingDisposition.MISSING
    assert result.ack_allowed is False
    assert gateway.calls == []
