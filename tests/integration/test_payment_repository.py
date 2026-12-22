import asyncio
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.payments import make_new_payment

from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_insert_and_lookup(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment(amount=Decimal("15.00"))
    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        created = await repo.insert_idempotent(payment)
        assert created is not None
        loaded = await repo.get_by_id(payment.id)
        by_key = await repo.get_by_idempotency_key(payment.idempotency_key)

    assert loaded is not None
    assert by_key is not None
    assert loaded.id == payment.id
    assert loaded.amount == Decimal("15.00")
    assert loaded.status is PaymentStatus.PENDING
    assert loaded.webhook_status is WebhookStatus.NOT_READY
    assert by_key.id == payment.id


@pytest.mark.asyncio
async def test_idempotent_insert_does_not_create_second_row(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first = make_new_payment(idempotency_key="shared-key")
    second = make_new_payment(idempotency_key="shared-key", fingerprint="b" * 64)

    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        created = await repo.insert_idempotent(first)
        conflict = await repo.insert_idempotent(second)
        existing = await repo.get_by_idempotency_key("shared-key")

    assert created is not None
    assert conflict is None
    assert existing is not None
    assert existing.id == first.id


@pytest.mark.asyncio
async def test_concurrent_idempotent_inserts_create_one_payment(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async def _insert() -> bool:
        async with transaction_scope(session_factory) as session:
            created = await PaymentRepository(session).insert_idempotent(
                make_new_payment(idempotency_key="concurrent-key")
            )
            return created is not None

    results = await asyncio.gather(*[_insert() for _ in range(20)])
    assert sum(results) == 1

    async with transaction_scope(session_factory) as session:
        existing = await PaymentRepository(session).get_by_idempotency_key(
            "concurrent-key"
        )
    assert existing is not None


@pytest.mark.asyncio
async def test_processing_lease_is_exclusive_and_fenced(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        assert await repo.insert_idempotent(payment) is not None
        first = await repo.acquire_processing_lease(payment.id, lease_ttl_seconds=30)
        second = await repo.acquire_processing_lease(payment.id, lease_ttl_seconds=30)

    assert first is not None
    assert second is None
    assert first.attempts == 1
    assert first.generation == 1

    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        stale = await repo.finalize_processing(
            payment.id,
            token=uuid4(),
            generation=first.generation,
            result=PaymentStatus.SUCCEEDED,
            webhook_event_id=uuid4(),
        )
        accepted = await repo.finalize_processing(
            payment.id,
            token=first.token,
            generation=first.generation,
            result=PaymentStatus.SUCCEEDED,
            webhook_event_id=uuid4(),
        )
        loaded = await repo.get_by_id(payment.id)

    assert stale is False
    assert accepted is True
    assert loaded is not None
    assert loaded.status is PaymentStatus.SUCCEEDED
    assert loaded.webhook_status is WebhookStatus.PENDING
    assert loaded.processing_token is None


@pytest.mark.asyncio
async def test_processing_retry_and_exhaustion_updates(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        assert await repo.insert_idempotent(payment) is not None
        lease = await repo.acquire_processing_lease(payment.id, lease_ttl_seconds=30)
        assert lease is not None
        scheduled = await repo.schedule_processing_retry(
            payment.id,
            token=lease.token,
            generation=lease.generation,
            delay_seconds=2,
            error_code="gateway_timeout",
        )
        blocked = await repo.acquire_processing_lease(
            payment.id,
            lease_ttl_seconds=30,
        )
        loaded = await repo.get_by_id(payment.id)

    assert scheduled is True
    assert blocked is None
    assert loaded is not None
    assert loaded.processing_next_attempt_at is not None
    assert loaded.processing_last_error_code == "gateway_timeout"
    assert loaded.processing_attempts == 1

    exhausted_payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        assert await repo.insert_idempotent(exhausted_payment) is not None
        lease = await repo.acquire_processing_lease(
            exhausted_payment.id,
            lease_ttl_seconds=30,
        )
        assert lease is not None
        exhausted = await repo.exhaust_processing(
            exhausted_payment.id,
            token=lease.token,
            generation=lease.generation,
            error_code="gateway_timeout",
        )
        denied = await repo.acquire_processing_lease(
            exhausted_payment.id,
            lease_ttl_seconds=30,
        )
        loaded = await repo.get_by_id(exhausted_payment.id)

    assert exhausted is True
    assert denied is None
    assert loaded is not None
    assert loaded.status is PaymentStatus.PENDING
    assert loaded.processing_exhausted_at is not None


@pytest.mark.asyncio
async def test_webhook_lease_finalization_and_retry(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    webhook_event_id = uuid4()
    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        assert await repo.insert_idempotent(payment) is not None
        processing = await repo.acquire_processing_lease(
            payment.id,
            lease_ttl_seconds=30,
        )
        assert processing is not None
        assert await repo.finalize_processing(
            payment.id,
            token=processing.token,
            generation=processing.generation,
            result=PaymentStatus.FAILED,
            webhook_event_id=webhook_event_id,
        )
        webhook_lease = await repo.acquire_webhook_lease(
            payment.id,
            lease_ttl_seconds=30,
        )
        competing = await repo.acquire_webhook_lease(
            payment.id,
            lease_ttl_seconds=30,
        )

    assert webhook_lease is not None
    assert competing is None

    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        stale = await repo.finalize_webhook_delivery(
            payment.id,
            token=uuid4(),
            generation=webhook_lease.generation,
        )
        retried = await repo.schedule_webhook_retry(
            payment.id,
            token=webhook_lease.token,
            generation=webhook_lease.generation,
            delay_seconds=2,
            error_code="webhook_timeout",
        )
        loaded = await repo.get_by_id(payment.id)

    assert stale is False
    assert retried is True
    assert loaded is not None
    assert loaded.status is PaymentStatus.FAILED
    assert loaded.webhook_status is WebhookStatus.PENDING
    assert loaded.webhook_last_error_code == "webhook_timeout"

    async with transaction_scope(session_factory) as session:
        repo = PaymentRepository(session)
        await session.execute(
            text(
                """
                UPDATE payments
                SET webhook_next_attempt_at = clock_timestamp()
                WHERE id = :payment_id
                """
            ),
            {"payment_id": payment.id},
        )
        lease = await repo.acquire_webhook_lease(payment.id, lease_ttl_seconds=30)
        assert lease is not None
        delivered = await repo.finalize_webhook_delivery(
            payment.id,
            token=lease.token,
            generation=lease.generation,
        )
        loaded = await repo.get_by_id(payment.id)

    assert delivered is True
    assert loaded is not None
    assert loaded.webhook_status is WebhookStatus.DELIVERED
    assert loaded.status is PaymentStatus.FAILED
