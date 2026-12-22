import asyncio
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.payments import make_created_event, make_new_payment

from payment_processor.infrastructure.persistence.outbox import (
    NewOutboxEvent,
    OutboxRepository,
)
from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_insert_event_and_reject_duplicate_key(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    event = make_created_event(payment.id, payment.correlation_id)
    duplicate = NewOutboxEvent(
        id=uuid4(),
        aggregate_id=payment.id,
        event_type=event.event_type,
        event_version=1,
        payload=event.payload,
        routing_key=event.routing_key,
        correlation_id=payment.correlation_id,
        deduplication_key=event.deduplication_key,
    )

    async with transaction_scope(session_factory) as session:
        payments = PaymentRepository(session)
        outbox = OutboxRepository(session)
        assert await payments.insert_idempotent(payment) is not None
        inserted = await outbox.insert_event(event)
        conflict = await outbox.insert_event(duplicate)
        loaded = await outbox.get_by_deduplication_key(event.deduplication_key)

    assert inserted is not None
    assert conflict is None
    assert loaded is not None
    assert loaded.id == event.id


@pytest.mark.asyncio
async def test_claim_is_bounded_and_exclusive(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with transaction_scope(session_factory) as session:
        payments = PaymentRepository(session)
        outbox = OutboxRepository(session)
        for _ in range(3):
            payment = make_new_payment()
            assert await payments.insert_idempotent(payment) is not None
            event = make_created_event(payment.id, payment.correlation_id)
            assert await outbox.insert_event(event) is not None

    async def _claim() -> int:
        async with transaction_scope(session_factory) as session:
            claimed = await OutboxRepository(session).claim_batch(
                batch_size=2,
                claim_ttl_seconds=30,
            )
            return len(claimed)

    first, second = await asyncio.gather(_claim(), _claim())
    assert first + second == 3
    assert max(first, second) <= 2


@pytest.mark.asyncio
async def test_claim_token_is_required_for_finalization(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    event = make_created_event(payment.id, payment.correlation_id)
    async with transaction_scope(session_factory) as session:
        assert await PaymentRepository(session).insert_idempotent(payment) is not None
        assert await OutboxRepository(session).insert_event(event) is not None
        claimed = await OutboxRepository(session).claim_batch(
            batch_size=1,
            claim_ttl_seconds=30,
        )

    assert len(claimed) == 1
    token = claimed[0].claim_token
    assert token is not None

    async with transaction_scope(session_factory) as session:
        outbox = OutboxRepository(session)
        owned = await outbox.get_claimed_event(event.id, token)
        foreign = await outbox.get_claimed_event(event.id, uuid4())
        rejected = await outbox.finalize_publication(event.id, uuid4())
        accepted = await outbox.finalize_publication(event.id, token)
        loaded = await outbox.get_by_deduplication_key(event.deduplication_key)

    assert owned is not None
    assert foreign is None
    assert rejected is False
    assert accepted is True
    assert loaded is not None
    assert loaded.published_at is not None
    assert loaded.claim_token is None


@pytest.mark.asyncio
async def test_publication_failure_reschedules_event(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    event = make_created_event(payment.id, payment.correlation_id)
    async with transaction_scope(session_factory) as session:
        assert await PaymentRepository(session).insert_idempotent(payment) is not None
        assert await OutboxRepository(session).insert_event(event) is not None
        claimed = await OutboxRepository(session).claim_batch(
            batch_size=1,
            claim_ttl_seconds=30,
        )
        token = claimed[0].claim_token
        assert token is not None
        scheduled = await OutboxRepository(session).schedule_publication_failure(
            event.id,
            token,
            delay_seconds=30,
            last_error="broker_unavailable",
        )
        immediate = await OutboxRepository(session).claim_batch(
            batch_size=1,
            claim_ttl_seconds=30,
        )
        loaded = await OutboxRepository(session).get_by_deduplication_key(
            event.deduplication_key
        )

    assert scheduled is True
    assert immediate == []
    assert loaded is not None
    assert loaded.publish_attempts == 1
    assert loaded.last_error == "broker_unavailable"
    assert loaded.published_at is None
    assert loaded.claim_token is None
