import asyncio

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.helpers.payments import make_new_payment

from payment_processor.infrastructure.persistence.payments import PaymentRepository
from payment_processor.infrastructure.persistence.session import transaction_scope

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_rollback_on_failure(
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    payment = make_new_payment()

    with pytest.raises(RuntimeError, match="boom"):
        async with transaction_scope(session_factory) as session:
            created = await PaymentRepository(session).insert_idempotent(payment)
            assert created is not None
            raise RuntimeError("boom")

    count = await postgres_connection.fetchval("SELECT COUNT(*) FROM payments")
    assert count == 0


@pytest.mark.asyncio
async def test_uncommitted_insert_is_invisible_to_other_session(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    writer = session_factory()
    reader = session_factory()
    try:
        await writer.begin()
        created = await PaymentRepository(writer).insert_idempotent(payment)
        assert created is not None

        visible = await PaymentRepository(reader).get_by_id(payment.id)
        assert visible is None

        await writer.rollback()
        still_missing = await PaymentRepository(reader).get_by_id(payment.id)
        assert still_missing is None
    finally:
        await writer.close()
        await reader.close()


@pytest.mark.asyncio
async def test_committed_insert_is_visible_and_session_is_reusable(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment = make_new_payment()
    async with transaction_scope(session_factory) as session:
        created = await PaymentRepository(session).insert_idempotent(payment)
        assert created is not None

    async with transaction_scope(session_factory) as session:
        loaded = await PaymentRepository(session).get_by_id(payment.id)
        assert loaded is not None
        assert loaded.amount == payment.amount


@pytest.mark.asyncio
async def test_concurrent_sessions_commit_independently(
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    async def _insert() -> None:
        async with transaction_scope(session_factory) as session:
            created = await PaymentRepository(session).insert_idempotent(
                make_new_payment()
            )
            assert created is not None

    await asyncio.gather(_insert(), _insert())
    count = await postgres_connection.fetchval("SELECT COUNT(*) FROM payments")
    assert count == 2
