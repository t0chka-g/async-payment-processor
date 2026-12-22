from uuid import uuid4

import asyncpg
import pytest

pytestmark = pytest.mark.integration

_INSERT_PAYMENT = """
INSERT INTO payments (
    id, amount, currency, description, metadata, status, idempotency_key,
    request_fingerprint, webhook_url, correlation_id
) VALUES (
    $1, $2, $3, $4, '{}'::jsonb, $5, $6, $7, $8, $9
)
"""


async def _insert_payment(
    connection: asyncpg.Connection,
    **overrides: object,
) -> None:
    payment_id = uuid4()
    values = {
        "id": payment_id,
        "amount": "10.50",
        "currency": "RUB",
        "description": "order",
        "status": "pending",
        "idempotency_key": f"key-{payment_id}",
        "fingerprint": "a" * 64,
        "webhook_url": "https://merchant.example/hooks",
        "correlation_id": uuid4(),
    }
    values.update(overrides)
    await connection.execute(
        _INSERT_PAYMENT,
        values["id"],
        values["amount"],
        values["currency"],
        values["description"],
        values["status"],
        values["idempotency_key"],
        values["fingerprint"],
        values["webhook_url"],
        values["correlation_id"],
    )


@pytest.mark.asyncio
async def test_amount_must_be_positive(postgres_connection: asyncpg.Connection) -> None:
    with pytest.raises(asyncpg.CheckViolationError):
        await _insert_payment(postgres_connection, amount="0")


@pytest.mark.asyncio
async def test_currency_must_be_supported(
    postgres_connection: asyncpg.Connection,
) -> None:
    with pytest.raises(asyncpg.CheckViolationError):
        await _insert_payment(postgres_connection, currency="GBP")


@pytest.mark.asyncio
async def test_pending_payment_cannot_have_processed_at(
    postgres_connection: asyncpg.Connection,
) -> None:
    payment_id = uuid4()
    await _insert_payment(postgres_connection, id=payment_id)
    with pytest.raises(asyncpg.CheckViolationError):
        await postgres_connection.execute(
            "UPDATE payments SET processed_at = clock_timestamp() WHERE id = $1",
            payment_id,
        )


@pytest.mark.asyncio
async def test_processing_lease_token_and_expiration_are_paired(
    postgres_connection: asyncpg.Connection,
) -> None:
    payment_id = uuid4()
    await _insert_payment(postgres_connection, id=payment_id)
    with pytest.raises(asyncpg.CheckViolationError):
        await postgres_connection.execute(
            """
            UPDATE payments
            SET processing_token = $2
            WHERE id = $1
            """,
            payment_id,
            uuid4(),
        )


@pytest.mark.asyncio
async def test_webhook_cannot_leave_not_ready_while_pending(
    postgres_connection: asyncpg.Connection,
) -> None:
    payment_id = uuid4()
    await _insert_payment(postgres_connection, id=payment_id)
    with pytest.raises(asyncpg.CheckViolationError):
        await postgres_connection.execute(
            "UPDATE payments SET webhook_status = 'pending' WHERE id = $1",
            payment_id,
        )


@pytest.mark.asyncio
async def test_attempt_counter_cannot_exceed_budget(
    postgres_connection: asyncpg.Connection,
) -> None:
    payment_id = uuid4()
    await _insert_payment(postgres_connection, id=payment_id)
    with pytest.raises(asyncpg.CheckViolationError):
        await postgres_connection.execute(
            "UPDATE payments SET processing_attempts = 4 WHERE id = $1",
            payment_id,
        )


@pytest.mark.asyncio
async def test_outbox_deduplication_key_is_unique(
    postgres_connection: asyncpg.Connection,
) -> None:
    payment_id = uuid4()
    event_sql = """
    INSERT INTO outbox (
        id, aggregate_id, event_type, event_version, payload, routing_key,
        correlation_id, deduplication_key
    ) VALUES (
        $1, $2, 'payment.created', 1, '{}'::jsonb, 'payments.new', $3, $4
    )
    """
    dedup = f"payment:{payment_id}:created"
    await postgres_connection.execute(event_sql, uuid4(), payment_id, uuid4(), dedup)
    with pytest.raises(asyncpg.UniqueViolationError):
        await postgres_connection.execute(
            event_sql, uuid4(), payment_id, uuid4(), dedup
        )


@pytest.mark.asyncio
async def test_required_indexes_exist(postgres_connection: asyncpg.Connection) -> None:
    rows = await postgres_connection.fetch(
        """
        SELECT indexname
        FROM pg_indexes
        WHERE schemaname = 'public'
        """
    )
    indexes = {row["indexname"] for row in rows}
    assert "uq_payments_idempotency_key" in indexes
    assert "ix_outbox_unpublished_available" in indexes
    assert "ix_outbox_aggregate_id" in indexes
    assert "ix_payments_expired_processing_lease" in indexes
    assert "ix_payments_expired_webhook_lease" in indexes
    assert "ix_payments_processing_recovery" in indexes
    assert "ix_payments_webhook_recovery" in indexes
