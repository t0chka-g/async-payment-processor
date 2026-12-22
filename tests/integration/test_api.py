import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from uuid import uuid4

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from tests.helpers.api import (
    TEST_API_KEY,
    api_headers,
    build_api_settings,
    payment_payload,
)

from payment_processor.api.app import create_app
from payment_processor.application.contracts import CreatePaymentCommand, OutboxInsert
from payment_processor.application.create_payment import CreatePayment
from payment_processor.application.ports import UnitOfWork
from payment_processor.domain.enums import Currency
from payment_processor.infrastructure.persistence.uow import (
    SqlAlchemyUnitOfWorkFactory,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def api_client(
    migrated_postgres: str,
    db_engine: AsyncEngine,
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncClient:
    settings = build_api_settings(migrated_postgres)
    app = create_app(
        settings,
        engine=db_engine,
        session_factory=session_factory,
    )
    transport = ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=transport, base_url="http://test") as client,
    ):
        yield client


async def test_create_and_get_payment(
    api_client: AsyncClient,
    postgres_connection: asyncpg.Connection,
) -> None:
    created = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(),
        json=payment_payload(),
    )
    assert created.status_code == 202
    body = created.json()
    assert body["status"] == "pending"
    payment_id = body["payment_id"]

    fetched = await api_client.get(
        f"/api/v1/payments/{payment_id}",
        headers={"X-API-Key": TEST_API_KEY},
    )
    assert fetched.status_code == 200
    payload = fetched.json()
    assert payload["amount"] == "1500.00"
    assert payload["currency"] == "RUB"
    assert payload["webhook_status"] == "not_ready"
    assert "request_fingerprint" not in payload
    assert "processing_token" not in payload
    assert "idempotency_key" not in payload

    payments = await postgres_connection.fetchval("SELECT COUNT(*) FROM payments")
    events = await postgres_connection.fetchval("SELECT COUNT(*) FROM outbox")
    assert payments == 1
    assert events == 1


async def test_invalid_decimal_is_rejected(
    api_client: AsyncClient,
    postgres_connection: asyncpg.Connection,
) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(),
        content=b'{"amount":1500.000,"currency":"RUB","description":"Order payment",'
        b'"webhook_url":"https://merchant.example/hooks"}',
    )
    assert response.status_code == 422
    assert response.headers["content-type"].startswith("application/problem+json")
    count = await postgres_connection.fetchval("SELECT COUNT(*) FROM payments")
    assert count == 0


async def test_authentication_and_health_policy(api_client: AsyncClient) -> None:
    missing = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(api_key=None),
        json=payment_payload(),
    )
    invalid = await api_client.get(
        f"/api/v1/payments/{uuid4()}",
        headers={"X-API-Key": "wrong-api-key-value"},
    )
    live = await api_client.get("/health/live")
    ready = await api_client.get("/health/ready")

    assert missing.status_code == 401
    assert invalid.status_code == 401
    assert missing.json()["status"] == 401
    assert live.status_code == 200
    assert live.json() == {"status": "live"}
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready"}
    assert "api_key" not in live.text
    assert TEST_API_KEY not in ready.text


async def test_missing_idempotency_key_returns_400(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(idempotency_key=None),
        json=payment_payload(),
    )
    assert response.status_code == 400
    assert response.headers["content-type"].startswith("application/problem+json")


async def test_sequential_idempotency_and_conflict(api_client: AsyncClient) -> None:
    first = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(idempotency_key="same-key"),
        json=payment_payload(amount="1500"),
    )
    replay = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(idempotency_key="same-key"),
        json=payment_payload(amount="1500.00"),
    )
    conflict = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(idempotency_key="same-key"),
        json=payment_payload(amount="1500.01"),
    )

    assert first.status_code == 202
    assert replay.status_code == 202
    assert replay.json()["payment_id"] == first.json()["payment_id"]
    assert conflict.status_code == 409
    assert conflict.json()["type"] == "urn:problem:idempotency-conflict"


async def test_get_missing_and_invalid_payment_id(api_client: AsyncClient) -> None:
    missing = await api_client.get(
        f"/api/v1/payments/{uuid4()}",
        headers={"X-API-Key": TEST_API_KEY},
    )
    invalid = await api_client.get(
        "/api/v1/payments/not-a-uuid",
        headers={"X-API-Key": TEST_API_KEY},
    )
    assert missing.status_code == 404
    assert invalid.status_code == 422


async def test_outbox_failure_rolls_back_payment(
    session_factory: async_sessionmaker[AsyncSession],
    postgres_connection: asyncpg.Connection,
) -> None:
    class FailingOutbox:
        async def insert_event(self, event: OutboxInsert) -> None:
            del event
            raise RuntimeError("outbox unavailable")

    factory = SqlAlchemyUnitOfWorkFactory(session_factory)

    @asynccontextmanager
    async def failing_uow() -> AsyncIterator[UnitOfWork]:
        async with factory() as uow:
            uow.outbox = FailingOutbox()
            yield uow

    use_case = CreatePayment(failing_uow)
    with pytest.raises(RuntimeError, match="outbox unavailable"):
        await use_case.execute(
            CreatePaymentCommand(
                amount=Decimal("1500.00"),
                currency=Currency.RUB,
                description="Order payment",
                metadata={},
                webhook_url="https://merchant.example/hooks",
                idempotency_key="rollback-key",
                correlation_id=uuid4(),
            )
        )

    payments = await postgres_connection.fetchval("SELECT COUNT(*) FROM payments")
    events = await postgres_connection.fetchval("SELECT COUNT(*) FROM outbox")
    assert payments == 0
    assert events == 0


async def test_concurrent_identical_requests_create_one_payment(
    api_client: AsyncClient,
    postgres_connection: asyncpg.Connection,
) -> None:
    async def send() -> int:
        response = await api_client.post(
            "/api/v1/payments",
            headers=api_headers(idempotency_key="concurrent-key"),
            json=payment_payload(),
        )
        return response.status_code

    statuses = await asyncio.gather(*[send() for _ in range(100)])
    assert statuses == [202] * 100

    payments = await postgres_connection.fetch("SELECT id FROM payments")
    events = await postgres_connection.fetchval("SELECT COUNT(*) FROM outbox")
    assert len(payments) == 1
    assert events == 1


async def test_concurrent_conflicting_payloads(
    api_client: AsyncClient,
    postgres_connection: asyncpg.Connection,
) -> None:
    async def send(amount: str) -> int:
        response = await api_client.post(
            "/api/v1/payments",
            headers=api_headers(idempotency_key="conflict-key"),
            json=payment_payload(amount=amount),
        )
        return response.status_code

    statuses = await asyncio.gather(
        *[send("10.00") for _ in range(20)],
        *[send("11.00") for _ in range(20)],
    )
    assert set(statuses) <= {202, 409}
    assert 202 in statuses
    assert 409 in statuses
    payments = await postgres_connection.fetchval("SELECT COUNT(*) FROM payments")
    events = await postgres_connection.fetchval("SELECT COUNT(*) FROM outbox")
    assert payments == 1
    assert events == 1


async def test_create_payment_succeeds_without_rabbitmq(
    api_client: AsyncClient,
    postgres_connection: asyncpg.Connection,
) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(idempotency_key="broker-down"),
        json=payment_payload(),
    )
    ready = await api_client.get("/health/ready")
    unpublished = await postgres_connection.fetchval(
        "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"
    )
    assert response.status_code == 202
    assert ready.status_code == 200
    assert unpublished == 1


async def test_request_body_limit(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers=api_headers(),
        content=b"{" + b"a" * (64 * 1024) + b"}",
    )
    assert response.status_code == 413


async def test_unsupported_media_type(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers={
            "X-API-Key": TEST_API_KEY,
            "Idempotency-Key": "media-key",
            "Content-Type": "text/plain",
        },
        content=b"{}",
    )
    assert response.status_code == 415
