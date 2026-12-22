import uuid

import aio_pika
import asyncpg
import pytest
from tests.helpers.cleanup import cleanup_database
from tests.helpers.polling import wait_until

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_postgres_accepts_queries(
    postgres_connection: asyncpg.Connection,
) -> None:
    value = await postgres_connection.fetchval("SELECT 1")

    assert value == 1


@pytest.mark.asyncio
async def test_postgres_cleanup_is_deterministic(
    postgres_connection: asyncpg.Connection,
) -> None:
    await postgres_connection.execute(
        """
        CREATE TABLE IF NOT EXISTS integration_cleanup_probe (
            id integer PRIMARY KEY
        )
        """
    )
    await postgres_connection.execute(
        "INSERT INTO integration_cleanup_probe (id) VALUES (1)"
    )
    await cleanup_database(postgres_connection)
    count = await postgres_connection.fetchval(
        "SELECT COUNT(*) FROM integration_cleanup_probe"
    )

    assert count == 0
    await postgres_connection.execute("DROP TABLE integration_cleanup_probe")


@pytest.mark.asyncio
async def test_rabbitmq_accepts_publish_and_consume(rabbitmq_url: str) -> None:
    queue_name = f"smoke.{uuid.uuid4()}"
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(queue_name, durable=False, auto_delete=True)
        await channel.default_exchange.publish(
            aio_pika.Message(body=b"ping"),
            routing_key=queue_name,
        )

        received: list[bytes] = []

        async def _consumed() -> bool:
            message = await queue.get(fail=False, timeout=1)
            if message is None:
                return False
            async with message.process():
                received.append(message.body)
            return True

        await wait_until(_consumed, timeout_seconds=10, interval=0.1)
        assert received == [b"ping"]
        await queue.delete(if_unused=False, if_empty=False)
    finally:
        await connection.close()
