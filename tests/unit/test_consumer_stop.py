from unittest.mock import AsyncMock

import pytest

from payment_processor.infrastructure.messaging.consumer import PaymentConsumer

pytestmark = pytest.mark.unit


class _IdleHandler:
    async def execute(self, raw: bytes) -> object:
        raise AssertionError("handler must not run")


async def test_consumer_drain_returns_immediately_when_idle() -> None:
    consumer = PaymentConsumer(_IdleHandler(), prefetch=2, concurrency=1)
    consumer.request_stop()
    assert await consumer.drain(0.1) is True


async def test_consumer_stop_leaves_new_delivery_unsettled() -> None:
    consumer = PaymentConsumer(_IdleHandler(), prefetch=2, concurrency=1)
    message = AsyncMock()
    consumer.request_stop()

    await consumer._consume(message)

    message.ack.assert_not_awaited()
    message.nack.assert_not_awaited()
