import asyncio

import pytest
from tests.helpers.polling import wait_until

pytestmark = pytest.mark.unit


@pytest.mark.asyncio
async def test_wait_until_returns_when_condition_becomes_true() -> None:
    state = {"ready": False}

    async def mark_ready() -> None:
        await asyncio.sleep(0.05)
        state["ready"] = True

    marker = asyncio.create_task(mark_ready())
    await wait_until(lambda: state["ready"], timeout_seconds=1.0, interval=0.01)
    await marker


@pytest.mark.asyncio
async def test_wait_until_raises_timeout() -> None:
    with pytest.raises(TimeoutError, match="still waiting"):
        await wait_until(
            lambda: False,
            timeout_seconds=0.1,
            interval=0.02,
            message="still waiting",
        )


@pytest.mark.asyncio
async def test_wait_until_rejects_non_positive_timeout() -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        await wait_until(lambda: True, timeout_seconds=0)
