import asyncio
from decimal import Decimal
from uuid import UUID

import pytest
from pydantic import SecretStr

from payment_processor.core.config import Settings
from payment_processor.domain.enums import PaymentStatus
from payment_processor.infrastructure.gateway.emulator import (
    GatewayConfigurationError,
    GatewayEmulator,
    SleepFn,
    resolve_gateway_delay,
    resolve_gateway_outcome,
)

pytestmark = pytest.mark.unit

_SEED = "gateway-test-seed"
_SUCCESS_RATE = Decimal("0.9")
_PAYMENT_ID = UUID("11111111-1111-4111-8111-111111111111")


def _emulator(
    *,
    seed: str = _SEED,
    min_delay: float = 0.0,
    max_delay: float = 0.0,
    success_rate: Decimal = _SUCCESS_RATE,
    test_mode: bool = False,
    forced_outcome: PaymentStatus | None = None,
    forced_delay: float | None = None,
    sleep: SleepFn | None = None,
) -> GatewayEmulator:
    return GatewayEmulator(
        seed=seed,
        min_delay=min_delay,
        max_delay=max_delay,
        success_rate=success_rate,
        test_mode=test_mode,
        forced_outcome=forced_outcome,
        forced_delay=forced_delay,
        sleep=sleep,
    )


def _find_payment(status: PaymentStatus, *, seed: str = _SEED) -> UUID:
    for index in range(10_000):
        payment_id = UUID(int=index)
        outcome = resolve_gateway_outcome(
            payment_id,
            seed=seed,
            success_rate=_SUCCESS_RATE,
        )
        if outcome is status:
            return payment_id
    raise AssertionError(f"no payment_id produced {status}")


async def test_same_payment_and_seed_keep_outcome_after_new_instance() -> None:
    first = _emulator()
    second = _emulator()

    first_result = await first.process(_PAYMENT_ID)
    second_result = await second.process(_PAYMENT_ID)

    expected = resolve_gateway_outcome(
        _PAYMENT_ID,
        seed=_SEED,
        success_rate=_SUCCESS_RATE,
    )
    assert first_result.operation_id == _PAYMENT_ID
    assert second_result.operation_id == _PAYMENT_ID
    assert first_result.status is expected
    assert second_result.status is expected


async def test_precomputed_success_and_decline_match_emulator() -> None:
    succeeded_id = _find_payment(PaymentStatus.SUCCEEDED)
    failed_id = _find_payment(PaymentStatus.FAILED)
    emulator = _emulator()

    succeeded = await emulator.process(succeeded_id)
    failed = await emulator.process(failed_id)

    assert succeeded.status is PaymentStatus.SUCCEEDED
    assert failed.status is PaymentStatus.FAILED
    assert succeeded.operation_id == succeeded_id
    assert failed.operation_id == failed_id


async def test_success_rate_one_always_succeeds() -> None:
    emulator = _emulator(success_rate=Decimal("1"))

    for index in range(20):
        result = await emulator.process(UUID(int=index))
        assert result.status is PaymentStatus.SUCCEEDED


async def test_different_seed_can_change_outcome() -> None:
    payment_id = _find_payment(PaymentStatus.SUCCEEDED, seed=_SEED)
    other_seed = "another-gateway-seed"
    original = resolve_gateway_outcome(
        payment_id,
        seed=_SEED,
        success_rate=_SUCCESS_RATE,
    )
    changed = resolve_gateway_outcome(
        payment_id,
        seed=other_seed,
        success_rate=_SUCCESS_RATE,
    )
    if original is changed:
        for index in range(10_000):
            candidate = UUID(int=index)
            left = resolve_gateway_outcome(
                candidate,
                seed=_SEED,
                success_rate=_SUCCESS_RATE,
            )
            right = resolve_gateway_outcome(
                candidate,
                seed=other_seed,
                success_rate=_SUCCESS_RATE,
            )
            if left is not right:
                payment_id = candidate
                original = left
                changed = right
                break
        else:
            raise AssertionError("seed did not affect any sampled outcome")

    first = await _emulator(seed=_SEED).process(payment_id)
    second = await _emulator(seed=other_seed).process(payment_id)

    assert first.status is original
    assert second.status is changed
    assert first.status is not second.status


async def test_default_delay_is_within_two_to_five_seconds() -> None:
    recorded: list[float] = []

    async def capture_sleep(seconds: float) -> None:
        recorded.append(seconds)

    emulator = _emulator(min_delay=2.0, max_delay=5.0, sleep=capture_sleep)
    await emulator.process(_PAYMENT_ID)

    expected = resolve_gateway_delay(
        _PAYMENT_ID,
        seed=_SEED,
        min_delay=2.0,
        max_delay=5.0,
    )
    assert recorded == [expected]
    assert 2.0 <= recorded[0] <= 5.0


async def test_equal_delay_bounds_use_exact_value() -> None:
    recorded: list[float] = []

    async def capture_sleep(seconds: float) -> None:
        recorded.append(seconds)

    emulator = _emulator(min_delay=3.5, max_delay=3.5, sleep=capture_sleep)
    await emulator.process(_PAYMENT_ID)

    assert recorded == [3.5]


async def test_forced_outcome_and_delay_in_test_mode() -> None:
    recorded: list[float] = []

    async def capture_sleep(seconds: float) -> None:
        recorded.append(seconds)

    emulator = _emulator(
        min_delay=2.0,
        max_delay=5.0,
        test_mode=True,
        forced_outcome=PaymentStatus.FAILED,
        forced_delay=0.0,
        sleep=capture_sleep,
    )
    succeeded_id = _find_payment(PaymentStatus.SUCCEEDED)

    result = await emulator.process(succeeded_id)

    assert result.status is PaymentStatus.FAILED
    assert recorded == [0.0]


async def test_per_call_forced_controls_override_constructor() -> None:
    recorded: list[float] = []

    async def capture_sleep(seconds: float) -> None:
        recorded.append(seconds)

    emulator = _emulator(
        test_mode=True,
        forced_outcome=PaymentStatus.FAILED,
        forced_delay=1.0,
        sleep=capture_sleep,
    )

    result = await emulator.process(
        _PAYMENT_ID,
        forced_outcome=PaymentStatus.SUCCEEDED,
        forced_delay=0.0,
    )

    assert result.status is PaymentStatus.SUCCEEDED
    assert recorded == [0.0]


def test_forced_controls_are_rejected_outside_test_mode() -> None:
    with pytest.raises(GatewayConfigurationError):
        _emulator(test_mode=False, forced_outcome=PaymentStatus.SUCCEEDED)
    with pytest.raises(GatewayConfigurationError):
        _emulator(test_mode=False, forced_delay=0.0)


async def test_process_rejects_forced_controls_outside_test_mode() -> None:
    emulator = _emulator(test_mode=False)

    with pytest.raises(GatewayConfigurationError):
        await emulator.process(
            _PAYMENT_ID,
            forced_outcome=PaymentStatus.FAILED,
        )
    with pytest.raises(GatewayConfigurationError):
        await emulator.process(_PAYMENT_ID, forced_delay=0.0)


def test_forced_pending_outcome_is_rejected() -> None:
    with pytest.raises(GatewayConfigurationError):
        _emulator(test_mode=True, forced_outcome=PaymentStatus.PENDING)


def test_invalid_delay_range_is_rejected() -> None:
    with pytest.raises(GatewayConfigurationError):
        _emulator(min_delay=5.0, max_delay=2.0)
    with pytest.raises(GatewayConfigurationError):
        _emulator(min_delay=-0.1, max_delay=1.0)


def test_from_settings_enables_forced_controls_only_in_test_profile() -> None:
    test_settings = Settings(
        _env_file=None,
        app_env="test",
        api_key=SecretStr("test-only-api-key"),
        database_url=SecretStr(
            "postgresql+asyncpg://payments:payments@localhost:5432/payments"
        ),
        rabbitmq_url=SecretStr("amqp://payments:payments@localhost:5672/"),
        gateway_seed=_SEED,
        gateway_min_delay=0,
        gateway_max_delay=0,
    )
    local_settings = Settings(
        _env_file=None,
        app_env="local",
        api_key=SecretStr("local-dev-only-api-key"),
        database_url=SecretStr(
            "postgresql+asyncpg://payments:payments@localhost:5432/payments"
        ),
        rabbitmq_url=SecretStr("amqp://payments:payments@localhost:5672/"),
        gateway_seed=_SEED,
    )

    GatewayEmulator.from_settings(
        test_settings,
        forced_outcome=PaymentStatus.SUCCEEDED,
        forced_delay=0.0,
    )
    with pytest.raises(GatewayConfigurationError):
        GatewayEmulator.from_settings(
            local_settings,
            forced_outcome=PaymentStatus.FAILED,
        )


async def test_cancellation_during_delay_is_preserved() -> None:
    emulator = _emulator(min_delay=1.0, max_delay=1.0)
    task = asyncio.create_task(emulator.process(_PAYMENT_ID))
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
