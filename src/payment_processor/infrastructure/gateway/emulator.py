"""Детерминированный асинхронный эмулятор платежного шлюза"""

import asyncio
import hashlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal
from typing import Self
from uuid import UUID

from payment_processor.core.config import Settings
from payment_processor.domain.enums import PaymentStatus

_HASH_SPACE = 1 << 64
_OUTCOME_PURPOSE = "outcome"
_DELAY_PURPOSE = "delay"
_TERMINAL_OUTCOMES = frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED})

type SleepFn = Callable[[float], Awaitable[None]]


class GatewayConfigurationError(ValueError):
    """Конфигурация эмулятора нарушает ограничения режима или диапазонов"""


@dataclass(frozen=True, slots=True)
class GatewayResult:
    """Результат эмуляции: стабильный идентификатор операции и терминальный исход"""

    operation_id: UUID
    status: PaymentStatus


def resolve_gateway_outcome(
    payment_id: UUID,
    *,
    seed: str,
    success_rate: Decimal,
) -> PaymentStatus:
    """Возвращает стабильный исход по payment_id, seed и целевой доле успеха

    Args:
        payment_id: Идентификатор платежа и операции шлюза
        seed: Стабильный seed эмулятора
        success_rate: Целевая вероятность успеха в диапазоне (0, 1]

    Returns:
        succeeded или failed
    """
    _validate_seed(seed)
    _validate_success_rate(success_rate)
    if success_rate >= 1:
        return PaymentStatus.SUCCEEDED

    sample = _stable_u64(seed, payment_id, _OUTCOME_PURPOSE)
    threshold = int(
        (success_rate * Decimal(_HASH_SPACE)).to_integral_value(rounding=ROUND_DOWN)
    )
    if sample < threshold:
        return PaymentStatus.SUCCEEDED
    return PaymentStatus.FAILED


def resolve_gateway_delay(
    payment_id: UUID,
    *,
    seed: str,
    min_delay: float,
    max_delay: float,
) -> float:
    """Возвращает стабильную задержку эмуляции в заданном диапазоне

    Args:
        payment_id: Идентификатор платежа и операции шлюза
        seed: Стабильный seed эмулятора
        min_delay: Нижняя граница задержки в секундах
        max_delay: Верхняя граница задержки в секундах

    Returns:
        Задержка в секундах
    """
    _validate_seed(seed)
    _validate_delay_range(min_delay, max_delay)
    if min_delay == max_delay:
        return min_delay

    sample = _stable_u64(seed, payment_id, _DELAY_PURPOSE)
    unit = sample / (_HASH_SPACE - 1)
    return min_delay + (max_delay - min_delay) * unit


class GatewayEmulator:
    """Имитирует платежный шлюз без реальных финансовых побочных эффектов"""

    def __init__(
        self,
        *,
        seed: str,
        min_delay: float,
        max_delay: float,
        success_rate: Decimal,
        test_mode: bool,
        forced_outcome: PaymentStatus | None = None,
        forced_delay: float | None = None,
        sleep: SleepFn | None = None,
    ) -> None:
        _validate_seed(seed)
        _validate_delay_range(min_delay, max_delay)
        _validate_success_rate(success_rate)
        _validate_forced_controls(
            test_mode=test_mode,
            forced_outcome=forced_outcome,
            forced_delay=forced_delay,
        )
        self._seed = seed
        self._min_delay = min_delay
        self._max_delay = max_delay
        self._success_rate = success_rate
        self._test_mode = test_mode
        self._forced_outcome = forced_outcome
        self._forced_delay = forced_delay
        self._sleep = sleep if sleep is not None else asyncio.sleep

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        forced_outcome: PaymentStatus | None = None,
        forced_delay: float | None = None,
        sleep: SleepFn | None = None,
    ) -> Self:
        """Создает эмулятор из настроек процесса

        Args:
            settings: Загруженные настройки
            forced_outcome: Принудительный исход только для тестового профиля
            forced_delay: Принудительная задержка только для тестового профиля
            sleep: Подмена ожидания для тестов

        Returns:
            Настроенный эмулятор
        """
        return cls(
            seed=settings.gateway_seed,
            min_delay=settings.gateway_min_delay,
            max_delay=settings.gateway_max_delay,
            success_rate=settings.gateway_success_rate,
            test_mode=settings.is_test_profile,
            forced_outcome=forced_outcome,
            forced_delay=forced_delay,
            sleep=sleep,
        )

    async def process(
        self,
        payment_id: UUID,
        *,
        forced_outcome: PaymentStatus | None = None,
        forced_delay: float | None = None,
    ) -> GatewayResult:
        """Выполняет асинхронную эмуляцию и возвращает стабильный результат

        Args:
            payment_id: Идентификатор платежа; он же идентификатор операции
            forced_outcome: Принудительный исход текущего вызова в тестовом режиме
            forced_delay: Принудительная задержка текущего вызова в тестовом режиме

        Returns:
            Результат с operation_id равным payment_id

        Raises:
            GatewayConfigurationError: Если принудительные параметры недопустимы
        """
        outcome_override = (
            forced_outcome if forced_outcome is not None else self._forced_outcome
        )
        delay_override = (
            forced_delay if forced_delay is not None else self._forced_delay
        )
        _validate_forced_controls(
            test_mode=self._test_mode,
            forced_outcome=outcome_override,
            forced_delay=delay_override,
        )

        delay = (
            delay_override
            if delay_override is not None
            else resolve_gateway_delay(
                payment_id,
                seed=self._seed,
                min_delay=self._min_delay,
                max_delay=self._max_delay,
            )
        )
        status = (
            outcome_override
            if outcome_override is not None
            else resolve_gateway_outcome(
                payment_id,
                seed=self._seed,
                success_rate=self._success_rate,
            )
        )
        await self._sleep(delay)
        return GatewayResult(operation_id=payment_id, status=status)


def _stable_u64(seed: str, payment_id: UUID, purpose: str) -> int:
    """Строит стабильное 64-битное значение из seed, назначения и payment_id"""
    material = f"{seed}\n{purpose}\n{payment_id}".encode()
    digest = hashlib.sha256(material).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False)


def _validate_seed(seed: str) -> None:
    """Отклоняет пустой seed эмулятора"""
    if not seed.strip():
        raise GatewayConfigurationError("GATEWAY_SEED must not be empty")


def _validate_success_rate(success_rate: Decimal) -> None:
    """Проверяет целевую долю успешных исходов"""
    if success_rate <= 0 or success_rate > 1:
        raise GatewayConfigurationError("GATEWAY_SUCCESS_RATE must be in (0, 1]")


def _validate_delay_range(min_delay: float, max_delay: float) -> None:
    """Проверяет неотрицательный диапазон задержки"""
    if min_delay < 0 or max_delay < 0:
        raise GatewayConfigurationError("Gateway delay must not be negative")
    if min_delay > max_delay:
        raise GatewayConfigurationError(
            "GATEWAY_MIN_DELAY must be <= GATEWAY_MAX_DELAY"
        )


def _validate_forced_controls(
    *,
    test_mode: bool,
    forced_outcome: PaymentStatus | None,
    forced_delay: float | None,
) -> None:
    """Разрешает принудительные исход и задержку только в тестовом режиме"""
    if forced_outcome is None and forced_delay is None:
        return
    if not test_mode:
        raise GatewayConfigurationError(
            "Forced gateway outcomes and delays require test mode"
        )
    if forced_outcome is not None and forced_outcome not in _TERMINAL_OUTCOMES:
        raise GatewayConfigurationError(
            "Forced gateway outcome must be succeeded or failed"
        )
    if forced_delay is not None and forced_delay < 0:
        raise GatewayConfigurationError("Forced gateway delay must not be negative")
