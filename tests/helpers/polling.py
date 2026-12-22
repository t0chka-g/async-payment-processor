"""Ограниченное ожидание асинхронных условий в тестах"""

import asyncio
import inspect
from collections.abc import Awaitable, Callable

type Predicate = Callable[[], bool | Awaitable[bool]]


async def wait_until(
    predicate: Predicate,
    *,
    timeout_seconds: float,
    interval: float = 0.05,
    message: str = "Condition was not met before timeout",
) -> None:
    """Ожидает истинности условия в пределах timeout_seconds

    Args:
        predicate: Синхронная или асинхронная проверка
        timeout_seconds: Максимальное время ожидания в секундах
        interval: Пауза между проверками
        message: Текст ошибки при истечении срока

    Raises:
        TimeoutError: Если условие не выполнилось за отведенное время
        ValueError: Если timeout_seconds или interval неположительны
    """
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    if interval <= 0:
        raise ValueError("interval must be positive")

    try:
        async with asyncio.timeout(timeout_seconds):
            while True:
                result = predicate()
                if inspect.isawaitable(result):
                    result = await result
                if result:
                    return
                await asyncio.sleep(interval)
    except TimeoutError as exc:
        raise TimeoutError(message) from exc
