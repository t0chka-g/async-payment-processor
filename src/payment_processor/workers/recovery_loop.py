"""Цикл Recovery Loop: bounded polling и graceful shutdown"""

import asyncio
import logging

from payment_processor.application.recover_operations import RecoverOperations
from payment_processor.core.config import Settings

logger = logging.getLogger(__name__)


class RecoveryLoop:
    """Периодически восстанавливает незавершенные операции ограниченными пачками"""

    def __init__(
        self,
        *,
        settings: Settings,
        recover: RecoverOperations,
    ) -> None:
        self._settings = settings
        self._recover = recover
        self._stopping = asyncio.Event()

    def request_stop(self) -> None:
        """Запрещает выборку новых кандидатов recovery"""
        self._stopping.set()

    async def run(self) -> None:
        """Крутит цикл до сигнала остановки"""
        try:
            while not self._stopping.is_set():
                recovered = await self._recover.execute()
                if recovered:
                    logger.info(
                        "recovery.batch_completed",
                        extra={
                            "operation": "recovery_loop",
                            "attempt": recovered,
                        },
                    )
                await self._wait_for_next_poll()
        except asyncio.CancelledError:
            self.request_stop()
            raise

    async def recover_available(self) -> int:
        """Выполняет один проход recovery без ожидания poll interval"""
        return await self._recover.execute()

    async def _wait_for_next_poll(self) -> None:
        """Ждет poll interval либо сигнал остановки"""
        try:
            await asyncio.wait_for(
                self._stopping.wait(),
                timeout=self._settings.recovery_poll_interval,
            )
        except TimeoutError:
            return
