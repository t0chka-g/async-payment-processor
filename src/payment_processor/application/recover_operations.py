"""Сценарий ограниченного восстановления незавершенных операций"""

import logging

from payment_processor.application.ports import RecoveryStore
from payment_processor.domain.policies import MAX_ATTEMPTS

logger = logging.getLogger(__name__)


class RecoverOperations:
    """Планирует durable continuation или окончательный отказ пачкой"""

    def __init__(
        self,
        store: RecoveryStore,
        *,
        batch_size: int,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self._store = store
        self._batch_size = batch_size
        self._max_attempts = max_attempts

    async def execute(self) -> int:
        """Восстанавливает ограниченную пачку кандидатов

        Returns:
            Число платежей, для которых recovery изменил durable состояние
        """
        candidate_ids = await self._store.list_recovery_candidate_ids(
            batch_size=self._batch_size,
        )
        recovered = 0
        for payment_id in candidate_ids:
            changed = await self._store.recover_payment(
                payment_id,
                max_attempts=self._max_attempts,
            )
            if changed:
                recovered += 1
                logger.info(
                    "payment.recovery.scheduled",
                    extra={
                        "payment_id": str(payment_id),
                        "operation": "recover_operations",
                    },
                )
        return recovered
