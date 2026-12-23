"""Цикл публикации Outbox: claim, confirm и отложенный retry"""

import asyncio
import logging
import random
from collections.abc import Callable
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_processor.application.events import (
    DEAD_EVENT_TYPES,
    InvalidEvent,
    parse_event_envelope,
)
from payment_processor.core.config import Settings
from payment_processor.domain.policies import outbox_retry_delay_seconds
from payment_processor.infrastructure.messaging.publisher import (
    ConfirmedPublisher,
    PublicationFailed,
)
from payment_processor.infrastructure.persistence.outbox import (
    OutboxEvent,
    OutboxRepository,
)
from payment_processor.infrastructure.persistence.session import transaction_scope

logger = logging.getLogger(__name__)

OUTBOX_PUBLISH_WARN_ATTEMPTS = 10


def safe_claim_batch_size(
    *,
    batch_size: int,
    concurrency: int,
    claim_ttl_seconds: float,
    publish_timeout_seconds: float,
) -> int:
    """Ограничивает размер claim так, чтобы публикация укладывалась в TTL"""
    waves = max(1, int(claim_ttl_seconds // publish_timeout_seconds) - 1)
    return max(1, min(batch_size, waves * concurrency))


class OutboxPublisherLoop:
    """Публикует зафиксированные Outbox-события вне транзакции claim"""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        publisher: ConfirmedPublisher,
        jitter_unit_factory: Callable[[], float] | None = None,
    ) -> None:
        self._settings = settings
        self._session_factory = session_factory
        self._publisher = publisher
        self._jitter_unit_factory = jitter_unit_factory or random.random
        self._stopping = asyncio.Event()
        self._inflight: set[asyncio.Task[None]] = set()

    def request_stop(self) -> None:
        """Запрещает выборку новых событий"""
        self._stopping.set()

    async def run(self) -> None:
        """Крутит цикл до сигнала остановки и дожидается текущих публикаций"""
        try:
            while not self._stopping.is_set():
                claimed = await self.publish_available()
                if claimed == 0:
                    await self._wait_for_next_poll()
        except asyncio.CancelledError:
            self.request_stop()
            await self._wait_inflight()
            raise
        await self._wait_inflight()

    async def publish_available(self) -> int:
        """Захватывает доступные события и публикует их с ограниченной конкуренцией"""
        claimed = await self._claim_batch()
        if not claimed:
            return 0

        logger.info(
            "outbox.claimed",
            extra={"operation": "outbox_publish", "attempt": len(claimed)},
        )
        semaphore = asyncio.Semaphore(self._settings.outbox_publish_concurrency)

        async def _publish(event: OutboxEvent) -> None:
            async with semaphore:
                await self._publish_claimed(event)

        tasks = [asyncio.create_task(_publish(event)) for event in claimed]
        self._inflight.update(tasks)
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                self._inflight.discard(task)
        return len(claimed)

    async def _claim_batch(self) -> list[OutboxEvent]:
        """Фиксирует claim до сетевой публикации"""
        batch_size = safe_claim_batch_size(
            batch_size=self._settings.outbox_batch_size,
            concurrency=self._settings.outbox_publish_concurrency,
            claim_ttl_seconds=self._settings.outbox_claim_ttl,
            publish_timeout_seconds=self._settings.outbox_publish_timeout,
        )
        async with transaction_scope(self._session_factory) as session:
            return await OutboxRepository(session).claim_batch(
                batch_size=batch_size,
                claim_ttl_seconds=self._settings.outbox_claim_ttl,
            )

    async def _publish_claimed(self, event: OutboxEvent) -> None:
        """Публикует одно claimed-событие и финализирует либо планирует retry"""
        token = event.claim_token
        if token is None:
            return
        try:
            if event.event_type in {item.value for item in DEAD_EVENT_TYPES}:
                _validate_dead_letter_payload(event.payload, event.id)
                await self._publisher.publish_dead_letter(event.payload)
            else:
                envelope = parse_event_envelope(event.payload)
                if envelope.event_id != event.id:
                    raise InvalidEvent("Envelope event_id must match Outbox id")
                await self._publisher.publish(envelope)
        except (InvalidEvent, PublicationFailed) as exc:
            await self._schedule_failure(event.id, token, event.publish_attempts, exc)
            return

        async with transaction_scope(self._session_factory) as session:
            finalized = await OutboxRepository(session).finalize_publication(
                event.id,
                token,
            )
        if finalized:
            logger.info(
                "outbox.published",
                extra={
                    "event_id": str(event.id),
                    "payment_id": str(event.aggregate_id),
                    "operation": "outbox_publish",
                },
            )

    async def _schedule_failure(
        self,
        event_id: UUID,
        token: UUID,
        previous_attempts: int,
        error: Exception,
    ) -> None:
        """Освобождает claim и откладывает повторную публикацию"""
        failed_attempts = previous_attempts + 1
        delay = outbox_retry_delay_seconds(
            failed_attempts,
            base_delay=self._settings.outbox_retry_base_delay,
            max_delay=self._settings.outbox_max_retry_delay,
            jitter_unit=self._jitter_unit_factory(),
        )
        async with transaction_scope(self._session_factory) as session:
            await OutboxRepository(session).schedule_publication_failure(
                event_id,
                token,
                delay_seconds=delay,
                last_error=type(error).__name__,
            )
        log = (
            logger.warning
            if failed_attempts >= OUTBOX_PUBLISH_WARN_ATTEMPTS
            else logger.info
        )
        log(
            "outbox.publish_failed",
            extra={
                "event_id": str(event_id),
                "operation": "outbox_publish",
                "attempt": failed_attempts,
                "error_code": type(error).__name__,
            },
        )

    async def _wait_for_next_poll(self) -> None:
        """Ждет poll interval либо сигнал остановки"""
        try:
            await asyncio.wait_for(
                self._stopping.wait(),
                timeout=self._settings.outbox_poll_interval,
            )
        except TimeoutError:
            return

    async def _wait_inflight(self) -> None:
        """Дожидается активных публикаций в пределах shutdown deadline"""
        if not self._inflight:
            return
        _done, pending = await asyncio.wait(
            self._inflight,
            timeout=self._settings.shutdown_deadline,
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


def _validate_dead_letter_payload(payload: dict[str, object], event_id: UUID) -> None:
    """Проверяет минимальный контракт диагностического DLQ payload"""
    raw_event_id = payload.get("event_id")
    if raw_event_id != str(event_id):
        raise InvalidEvent("Dead letter event_id must match Outbox id")
    if not isinstance(payload.get("operation"), str):
        raise InvalidEvent("Dead letter operation must be a string")
    if not isinstance(payload.get("error_code"), str):
        raise InvalidEvent("Dead letter error_code must be a string")
    if not isinstance(payload.get("error_category"), str):
        raise InvalidEvent("Dead letter error_category is required")
