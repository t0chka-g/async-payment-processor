"""FastStream subscriber очереди payments.new с ручным ACK"""

import asyncio
import logging

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitMessage

from payment_processor.application.handle_event import HandlePaymentEvent
from payment_processor.infrastructure.messaging.topology import (
    MAIN_EXCHANGE,
    MAIN_QUEUE,
    consumer_channel,
)

logger = logging.getLogger(__name__)


class PaymentConsumer:
    """Один логический subscriber с ограниченной конкуренцией обработчиков"""

    def __init__(
        self,
        handler: HandlePaymentEvent,
        *,
        prefetch: int,
        concurrency: int,
        requeue_backoff_seconds: float = 1.0,
    ) -> None:
        if prefetch < 1:
            raise ValueError("prefetch must be >= 1")
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if prefetch < concurrency:
            raise ValueError("prefetch must be >= concurrency")
        if requeue_backoff_seconds < 0:
            raise ValueError("requeue_backoff_seconds must be >= 0")
        self._handler = handler
        self._prefetch = prefetch
        self._limit = asyncio.Semaphore(concurrency)
        self._requeue_backoff_seconds = requeue_backoff_seconds
        self._registered = False
        self._accepting = True
        self._inflight = 0
        self._idle = asyncio.Event()
        self._idle.set()

    def register(self, broker: RabbitBroker) -> None:
        """Регистрирует единственный subscriber до запуска broker

        Args:
            broker: FastStream broker с уже созданным подключением или без него

        Raises:
            RuntimeError: Если subscriber уже зарегистрирован
        """
        if self._registered:
            raise RuntimeError("Payment consumer is already registered")

        subscriber = broker.subscriber(
            MAIN_QUEUE,
            MAIN_EXCHANGE,
            channel=consumer_channel(self._prefetch),
            ack_policy=AckPolicy.MANUAL,
        )
        subscriber(self._consume)
        self._registered = True

    def request_stop(self) -> None:
        """Запрещает обработку новых сообщений"""
        self._accepting = False

    async def drain(self, timeout_seconds: float) -> bool:
        """Ждет завершения активных обработчиков в пределах timeout

        Args:
            timeout_seconds: Максимальное время ожидания

        Returns:
            True, если активных обработчиков не осталось
        """
        if timeout_seconds < 0:
            raise ValueError("timeout_seconds must be >= 0")
        if self._inflight == 0:
            return True
        try:
            await asyncio.wait_for(self._idle.wait(), timeout=timeout_seconds)
        except TimeoutError:
            return False
        return True

    async def _consume(self, message: RabbitMessage) -> None:
        """Обрабатывает сообщение и подтверждает его только после durable решения"""
        if not self._accepting:
            return

        self._inflight += 1
        self._idle.clear()
        try:
            async with self._limit:
                if not self._accepting:
                    return
                try:
                    raw = _message_body(message)
                    result = await self._handler.execute(raw)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "payment.event.handler_failed",
                        extra={"operation": "consume_event"},
                    )
                    await self._requeue_with_backoff(message)
                    return

                if result.acknowledge:
                    await message.ack()
                    return
                await self._requeue_with_backoff(message)
        finally:
            self._inflight -= 1
            if self._inflight == 0:
                self._idle.set()

    async def _requeue_with_backoff(self, message: RabbitMessage) -> None:
        """Возвращает сообщение в очередь после паузы"""
        try:
            if self._requeue_backoff_seconds > 0:
                await asyncio.sleep(self._requeue_backoff_seconds)
            await message.nack(requeue=True)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "payment.event.requeue_failed",
                extra={"operation": "consume_event"},
            )


def _message_body(message: RabbitMessage) -> bytes:
    """Возвращает сырое тело сообщения без доверия к decoder"""
    body = message.body
    if isinstance(body, bytes):
        return body
    if isinstance(body, bytearray):
        return bytes(body)
    if isinstance(body, memoryview):
        return body.tobytes()
    if isinstance(body, str):
        return body.encode("utf-8")
    raise TypeError("Event body must be bytes")
