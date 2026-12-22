"""Подтвержденная persistent-публикация с mandatory routing"""

import asyncio

from aiormq.exceptions import AMQPError, DeliveryError, PublishError
from faststream.rabbit import RabbitBroker, RabbitExchange
from pamqp.commands import Basic

from payment_processor.application.events import (
    DEAD_EVENT_TYPES,
    DEAD_ROUTING_KEY,
    MAIN_ROUTING_KEY,
    EventEnvelope,
    EventType,
    serialize_event,
)
from payment_processor.infrastructure.messaging.topology import (
    DEAD_EXCHANGE,
    MAIN_EXCHANGE,
)


class PublicationFailed(Exception):
    """Публикация не подтверждена или сообщение не маршрутизировано"""


class ConfirmedPublisher:
    """Публикует события и считает успехом только Ack при успешной маршрутизации"""

    def __init__(self, broker: RabbitBroker, *, timeout_seconds: float) -> None:
        self._broker = broker
        self._timeout_seconds = timeout_seconds

    async def publish(self, envelope: EventEnvelope) -> None:
        """Публикует envelope и ждет confirm в пределах timeout

        Args:
            envelope: Валидированное событие

        Raises:
            PublicationFailed: Если confirm отсутствует, истек timeout
                или маршрутизация не удалась
        """
        exchange, routing_key = destination_for(envelope.event_type)
        try:
            async with asyncio.timeout(self._timeout_seconds):
                confirmation = await self._broker.publish(
                    serialize_event(envelope),
                    exchange=exchange,
                    routing_key=routing_key,
                    mandatory=True,
                    persist=True,
                    timeout=self._timeout_seconds,
                    message_id=str(envelope.event_id),
                    correlation_id=str(envelope.correlation_id),
                    content_type="application/json",
                    message_type=envelope.event_type.value,
                )
        except TimeoutError as exc:
            raise PublicationFailed("Publication confirmation timed out") from exc
        except (PublishError, DeliveryError) as exc:
            raise PublicationFailed("Message was not routed or confirmed") from exc
        except (AMQPError, OSError, ConnectionError) as exc:
            raise PublicationFailed("Broker publication failed") from exc
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise PublicationFailed("Broker publication failed") from exc

        if not isinstance(confirmation, Basic.Ack):
            raise PublicationFailed("Publisher confirm was not acknowledged")


def destination_for(event_type: EventType) -> tuple[RabbitExchange, str]:
    """Возвращает exchange и routing key для типа события"""
    if event_type in DEAD_EVENT_TYPES:
        return DEAD_EXCHANGE, DEAD_ROUTING_KEY
    return MAIN_EXCHANGE, MAIN_ROUTING_KEY
