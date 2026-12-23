"""Топология RabbitMQ, публикация и потребление событий"""

from payment_processor.infrastructure.messaging.consumer import PaymentConsumer
from payment_processor.infrastructure.messaging.publisher import ConfirmedPublisher
from payment_processor.infrastructure.messaging.topology import (
    create_rabbit_broker,
    declare_topology,
)

__all__ = [
    "ConfirmedPublisher",
    "PaymentConsumer",
    "create_rabbit_broker",
    "declare_topology",
]
