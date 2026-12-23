"""Декларация durable topology платежей и DLQ"""

from faststream.rabbit import (
    Channel,
    ExchangeType,
    QueueType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)

from payment_processor.application.events import DEAD_ROUTING_KEY, MAIN_ROUTING_KEY

MAIN_EXCHANGE_NAME = "payments.events"
MAIN_QUEUE_NAME = "payments.new"
DEAD_EXCHANGE_NAME = "payments.dead"
DEAD_QUEUE_NAME = "payments.dlq"
QUORUM_DELIVERY_LIMIT = 20

MAIN_EXCHANGE = RabbitExchange(
    MAIN_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)
DEAD_EXCHANGE = RabbitExchange(
    DEAD_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)
MAIN_QUEUE = RabbitQueue(
    MAIN_QUEUE_NAME,
    queue_type=QueueType.QUORUM,
    durable=True,
    routing_key=MAIN_ROUTING_KEY,
    arguments={
        "x-delivery-limit": QUORUM_DELIVERY_LIMIT,
        "x-dead-letter-exchange": DEAD_EXCHANGE_NAME,
        "x-dead-letter-routing-key": DEAD_ROUTING_KEY,
        "x-dead-letter-strategy": "at-least-once",
    },
)
DEAD_QUEUE = RabbitQueue(
    DEAD_QUEUE_NAME,
    queue_type=QueueType.QUORUM,
    durable=True,
    routing_key=DEAD_ROUTING_KEY,
)


def publisher_channel() -> Channel:
    """Возвращает канал с confirms и ошибкой на returned message"""
    return Channel(publisher_confirms=True, on_return_raises=True)


def consumer_channel(prefetch: int) -> Channel:
    """Возвращает канал consumer с ограниченным prefetch"""
    if prefetch < 1:
        raise ValueError("prefetch must be >= 1")
    return Channel(
        prefetch_count=prefetch,
        publisher_confirms=True,
        on_return_raises=True,
    )


def create_rabbit_broker(
    rabbitmq_url: str,
    *,
    graceful_timeout: float | None = 15.0,
) -> RabbitBroker:
    """Создает FastStream broker с безопасными publisher-настройками"""
    return RabbitBroker(
        rabbitmq_url,
        default_channel=publisher_channel(),
        graceful_timeout=graceful_timeout,
    )


async def declare_topology(broker: RabbitBroker) -> None:
    """Объявляет exchanges, quorum queues и bindings"""
    main_exchange = await broker.declare_exchange(MAIN_EXCHANGE)
    dead_exchange = await broker.declare_exchange(DEAD_EXCHANGE)
    main_queue = await broker.declare_queue(MAIN_QUEUE)
    dead_queue = await broker.declare_queue(DEAD_QUEUE)
    await main_queue.bind(main_exchange, routing_key=MAIN_ROUTING_KEY)
    await dead_queue.bind(dead_exchange, routing_key=DEAD_ROUTING_KEY)
