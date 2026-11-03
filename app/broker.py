"""RabbitMQ topology.

payments (direct) --> payments.new --(reject)--> payments.dlx (direct) --> payments.new.dlq

A message rejected by the consumer after its last attempt is dead-lettered by RabbitMQ
itself (x-dead-letter-exchange), so nothing is lost and the DLQ can be inspected or replayed.
"""

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import get_settings

PAYMENTS_NEW = "payments.new"
PAYMENTS_DLQ = "payments.new.dlq"

payments_exchange = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
dlx_exchange = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

payments_queue = RabbitQueue(
    PAYMENTS_NEW,
    durable=True,
    routing_key=PAYMENTS_NEW,
    arguments={
        "x-dead-letter-exchange": dlx_exchange.name,
        "x-dead-letter-routing-key": PAYMENTS_DLQ,
    },
)
dlq_queue = RabbitQueue(PAYMENTS_DLQ, durable=True, routing_key=PAYMENTS_DLQ)


def make_broker() -> RabbitBroker:
    return RabbitBroker(get_settings().rabbit_url)


async def declare_topology(broker: RabbitBroker) -> None:
    """Idempotent: safe to call from both the API (publisher) and the consumer."""
    main = await broker.declare_exchange(payments_exchange)
    dlx = await broker.declare_exchange(dlx_exchange)
    queue = await broker.declare_queue(payments_queue)
    await queue.bind(main, routing_key=PAYMENTS_NEW)
    dlq = await broker.declare_queue(dlq_queue)
    await dlq.bind(dlx, routing_key=PAYMENTS_DLQ)
