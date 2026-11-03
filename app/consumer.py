"""Consumer: one handler that does everything (requirement 3).

Retry policy: up to `max_attempts` (3) with exponential delay 1s, 2s, 4s inside the handler.
After the last failed attempt the message is rejected without requeue and RabbitMQ moves it
to payments.new.dlq through the dead-letter exchange.
"""

import asyncio
import logging

import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit import RabbitMessage

from app.broker import declare_topology, make_broker, payments_exchange, payments_queue
from app.config import get_settings
from app.db import SessionFactory
from app.processing import process_payment
from app.schemas import PaymentEvent

log = logging.getLogger("consumer")

broker = make_broker()
app = FastStream(broker)
http = httpx.AsyncClient()


@app.after_startup
async def setup() -> None:
    await declare_topology(broker)


@app.after_shutdown
async def teardown() -> None:
    await http.aclose()


@broker.subscriber(payments_queue, payments_exchange, ack_policy=AckPolicy.MANUAL)
async def handle_payment(event: PaymentEvent, msg: RabbitMessage) -> None:
    settings = get_settings()
    for attempt in range(1, settings.max_attempts + 1):
        try:
            await process_payment(SessionFactory, http, event.payment_id)
            await msg.ack()
            return
        except Exception:
            log.exception(
                "payment %s: attempt %d/%d failed", event.payment_id, attempt, settings.max_attempts
            )
            if attempt < settings.max_attempts:
                await asyncio.sleep(settings.retry_base_delay * 2 ** (attempt - 1))
    log.error("payment %s: giving up, message goes to DLQ", event.payment_id)
    await msg.reject(requeue=False)
