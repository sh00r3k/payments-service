"""Payment processing used by the consumer. Kept free of broker code so it is testable directly."""

import asyncio
import random
import uuid
from datetime import UTC, datetime

import httpx
from sqlalchemy import update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import get_settings
from app.models import Payment, PaymentStatus
from app.schemas import PaymentOut


class WebhookError(Exception):
    pass


async def emulate_gateway() -> PaymentStatus:
    """External gateway stub: 2-5 s, 90% success. A declined payment is a business result, not an error."""
    s = get_settings()
    await asyncio.sleep(random.uniform(s.gateway_min_delay, s.gateway_max_delay))
    return PaymentStatus.SUCCEEDED if random.random() < s.gateway_success_rate else PaymentStatus.FAILED


async def send_webhook(client: httpx.AsyncClient, payment: Payment) -> None:
    body = PaymentOut.model_validate(payment).model_dump(mode="json")
    try:
        response = await client.post(payment.webhook_url, json=body, timeout=get_settings().webhook_timeout)
    except httpx.HTTPError as exc:
        raise WebhookError(f"webhook request failed: {exc}") from exc
    if response.status_code >= 300:
        raise WebhookError(f"webhook returned {response.status_code}")


async def process_payment(
    sessions: async_sessionmaker,
    client: httpx.AsyncClient,
    payment_id: uuid.UUID,
    gateway=emulate_gateway,
) -> None:
    """Idempotent: safe to run again for the same payment (redelivery, outbox duplicate, retry).

    1. Charge only if the payment is still pending; the conditional UPDATE also wins races
       between two consumers holding duplicates of the same message.
    2. Send the webhook only if it was not delivered yet; a webhook failure on retry
       never charges the customer twice.
    """
    async with sessions() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            return  # nothing to do: the message refers to an unknown payment

        if payment.status is PaymentStatus.PENDING:
            result = await gateway()
            await session.execute(
                update(Payment)
                .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
                .values(status=result, processed_at=datetime.now(UTC))
            )
            await session.commit()
            await session.refresh(payment)

        if payment.webhook_delivered_at is None:
            await send_webhook(client, payment)
            payment.webhook_delivered_at = datetime.now(UTC)
            await session.commit()
