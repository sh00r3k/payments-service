"""Payment processing used by the consumer. Kept free of broker code so it is testable directly."""

import asyncio
import random
import uuid
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy import or_, update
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


async def acquire_lease(sessions: async_sessionmaker, payment_id: uuid.UUID, owner: uuid.UUID) -> bool:
    """Exclusive, time-limited ownership of a payment for one handler.

    Duplicates of the same message (outbox is at-least-once) may be processed concurrently,
    even inside one consumer. Only the lease owner calls the gateway and sends the webhook;
    the others step aside. The lease expires, so a crashed owner does not block the payment:
    its unacked message is redelivered and taken over after `lease_seconds`.
    """
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        result = await session.execute(
            update(Payment)
            .where(
                Payment.id == payment_id,
                or_(
                    Payment.locked_until.is_(None),
                    Payment.locked_until < now,
                    Payment.locked_by == owner,
                ),
            )
            .values(locked_by=owner, locked_until=now + timedelta(seconds=get_settings().lease_seconds))
        )
        return result.rowcount == 1


async def release_lease(sessions: async_sessionmaker, payment_id: uuid.UUID, owner: uuid.UUID) -> None:
    async with sessions.begin() as session:
        await session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.locked_by == owner)
            .values(locked_by=None, locked_until=None)
        )


async def process_payment(
    sessions: async_sessionmaker,
    client: httpx.AsyncClient,
    payment_id: uuid.UUID,
    owner: uuid.UUID | None = None,
    gateway=emulate_gateway,
) -> None:
    """Idempotent: safe to run again for the same payment (redelivery, outbox duplicate, retry).

    - A concurrent duplicate does nothing: the lease is held by another handler.
    - The gateway is called only while the payment is pending, and the result is written with a
      conditional UPDATE, so a payment is never charged twice.
    - The webhook is sent only if it was not delivered yet; a webhook failure on retry never
      charges the customer again.
    - No DB connection is held while waiting for the gateway or the webhook: a backlog in the
      queue must not exhaust the connection pool.
    """
    owner = owner or uuid.uuid4()
    if not await acquire_lease(sessions, payment_id, owner):
        return
    try:
        async with sessions() as session:
            payment = await session.get(Payment, payment_id)
        if payment is None:
            return  # the message refers to an unknown payment

        if payment.status is PaymentStatus.PENDING:
            result = await gateway()
            async with sessions.begin() as session:
                await session.execute(
                    update(Payment)
                    .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
                    .values(status=result, processed_at=datetime.now(UTC))
                )
            async with sessions() as session:
                payment = await session.get(Payment, payment_id)

        if payment.webhook_delivered_at is None:
            await send_webhook(client, payment)
            async with sessions.begin() as session:
                await session.execute(
                    update(Payment)
                    .where(Payment.id == payment_id)
                    .values(webhook_delivered_at=datetime.now(UTC))
                )
    finally:
        await release_lease(sessions, payment_id, owner)
