"""Payment processing used by the consumer. Kept free of broker code so it is testable directly."""

import asyncio
import hashlib
import hmac
import json
import logging
import random
import time
import uuid
from collections import OrderedDict
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy import or_, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import get_settings
from app.models import Payment, PaymentStatus
from app.schemas import PaymentOut

log = logging.getLogger("processing")


class WebhookError(Exception):
    pass


_GATEWAY_RESULTS: OrderedDict[str, PaymentStatus] = OrderedDict()
_GATEWAY_MEMORY = 100_000


async def emulate_gateway(idempotency_key: str) -> PaymentStatus:
    """External gateway stub: 2-5 s, 90% success. A declined payment is a business result, not an error.

    Like a real acquirer it is idempotent by key: a repeated call with the same key returns the
    first result and does not charge again. This is what protects the customer when the gateway
    answered but saving its result failed (DB outage) and the attempt is retried. A real gateway
    keeps the keys on its side; the emulator keeps them in process memory.
    """
    if idempotency_key in _GATEWAY_RESULTS:
        return _GATEWAY_RESULTS[idempotency_key]
    s = get_settings()
    await asyncio.sleep(random.uniform(s.gateway_min_delay, s.gateway_max_delay))
    result = PaymentStatus.SUCCEEDED if random.random() < s.gateway_success_rate else PaymentStatus.FAILED
    _GATEWAY_RESULTS[idempotency_key] = result
    if len(_GATEWAY_RESULTS) > _GATEWAY_MEMORY:
        _GATEWAY_RESULTS.popitem(last=False)
    return result


def sign_webhook(body: bytes, timestamp: str, secret: str) -> str:
    """HMAC-SHA256 over "<timestamp>.<body>". The timestamp in the signed string lets the receiver
    reject replays of an old webhook, the signature proves it came from this service."""
    return hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()


async def send_webhook(client: httpx.AsyncClient, payment: Payment) -> None:
    body = json.dumps(
        PaymentOut.model_validate(payment).model_dump(mode="json"), separators=(",", ":")
    ).encode()
    timestamp = str(int(time.time()))
    headers = {
        "Content-Type": "application/json",
        "X-Webhook-Timestamp": timestamp,
        "X-Signature": "sha256=" + sign_webhook(body, timestamp, get_settings().webhook_secret),
        # The same id on every retry: the receiver can deduplicate deliveries.
        "X-Webhook-Id": f"{payment.id}:{payment.status.value}",
    }
    timeout = get_settings().webhook_timeout
    try:
        # httpx timeouts apply per phase (connect, each read); asyncio.timeout caps the whole request,
        # so a receiver that answers byte by byte cannot outlive the processing lease.
        async with asyncio.timeout(timeout):
            response = await client.post(payment.webhook_url, content=body, headers=headers, timeout=timeout)
    except TimeoutError as exc:
        raise WebhookError(f"webhook timed out after {timeout}s") from exc
    except httpx.HTTPError as exc:
        raise WebhookError(f"webhook request failed: {exc}") from exc
    if response.status_code >= 300:
        raise WebhookError(f"webhook returned {response.status_code}")


async def acquire_lease(sessions: async_sessionmaker, payment_id: uuid.UUID, owner: uuid.UUID) -> bool:
    """Exclusive, time-limited ownership of a payment for one handler.

    Duplicates of the same message (outbox is at-least-once) may be processed concurrently,
    even inside one consumer. Only the lease owner calls the gateway and sends the webhook;
    the others wait. The lease expires, so a crashed owner does not block the payment: its
    unacked message is redelivered, waits until the lease expires and then takes over.
    Hence a handler that did not get the lease must NOT ack its message (see the consumer).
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
) -> bool:
    """Idempotent: safe to run again for the same payment (redelivery, outbox duplicate, retry).

    Returns True when there is nothing left to do for the payment, False when another handler
    holds the lease: it is either still working or crashed, and the caller must try again later.

    - A concurrent duplicate does nothing while the lease is held by another handler.
    - The gateway is called only while the payment is pending, and the result is written with a
      conditional UPDATE. The gateway call carries the payment id as its idempotency key, so a
      retry after a failure to save the result does not charge the customer twice.
    - The webhook is sent only if it was not delivered yet; a webhook failure on retry never
      charges the customer again.
    - No DB connection is held while waiting for the gateway or the webhook: a backlog in the
      queue must not exhaust the connection pool.
    """
    owner = owner or uuid.uuid4()
    if not await acquire_lease(sessions, payment_id, owner):
        async with sessions() as session:
            if await session.get(Payment, payment_id) is None:
                log.warning("payment %s not found, nothing to process", payment_id)
                return True
        return False
    try:
        async with sessions() as session:
            payment = await session.get(Payment, payment_id)

        if payment.status is PaymentStatus.PENDING:
            result = await gateway(idempotency_key=str(payment_id))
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
        return True
    finally:
        await release_lease(sessions, payment_id, owner)
