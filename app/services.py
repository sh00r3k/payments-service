import hashlib
import json
import uuid
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker import PAYMENTS_NEW
from app.models import OutboxEvent, Payment
from app.schemas import PaymentCreate, PaymentEvent


class IdempotencyConflict(Exception):
    """The same Idempotency-Key was used with a different request body."""


def request_hash(data: PaymentCreate) -> str:
    body = data.model_dump(mode="json")
    body["amount"] = str(data.amount.quantize(Decimal("0.01")))  # "100" and "100.00" are the same request
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_payment(session: AsyncSession, data: PaymentCreate, idempotency_key: str) -> Payment:
    """Creates the payment and its outbox event in ONE transaction.

    Repeated request with the same key and body returns the original payment, the same
    key with a different body raises IdempotencyConflict. The unique index on
    idempotency_key decides races between concurrent requests, not a read-then-write check.
    """
    digest = request_hash(data)
    existing = await _by_key(session, idempotency_key)
    if existing:
        return _same_or_conflict(existing, digest)

    payment = Payment(
        id=uuid.uuid4(),
        amount=data.amount,
        currency=data.currency,
        description=data.description,
        metadata_=data.metadata,
        idempotency_key=idempotency_key,
        request_hash=digest,
        webhook_url=str(data.webhook_url),
    )
    session.add(payment)
    session.add(
        OutboxEvent(
            aggregate_id=payment.id,
            event_type="payment.created",
            routing_key=PAYMENTS_NEW,
            payload=PaymentEvent(payment_id=payment.id).model_dump(mode="json"),
        )
    )
    try:
        await session.commit()
    except IntegrityError:
        # A concurrent request with the same key won the race.
        await session.rollback()
        existing = await _by_key(session, idempotency_key)
        if existing is None:
            raise
        return _same_or_conflict(existing, digest)
    await session.refresh(payment)
    return payment


async def get_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    return await session.get(Payment, payment_id)


async def _by_key(session: AsyncSession, key: str) -> Payment | None:
    return (await session.execute(select(Payment).where(Payment.idempotency_key == key))).scalar_one_or_none()


def _same_or_conflict(existing: Payment, digest: str) -> Payment:
    if existing.request_hash != digest:
        raise IdempotencyConflict
    return existing
