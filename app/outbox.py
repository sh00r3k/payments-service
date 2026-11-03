"""Outbox relay: moves committed events from the outbox table to RabbitMQ.

Delivery is at-least-once: if the process dies after publishing but before marking the row,
the event is published again. The consumer is idempotent, so a duplicate is harmless.
FOR UPDATE SKIP LOCKED lets several relays run side by side without double-processing a batch.
"""

import asyncio
import logging
from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.broker import payments_exchange
from app.config import get_settings
from app.models import OutboxEvent

log = logging.getLogger("outbox")


async def publish_batch(sessions: async_sessionmaker, broker: RabbitBroker, limit: int) -> int:
    async with sessions() as session, session.begin():
        rows = (
            (
                await session.execute(
                    select(OutboxEvent)
                    .where(OutboxEvent.published_at.is_(None))
                    .order_by(OutboxEvent.created_at)
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        for event in rows:
            await broker.publish(
                event.payload,
                exchange=payments_exchange,
                routing_key=event.routing_key,
                message_id=str(event.id),
                persist=True,
            )
            event.published_at = datetime.now(UTC)
        return len(rows)


async def run_relay(sessions: async_sessionmaker, broker: RabbitBroker, stop: asyncio.Event) -> None:
    settings = get_settings()
    while not stop.is_set():
        try:
            published = await publish_batch(sessions, broker, settings.outbox_batch_size)
        except Exception:
            # Broker or DB unavailable: the transaction rolled back, rows stay unpublished.
            log.exception("outbox relay iteration failed")
            published = 0
        if not published:
            try:
                await asyncio.wait_for(stop.wait(), timeout=settings.outbox_poll_interval)
            except TimeoutError:
                pass
