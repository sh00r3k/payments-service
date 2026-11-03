import asyncio
import uuid

import httpx
import pytest

from app import consumer
from app.models import Payment, PaymentStatus
from app.outbox import publish_batch
from app.processing import WebhookError, process_payment
from app.schemas import PaymentCreate
from app.services import create_payment, request_hash
from tests.conftest import payment_body


async def make_payment(sessions, key="p1"):
    async with sessions() as s:
        return await create_payment(s, PaymentCreate(**payment_body()), key)


def webhook_client(status=200, calls=None):
    def handler(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(request)
        return httpx.Response(status)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_processing_sets_status_and_delivers_webhook(sessions):
    payment = await make_payment(sessions)
    calls = []

    async def gateway(idempotency_key=None):
        return PaymentStatus.SUCCEEDED

    async with webhook_client(calls=calls) as http:
        await process_payment(sessions, http, payment.id, gateway=gateway)

    async with sessions() as s:
        stored = await s.get(Payment, payment.id)
    assert stored.status is PaymentStatus.SUCCEEDED
    assert stored.processed_at is not None
    assert stored.webhook_delivered_at is not None
    assert len(calls) == 1
    assert calls[0].url == "https://client.example/webhook"


async def test_redelivered_message_does_not_charge_or_notify_twice(sessions):
    payment = await make_payment(sessions)
    charges, calls = [], []

    async def gateway(idempotency_key=None):
        charges.append(1)
        return PaymentStatus.SUCCEEDED

    async with webhook_client(calls=calls) as http:
        await process_payment(sessions, http, payment.id, gateway=gateway)
        await process_payment(sessions, http, payment.id, gateway=gateway)

    assert len(charges) == 1
    assert len(calls) == 1


async def test_webhook_failure_retry_does_not_charge_again(sessions):
    payment = await make_payment(sessions)
    charges = []

    async def gateway(idempotency_key=None):
        charges.append(1)
        return PaymentStatus.FAILED

    async with webhook_client(status=500) as http:
        with pytest.raises(WebhookError):
            await process_payment(sessions, http, payment.id, gateway=gateway)

    async with sessions() as s:
        stored = await s.get(Payment, payment.id)
    assert stored.status is PaymentStatus.FAILED  # the result is saved even though the webhook failed
    assert stored.webhook_delivered_at is None

    async with webhook_client(status=200) as http:
        await process_payment(sessions, http, payment.id, gateway=gateway)

    assert len(charges) == 1
    async with sessions() as s:
        assert (await s.get(Payment, payment.id)).webhook_delivered_at is not None


async def test_outbox_relay_publishes_and_marks_events(sessions):
    payment = await make_payment(sessions)
    published = []

    class FakeBroker:
        async def publish(self, message, **kwargs):
            published.append((message, kwargs["routing_key"]))

    assert await publish_batch(sessions, FakeBroker(), limit=10) == 1
    assert published == [({"payment_id": str(payment.id)}, "payments.new")]
    assert await publish_batch(sessions, FakeBroker(), limit=10) == 0  # nothing left


async def test_outbox_keeps_event_when_publish_fails(sessions):
    await make_payment(sessions)

    class DownBroker:
        async def publish(self, message, **kwargs):
            raise ConnectionError("rabbit is down")

    with pytest.raises(ConnectionError):
        await publish_batch(sessions, DownBroker(), limit=10)

    published = []

    class UpBroker:
        async def publish(self, message, **kwargs):
            published.append(message)

    assert await publish_batch(sessions, UpBroker(), limit=10) == 1  # the event survived the failure


class FakeMessage:
    def __init__(self, body=None):
        self.body = body if body is not None else f'{{"payment_id": "{uuid.uuid4()}"}}'.encode()
        self.acked = False
        self.rejected = None
        self.nacked = None

    async def ack(self):
        self.acked = True

    async def reject(self, requeue=True):
        self.rejected = requeue

    async def nack(self, requeue=True):
        self.nacked = requeue


async def test_consumer_retries_three_times_then_rejects_to_dlq(monkeypatch):
    attempts = []

    async def always_fails(*args, **kwargs):
        attempts.append(1)
        raise RuntimeError("boom")

    monkeypatch.setattr(consumer, "process_payment", always_fails)
    msg = FakeMessage()
    await consumer.handle_payment(msg)

    assert len(attempts) == 3
    assert msg.acked is False
    assert msg.rejected is False  # reject(requeue=False): RabbitMQ dead-letters it into payments.new.dlq


async def test_consumer_acks_after_transient_failure(monkeypatch):
    attempts = []

    async def fails_once(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("transient")
        return True

    monkeypatch.setattr(consumer, "process_payment", fails_once)
    msg = FakeMessage()
    await consumer.handle_payment(msg)

    assert len(attempts) == 2
    assert msg.acked is True
    assert msg.rejected is None


async def test_invalid_message_goes_straight_to_dlq(monkeypatch):
    called = []

    async def process(*args, **kwargs):
        called.append(1)

    monkeypatch.setattr(consumer, "process_payment", process)
    msg = FakeMessage(body=b'{"not": "a payment event"}')
    await consumer.handle_payment(msg)
    assert called == []
    assert msg.rejected is False


async def test_concurrent_duplicates_charge_and_notify_once(sessions):
    payment = await make_payment(sessions)
    charges, calls = [], []

    async def slow_gateway(idempotency_key=None):
        charges.append(1)
        await asyncio.sleep(0.2)
        return PaymentStatus.SUCCEEDED

    async with webhook_client(calls=calls) as http:
        await asyncio.gather(
            process_payment(sessions, http, payment.id, gateway=slow_gateway),
            process_payment(sessions, http, payment.id, gateway=slow_gateway),
        )

    assert len(charges) == 1
    assert len(calls) == 1


async def test_lease_is_released_after_failure_so_retry_can_continue(sessions):
    payment = await make_payment(sessions)

    async def gateway(idempotency_key=None):
        return PaymentStatus.SUCCEEDED

    async with webhook_client(status=500) as http:
        with pytest.raises(WebhookError):
            await process_payment(sessions, http, payment.id, gateway=gateway)

    async with sessions() as s:
        stored = await s.get(Payment, payment.id)
    assert stored.locked_by is None and stored.locked_until is None


def test_amount_formatting_does_not_change_idempotency_hash():
    a = PaymentCreate(**payment_body(amount="100"))
    b = PaymentCreate(**payment_body(amount="100.00"))
    assert request_hash(a) == request_hash(b)


async def test_webhook_is_signed_and_verifiable(sessions):
    import hashlib
    import hmac

    from app.config import get_settings

    payment = await make_payment(sessions)
    calls = []

    async def gateway(idempotency_key=None):
        return PaymentStatus.SUCCEEDED

    async with webhook_client(calls=calls) as http:
        await process_payment(sessions, http, payment.id, gateway=gateway)

    request = calls[0]
    timestamp = request.headers["X-Webhook-Timestamp"]
    expected = hmac.new(
        get_settings().webhook_secret.encode(), f"{timestamp}.".encode() + request.content, hashlib.sha256
    ).hexdigest()
    assert request.headers["X-Signature"] == f"sha256={expected}"
    assert request.headers["X-Webhook-Id"] == f"{payment.id}:succeeded"


async def _hold_lease(sessions, payment_id, seconds):
    """Simulate a handler that took the lease and then crashed (kill -9, OOM, restart)."""
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import update

    async with sessions.begin() as s:
        await s.execute(
            update(Payment)
            .where(Payment.id == payment_id)
            .values(locked_by=uuid.uuid4(), locked_until=datetime.now(UTC) + timedelta(seconds=seconds))
        )


async def test_redelivery_after_owner_crash_waits_for_lease_and_finishes_payment(sessions, monkeypatch):
    """Regression: the redelivered message used to be acked while the dead owner's lease was still
    valid, leaving the payment pending forever."""
    from functools import partial

    from app.config import get_settings

    payment = await make_payment(sessions)
    await _hold_lease(sessions, payment.id, seconds=0.5)
    monkeypatch.setattr(get_settings(), "lease_poll_interval", 0.1)

    async def gateway(idempotency_key=None):
        return PaymentStatus.SUCCEEDED

    calls = []
    async with webhook_client(calls=calls) as http:
        monkeypatch.setattr(consumer, "SessionFactory", sessions)
        monkeypatch.setattr(consumer, "http", http)
        monkeypatch.setattr(consumer, "process_payment", partial(process_payment, gateway=gateway))
        msg = FakeMessage(body=f'{{"payment_id": "{payment.id}"}}'.encode())
        await consumer.handle_payment(msg)

    async with sessions() as s:
        stored = await s.get(Payment, payment.id)
    assert msg.acked is True
    assert stored.status is PaymentStatus.SUCCEEDED
    assert stored.webhook_delivered_at is not None
    assert len(calls) == 1


async def test_busy_lease_is_not_a_failed_attempt_and_message_is_requeued(sessions, monkeypatch):
    from app.config import get_settings

    settings = get_settings()
    monkeypatch.setattr(settings, "lease_poll_interval", 0.05)
    monkeypatch.setattr(settings, "lease_seconds", 0.1)

    async def always_busy(*args, **kwargs):
        return False

    monkeypatch.setattr(consumer, "process_payment", always_busy)
    msg = FakeMessage()
    await consumer.handle_payment(msg)
    assert msg.acked is False
    assert msg.rejected is None  # not dead-lettered: nobody failed, the payment is just busy
    assert msg.nacked is True  # back to the queue


async def test_unknown_payment_is_acked(sessions):
    async with webhook_client() as http:
        assert await process_payment(sessions, http, uuid.uuid4()) is True


async def test_gateway_is_called_with_payment_id_as_idempotency_key(sessions):
    payment = await make_payment(sessions)
    keys = []

    async def gateway(idempotency_key):
        keys.append(idempotency_key)
        return PaymentStatus.SUCCEEDED

    async with webhook_client() as http:
        await process_payment(sessions, http, payment.id, gateway=gateway)
    assert keys == [str(payment.id)]


async def test_emulated_gateway_does_not_charge_twice_for_the_same_key(monkeypatch):
    """Gateway answered, saving the result failed, the attempt is retried: same result, no new charge."""
    from app import processing
    from app.config import get_settings

    settings = get_settings()
    monkeypatch.setattr(settings, "gateway_min_delay", 0)
    monkeypatch.setattr(settings, "gateway_max_delay", 0)
    charges = []
    real_random = processing.random.random

    def counting_random():
        charges.append(1)
        return real_random()

    monkeypatch.setattr(processing.random, "random", counting_random)
    key = str(uuid.uuid4())
    first = await processing.emulate_gateway(key)
    assert all([await processing.emulate_gateway(key) == first for _ in range(5)])
    assert len(charges) == 1


async def test_slow_webhook_receiver_is_cut_by_total_timeout(sessions, monkeypatch):
    from app.config import get_settings

    monkeypatch.setattr(get_settings(), "webhook_timeout", 0.2)
    payment = await make_payment(sessions)

    async def trickle(request):
        await asyncio.sleep(1)  # each phase may be fast, the whole request is not
        return httpx.Response(200)

    async def gateway(idempotency_key):
        return PaymentStatus.SUCCEEDED

    async with httpx.AsyncClient(transport=httpx.MockTransport(trickle)) as http:
        with pytest.raises(WebhookError, match="timed out"):
            await process_payment(sessions, http, payment.id, gateway=gateway)
