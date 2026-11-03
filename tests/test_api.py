from sqlalchemy import func, select

from app.models import OutboxEvent
from tests.conftest import API_KEY, payment_body


async def test_create_returns_202_and_writes_outbox_in_same_transaction(client, sessions):
    r = await client.post(
        "/api/v1/payments", json=payment_body(), headers={**API_KEY, "Idempotency-Key": "k1"}
    )
    assert r.status_code == 202
    data = r.json()
    assert data["status"] == "pending"

    async with sessions() as s:
        events = (await s.execute(select(OutboxEvent))).scalars().all()
    assert len(events) == 1
    assert events[0].payload == {"payment_id": data["payment_id"]}
    assert events[0].published_at is None


async def test_same_key_same_body_returns_original_payment_without_duplicate(client, sessions):
    headers = {**API_KEY, "Idempotency-Key": "k2"}
    first = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    second = await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    assert second.status_code == 202
    assert second.json()["payment_id"] == first.json()["payment_id"]

    async with sessions() as s:
        assert (await s.execute(select(func.count()).select_from(OutboxEvent))).scalar() == 1


async def test_same_key_different_body_is_conflict(client):
    headers = {**API_KEY, "Idempotency-Key": "k3"}
    await client.post("/api/v1/payments", json=payment_body(), headers=headers)
    r = await client.post("/api/v1/payments", json=payment_body(amount="99.00"), headers=headers)
    assert r.status_code == 409


async def test_idempotency_key_is_required(client):
    r = await client.post("/api/v1/payments", json=payment_body(), headers=API_KEY)
    assert r.status_code == 422


async def test_api_key_is_required_on_all_endpoints(client):
    r = await client.post("/api/v1/payments", json=payment_body(), headers={"Idempotency-Key": "k4"})
    assert r.status_code == 401
    r = await client.get(
        "/api/v1/payments/00000000-0000-0000-0000-000000000000", headers={"X-API-Key": "bad"}
    )
    assert r.status_code == 401


async def test_validation_rejects_bad_amount_and_currency(client):
    headers = {**API_KEY, "Idempotency-Key": "k5"}
    assert (
        await client.post("/api/v1/payments", json=payment_body(amount="-1"), headers=headers)
    ).status_code == 422
    assert (
        await client.post("/api/v1/payments", json=payment_body(currency="BTC"), headers=headers)
    ).status_code == 422


async def test_get_payment(client):
    created = await client.post(
        "/api/v1/payments", json=payment_body(), headers={**API_KEY, "Idempotency-Key": "k6"}
    )
    pid = created.json()["payment_id"]
    r = await client.get(f"/api/v1/payments/{pid}", headers=API_KEY)
    assert r.status_code == 200
    body = r.json()
    assert body["payment_id"] == pid
    assert body["amount"] == "1500.00"
    assert body["metadata"] == {"order_id": 42}
    assert body["processed_at"] is None

    missing = await client.get("/api/v1/payments/00000000-0000-0000-0000-000000000000", headers=API_KEY)
    assert missing.status_code == 404


async def test_liveness_needs_no_api_key(client):
    r = await client.get("/health/live")
    assert r.status_code == 200


async def test_readiness_reports_dependencies(client, sessions, monkeypatch):
    from app import db

    monkeypatch.setattr(db, "SessionFactory", sessions)

    class Broker:
        def __init__(self, up):
            self.up = up

        async def ping(self, **kwargs):
            return self.up

    app = client._transport.app
    app.state.broker = Broker(up=True)
    r = await client.get("/health/ready")
    assert r.status_code == 200 and r.json() == {"database": "ok", "broker": "ok"}

    app.state.broker = Broker(up=False)
    r = await client.get("/health/ready")
    assert r.status_code == 503 and r.json()["broker"] == "error"
