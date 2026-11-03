import asyncio
import secrets
import uuid
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app import health, services
from app.broker import declare_topology, make_broker
from app.config import get_settings
from app.db import SessionFactory, get_session
from app.outbox import run_relay
from app.schemas import PaymentAccepted, PaymentCreate, PaymentOut


def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> None:
    # compare_digest: constant-time comparison, no timing leak of the key.
    if not x_api_key or not secrets.compare_digest(x_api_key, get_settings().api_key):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid or missing X-API-Key")


@asynccontextmanager
async def lifespan(app: FastAPI):
    broker = make_broker()
    await broker.connect()
    await declare_topology(broker)
    app.state.broker = broker
    stop = asyncio.Event()
    relay = asyncio.create_task(run_relay(SessionFactory, broker, stop))
    yield
    stop.set()
    await relay
    await broker.stop()


# Every payments endpoint requires X-API-Key; health probes do not (orchestrators call them).
payments = APIRouter(prefix="/api/v1/payments", tags=["payments"], dependencies=[Depends(require_api_key)])


@payments.post("", status_code=status.HTTP_202_ACCEPTED, response_model=PaymentAccepted)
async def create_payment(
    body: PaymentCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
) -> PaymentAccepted:
    try:
        payment = await services.create_payment(session, body, idempotency_key)
    except services.IdempotencyConflict:
        raise HTTPException(
            status.HTTP_409_CONFLICT, "Idempotency-Key was already used with a different request body"
        ) from None
    return PaymentAccepted(payment_id=payment.id, status=payment.status, created_at=payment.created_at)


@payments.get("/{payment_id}", response_model=PaymentOut)
async def get_payment(
    payment_id: uuid.UUID, session: Annotated[AsyncSession, Depends(get_session)]
) -> PaymentOut:
    payment = await services.get_payment(session, payment_id)
    if payment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "payment not found")
    return PaymentOut.model_validate(payment)


def create_app(with_relay: bool = True) -> FastAPI:
    app = FastAPI(title="Payments service", version="0.2.0", lifespan=lifespan if with_relay else None)
    app.include_router(payments)
    app.include_router(health.router)
    return app


app = create_app()
