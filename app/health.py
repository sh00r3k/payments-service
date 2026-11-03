"""Liveness and readiness probes (outside the X-API-Key dependency: orchestrators call them)."""

from fastapi import APIRouter, Request, Response, status
from sqlalchemy import text

from app.db import SessionFactory

router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live")
async def live() -> dict:
    return {"status": "ok"}


@router.get("/ready")
async def ready(request: Request, response: Response) -> dict:
    checks = {}
    try:
        async with SessionFactory() as session:
            await session.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:  # report, do not raise: the probe must answer
        checks["database"] = f"error: {type(exc).__name__}"
    broker = getattr(request.app.state, "broker", None)
    checks["broker"] = "ok" if broker is not None and await broker.ping(timeout=2) else "error"
    if any(v != "ok" for v in checks.values()):
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return checks
