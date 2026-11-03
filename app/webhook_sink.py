"""Demo webhook receiver for docker compose: verifies the signature and logs what arrived.

Set FAIL_RATE=1 to make it answer 500 and watch retries and the DLQ work.
"""

import hashlib
import hmac
import logging
import os
import random
import time

from fastapi import FastAPI, Request, Response

log = logging.getLogger("uvicorn.error")
app = FastAPI(title="Webhook sink")
FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))
SECRET = os.getenv("WEBHOOK_SECRET", "change-me-too")
MAX_AGE = 300  # seconds: older signed requests are treated as replays


def signature_ok(request: Request, body: bytes) -> bool:
    timestamp = request.headers.get("X-Webhook-Timestamp", "")
    if not timestamp.isdigit() or abs(time.time() - int(timestamp)) > MAX_AGE:
        return False
    expected = hmac.new(SECRET.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(request.headers.get("X-Signature", ""), f"sha256={expected}")


@app.post("/webhook")
async def webhook(request: Request) -> Response:
    body = await request.body()
    if not signature_ok(request, body):
        log.warning("webhook rejected: bad signature")
        return Response(status_code=401)
    payload = await request.json()
    if random.random() < FAIL_RATE:
        log.warning("webhook %s -> 500 (simulated failure)", payload.get("payment_id"))
        return Response(status_code=500)
    log.info("webhook %s status=%s signature=ok", payload.get("payment_id"), payload.get("status"))
    return Response(status_code=200)
