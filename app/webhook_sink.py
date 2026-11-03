"""Demo webhook receiver for docker compose: logs what the consumer sends.

Set FAIL_RATE=0.5 to make it answer 500 half of the time and watch retries and the DLQ work.
"""

import logging
import os
import random

from fastapi import FastAPI, Request, Response

log = logging.getLogger("uvicorn.error")
app = FastAPI(title="Webhook sink")
FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))


@app.post("/webhook")
async def webhook(request: Request) -> Response:
    body = await request.json()
    if random.random() < FAIL_RATE:
        log.warning("webhook %s -> 500 (simulated failure)", body.get("payment_id"))
        return Response(status_code=500)
    log.info("webhook %s status=%s", body.get("payment_id"), body.get("status"))
    return Response(status_code=200)
