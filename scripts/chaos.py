"""Chaos test against the running docker compose stack.

    uv run --with httpx python scripts/chaos.py [N]

- N payments (default 300), each Idempotency-Key sent 3 times concurrently;
- consumer killed with SIGKILL in the middle of processing and started again at once,
  so messages are redelivered while the dead handler's leases are still valid;
- RabbitMQ restarted while payments keep coming in; the consumer is left alone.

Expected: exactly one payment per key, every payment leaves `pending`, every webhook delivered
exactly once, nothing in the DLQ.
"""

import asyncio
import collections
import os
import re
import shlex
import subprocess
import sys
import time
import uuid

import httpx

API = "http://localhost:8000/api/v1/payments"
HEADERS = {"X-API-Key": os.getenv("API_KEY", "change-me")}
COMPOSE = shlex.split(os.getenv("COMPOSE", "docker compose"))
N = int(sys.argv[1]) if len(sys.argv) > 1 else 300


def compose(*args: str) -> str:
    r = subprocess.run([*COMPOSE, *args], capture_output=True, text=True)
    return r.stdout + r.stderr


def body(i: int) -> dict:
    return {
        "amount": f"{i + 1}.00",
        "currency": "RUB",
        "description": "chaos",
        "webhook_url": "http://webhook-sink:9000/webhook",
    }


async def main() -> int:
    run = uuid.uuid4().hex[:6]
    async with httpx.AsyncClient(timeout=30) as client:

        async def create(i: int) -> str:
            key = {**HEADERS, "Idempotency-Key": f"chaos-{run}-{i}"}
            rs = await asyncio.gather(*[client.post(API, json=body(i), headers=key) for _ in range(3)])
            assert all(r.status_code == 202 for r in rs), [r.status_code for r in rs]
            ids = {r.json()["payment_id"] for r in rs}
            assert len(ids) == 1, f"one key produced several payments: {ids}"
            return ids.pop()

        started = time.time()
        ids = await asyncio.gather(*[create(i) for i in range(N // 2)])
        await asyncio.sleep(3)  # the consumer is now inside the gateway call, holding leases
        compose("kill", "-s", "SIGKILL", "consumer")
        compose("up", "-d", "--no-build", "consumer")
        print("consumer killed with SIGKILL mid-processing and started again")
        await asyncio.sleep(5)
        compose("restart", "rabbitmq")
        print("rabbitmq restarted")
        ids += await asyncio.gather(*[create(i) for i in range(N // 2, N)])
        print(f"{3 * N} requests -> {len(set(ids))} payments in {time.time() - started:.0f}s")

        for _ in range(150):
            responses = await asyncio.gather(*[client.get(f"{API}/{i}", headers=HEADERS) for i in ids])
            payments = [r.json() for r in responses]
            done = sum(1 for p in payments if p["status"] != "pending" and p["webhook_delivered_at"])
            if done == len(ids):
                break
            await asyncio.sleep(2)

    statuses = dict(collections.Counter(p["status"] for p in payments))
    print(f"statuses {statuses}, webhooks delivered {done}/{len(ids)} after {time.time() - started:.0f}s")
    wanted = set(ids)
    received = re.findall(r"webhook (\S+) status=\S+ signature=ok", compose("logs", "webhook-sink"))
    hooks = collections.Counter(m for m in received if m in wanted)
    duplicates = sum(1 for v in hooks.values() if v > 1)
    print(f"webhooks received {sum(hooks.values())}, distinct {len(hooks)}, duplicates {duplicates}")
    queues = compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "name", "messages")
    dlq = int(re.search(r"payments\.new\.dlq\s+(\d+)", queues).group(1))
    print(f"DLQ: {dlq}")

    ok = len(set(ids)) == N and done == N and len(hooks) == N and dlq == 0
    print("== chaos: OK" if ok else "== chaos: FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
