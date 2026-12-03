# Payments Service

Asynchronous payment processing service built for reliability under retries, duplicate deliveries, and mid-flight worker crashes. Accepts payment requests over REST, persists state and domain events via a transactional outbox, processes charges through an idempotent acquiring gateway adapter, and delivers HMAC-signed webhooks with dead-letter recovery.

**Stack:** Python 3.12+, FastAPI, Pydantic v2, SQLAlchemy 2.0 (`asyncio` + `asyncpg`), PostgreSQL 16, RabbitMQ 3.13 (`FastStream`), Alembic, Docker Compose.

## Quickstart

```bash
cp .env.example .env          # optional: defaults match .env.example
docker compose up -d --build --wait
./scripts/e2e.sh              # end-to-end verification across the live stack
```

`docker compose` brings up `postgres`, `rabbitmq`, `api` (runs `alembic upgrade head` on startup and hosts the outbox relay), `consumer`, and `webhook-sink` (a reference webhook receiver that verifies HMAC signatures and logs deliveries).

- **API:** `http://localhost:8000` · **OpenAPI / Swagger:** `http://localhost:8000/docs`
- **RabbitMQ Management UI:** `http://localhost:15672` (`guest` / `guest`)
- **Health Probes:** `GET /health/live` (process liveness) and `GET /health/ready` (verifies PostgreSQL and RabbitMQ connectivity; returns `503` when degraded). Health endpoints omit `X-API-Key` so container orchestrators can probe them directly; every `/api/v1/payments` endpoint requires authentication.

## Usage Examples

```bash
# Create a payment (supported currencies: USD, EUR, RUB)
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: change-me' \
  -H 'Idempotency-Key: order-42' \
  -H 'Content-Type: application/json' \
  -d '{
    "amount": "1500.00",
    "currency": "USD",
    "description": "Order #42",
    "metadata": {"order_id": 42},
    "webhook_url": "http://webhook-sink:9000/webhook"
  }'
# 202 {"payment_id": "...", "status": "pending", "created_at": "..."}

# Poll after 2-5 seconds
curl -s http://localhost:8000/api/v1/payments/<payment_id> -H 'X-API-Key: change-me'
# {"status": "succeeded", "processed_at": "...", "webhook_delivered_at": "...", ...}

docker compose logs webhook-sink   # webhook <payment_id> status=succeeded signature=ok
```

Replaying the same `Idempotency-Key` with an identical normalized payload returns the existing payment (`202 Accepted`). Reusing an `Idempotency-Key` with a different request body returns **`409 Conflict`**. Requests with a missing or invalid `X-API-Key` receive **`401 Unauthorized`**.

**Triggering & replaying the Dead-Letter Queue (DLQ):** start the receiver in failure mode (`FAIL_RATE=1 docker compose up -d webhook-sink`), create a payment, and after ~15 seconds the exhausted message lands in `payments.new.dlq` (visible in RabbitMQ Management UI). Restore the receiver and replay:

```bash
docker compose up -d webhook-sink
docker compose exec api python -m app.dlq list      # inspect dead-lettered messages and failure metadata
docker compose exec api python -m app.dlq replay    # republish back to payments.new
```

## Architecture

```text
POST /api/v1/payments ──► [ single DB transaction: payments + outbox ] ──► 202 Accepted
                                            │
                             outbox relay (SELECT ... FOR UPDATE SKIP LOCKED)
                                            ▼
                      exchange payments ──► queue payments.new ──► consumer
                                                  │ reject after 3 attempts
                                                  ▼
                      exchange payments.dlx ──► queue payments.new.dlq
```

### Transactional Outbox

Each `Payment` row and its `payment.created` `OutboxEvent` are inserted in a **single PostgreSQL transaction**. An asynchronous relay polls unpublished rows (`published_at IS NULL`, indexed via `ix_outbox_unpublished`), publishes them to RabbitMQ, and stamps `published_at`. If RabbitMQ is unreachable or the API process crashes between database commit and broker publish, zero events are lost: unpublished rows are picked up on the next relay tick. `SELECT ... FOR UPDATE SKIP LOCKED` enables multiple API/relay replicas to drain the outbox concurrently without double-claiming batches.

Delivery is **at-least-once**: if the process crashes after publishing to RabbitMQ but before stamping `published_at`, the message is published again. Downstream processing is therefore strictly idempotent.

### End-to-End Idempotency & Processing Leases

- **API Layer:** Enforced by a `UNIQUE` index on `idempotency_key` paired with a canonical SHA-256 `request_hash`. Monetary amounts are quantized to minor units (`Decimal("0.01")`) prior to hashing so `"100"` and `"100.00"` under the same key resolve to the same request. Concurrent request races are decided by PostgreSQL (`IntegrityError` → rollback and return the winning row or raise `409`), never by racy read-then-write checks.
- **Consumer Lease (`locked_by` / `locked_until`):** Because outbox delivery is at-least-once, duplicate deliveries of the same event can arrive concurrently across workers (or within one worker's prefetch window). Before calling the gateway or sending a webhook, a handler acquires a time-bounded conditional `UPDATE` lease (`30s` default). A handler that fails to acquire the lease **does not ACK** its delivery immediately: it waits until the active owner finishes or its lease expires, then completes any remaining steps itself. This prevents stuck `pending` payments when an owner crashes mid-processing (`SIGKILL`, OOM, container restart) and RabbitMQ redelivers its unacked message before the 30s lease expires. Waiting on an active lease does not count as a failed attempt or push messages to the DLQ; if a lease remains continuously held past `2 * lease_seconds`, the message is returned to the queue via `nack(requeue=True)`.
- **Acquiring Gateway Adapter:** Invoked with `idempotency_key=str(payment_id)`. If the gateway responds but persisting the outcome fails due to a transient database error, retrying with the same key returns the original gateway decision without double-charging.
- **Stepwise State Progression:** Gateway outcomes are persisted via conditional `UPDATE ... WHERE status = 'pending'`, and webhooks are dispatched only when `webhook_delivered_at IS NULL`. A downstream webhook failure never rolls back a settled payment or triggers a second charge.

### Retries, Dead-Letter Queue & Connection Pool Hygiene

The consumer retries transient failures up to `MAX_ATTEMPTS` (`3` by default) with exponential backoff (`1s`, `2s`, `4s`). After the final failed attempt, the message is rejected with `requeue=False`, and RabbitMQ routes it to `payments.new.dlq` via the configured dead-letter exchange (`x-dead-letter-exchange: payments.dlx`). Malformed payloads failing `PaymentEvent` schema validation are rejected directly to the DLQ without retries.

Dead-lettered messages are inspected and replayed via `python -m app.dlq list|replay`. Replay is safe and idempotent: settled payments are never charged twice, the handler completes only unfinished work (typically webhook delivery), and a message is removed from the DLQ only after successful republication to `payments.new`.

**Backpressure & Pool Sizing:** Each consumer bounds concurrency via `PREFETCH_COUNT` (`10`) and never holds a SQLAlchemy database session while awaiting gateway or webhook network I/O. Verified against bursts of 200 queued payments without connection pool exhaustion.

Gateway declines (~10% in the emulator) are terminal business outcomes (`status=failed`, client notified via webhook) rather than infrastructure errors; only database outages and webhook delivery errors/timeouts trigger retries.

### Authentication & Webhook Signatures

- **API Authentication:** Static `X-API-Key` header verified in constant time via `secrets.compare_digest` across all `/api/v1/payments` endpoints.
- **Webhook Authenticity & Replay Protection:** Every webhook POST is signed with `HMAC-SHA256` over `<timestamp>.<body>` using `WEBHOOK_SECRET`:

```http
X-Webhook-Timestamp: 1762150000
X-Signature: sha256=<hex>
X-Webhook-Id: <payment_id>:<status>
```

Binding the Unix timestamp into the HMAC payload prevents replay of captured requests (the reference receiver rejects signatures older than 5 minutes). Because webhook delivery is at-least-once, `X-Webhook-Id` provides a deterministic deduplication key for receivers (see `app/webhook_sink.py`).

## Design Trade-offs & Operational Notes

- **Outbound SSRF on `webhook_url`:** The service dispatches HTTP POSTs to caller-supplied URLs. Production internet-facing deployments should pair this with a domain allowlist or an egress filter blocking RFC1918, loopback, link-local, and cloud metadata CIDRs.
- **Unauthenticated `/health/*` probes:** Intentionally exempt from `X-API-Key` so container orchestrators can probe liveness/readiness without credentials; health routes expose zero domain data.
- **Prolonged PostgreSQL outages:** Outages exceeding the in-handler retry window (~7s across 3 attempts) route in-flight deliveries to `payments.new.dlq` rather than blocking consumer workers indefinitely. Once PostgreSQL recovers, `python -m app.dlq replay` drives those payments to completion.
- **Gateway state storage:** `emulate_gateway` stores idempotency keys in bounded process memory (`OrderedDict`); real payment processors persist idempotency keys upstream.
- **Fixed lease TTL:** `LEASE_SECONDS` (`30s`) is sized safely above maximum gateway latency (`5s`) plus the end-to-end `asyncio.timeout` cap on webhook delivery (`5s`, preventing slow-loris byte-by-byte responses from outliving the lease). Longer-running workflows would add a background lease-renewal heartbeat.
- **Missing `Idempotency-Key`:** Returns FastAPI's standard `422 Unprocessable Entity` validation error.
- **Webhook signing secret scope:** Uses a service-level `WEBHOOK_SECRET`; multi-merchant deployments typically store per-merchant secrets alongside registered webhook endpoints.
- **Co-located outbox relay:** Runs as an `asyncio` task inside the `api` lifespan (`SKIP LOCKED` safe across replicas) and can be extracted into a dedicated process at higher throughput without code changes.

## Project Structure

| Path | Responsibility |
| --- | --- |
| `app/api.py` | FastAPI application, `X-API-Key` guard, payment routes, relay lifecycle |
| `app/services.py` | Atomic `Payment` + `OutboxEvent` creation, canonical request hashing, idempotency |
| `app/outbox.py` | PostgreSQL `FOR UPDATE SKIP LOCKED` outbox relay to RabbitMQ |
| `app/broker.py` | RabbitMQ topology declaration: exchange, queue, DLX, and DLQ |
| `app/consumer.py` | FastStream consumer: bounded prefetch, lease waiting, exponential retries, DLQ routing |
| `app/processing.py` | Broker-decoupled payment engine: lease acquisition, gateway stub, status updates, HMAC webhooks |
| `app/health.py` | `/health/live` and `/health/ready` probes |
| `app/dlq.py` | Operator CLI (`python -m app.dlq list\|replay`) for DLQ inspection and replay |
| `app/webhook_sink.py` | Reference webhook receiver with HMAC/timestamp verification and configurable `FAIL_RATE` |
| `scripts/e2e.sh` | Automated end-to-end verification suite over Docker Compose |
| `scripts/chaos.py` | Chaos harness: concurrent duplicate storms, mid-flight `SIGKILL` of consumer, RabbitMQ restart |
| `.github/workflows/ci.yml` | GitHub Actions CI: Ruff lint/format, offline test suite, and Docker Compose E2E |
| `alembic/` | Async Alembic migrations for `payments` and `outbox` tables |

## Testing & Chaos Verification

```bash
uv sync && uv run pytest      # unit & integration suite on in-memory SQLite (no external services)
./scripts/e2e.sh              # end-to-end suite against live PostgreSQL & RabbitMQ in Docker Compose
```

- **Offline Unit & Integration Suite (27 tests):** Covers API idempotency (identical key, distinct key, conflicting body, `"100"` vs `"100.00"` normalization), `X-API-Key` auth, payload validation, outbox relay persistence across broker failures, redelivery without double-charging or duplicate webhooks, webhook failure recovery, retry backoff and DLQ routing, malformed payload rejection, HMAC signature verification, `/health/ready` (`200` and `503`), mid-flight worker crash recovery via lease expiration, non-penalized lease waiting, gateway idempotency key forwarding, and end-to-end `asyncio.timeout` enforcement against slow webhook receivers.
- **End-to-End Suite (`scripts/e2e.sh`):** Exercises happy-path settlement and verified webhook delivery, idempotency (`202` replay and `409` conflict), `401` auth rejection, forced receiver failure (`FAIL_RATE=1`) → 3 retries → `payments.new.dlq` while preserving settled payment state, and `app.dlq replay` recovery without a second charge.
- **Chaos Harness (`uv run --with httpx python scripts/chaos.py`):** Fires 900 concurrent requests across 300 idempotency keys (3x parallel duplicates per key), sends `SIGKILL` to the consumer mid-processing and restarts it, then restarts RabbitMQ. Verified outcome: 900 requests → 300 unique payments, all 300 settled out of `pending`, 300 webhooks delivered with zero duplicates, and an empty DLQ.

## License

[MIT](LICENSE)
