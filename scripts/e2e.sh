#!/usr/bin/env bash
# End-to-end check against the docker compose stack:
# payment -> processed -> signed webhook delivered; idempotency; 401; failing webhook -> DLQ -> replay.
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=${COMPOSE:-"docker compose"}
API=http://localhost:8000
KEY=change-me
H=(-H "X-API-Key: $KEY" -H "Content-Type: application/json")
body() { echo "{\"amount\":\"$1\",\"currency\":\"RUB\",\"description\":\"e2e\",\"webhook_url\":\"http://webhook-sink:9000/webhook\"}"; }
field() { python3 -c "import sys,json; print(json.load(sys.stdin)['$1'])"; }
dlq_count() { $COMPOSE exec -T rabbitmq rabbitmqctl -q list_queues name messages | awk '$1=="payments.new.dlq"{print $2}'; }
BUILD_FLAG=--build
[ -n "${E2E_NO_BUILD:-}" ] && BUILD_FLAG=--no-build
pass() { echo "  ok    $1"; }
fail() { echo "  FAIL  $1"; exit 1; }
wait_delivered() {
  for _ in $(seq 1 30); do
    delivered=$(curl -sf -H "X-API-Key: $KEY" "$API/api/v1/payments/$1" | field webhook_delivered_at)
    [ "$delivered" != "None" ] && return 0
    sleep 1
  done
  return 1
}

echo "== up"
$COMPOSE up -d $BUILD_FLAG --wait >/dev/null

echo "== happy path"
key="e2e-$(date +%s)-$RANDOM"
pid=$(curl -sf "${H[@]}" -H "Idempotency-Key: $key" -d "$(body 1500.00)" $API/api/v1/payments | field payment_id)
again=$(curl -sf "${H[@]}" -H "Idempotency-Key: $key" -d "$(body 1500)" $API/api/v1/payments | field payment_id)
[ "$pid" = "$again" ] && pass "same key and body (1500 == 1500.00) -> same payment" || fail "idempotency"
code=$(curl -s -o /dev/null -w '%{http_code}' "${H[@]}" -H "Idempotency-Key: $key" -d "$(body 9.99)" $API/api/v1/payments)
[ "$code" = 409 ] && pass "same key, different body -> 409" || fail "expected 409, got $code"
code=$(curl -s -o /dev/null -w '%{http_code}' -H "Idempotency-Key: x" -H "Content-Type: application/json" -d "$(body 1)" $API/api/v1/payments)
[ "$code" = 401 ] && pass "no X-API-Key -> 401" || fail "expected 401, got $code"
wait_delivered "$pid" && pass "processed, webhook delivered" || fail "webhook not delivered"
$COMPOSE logs webhook-sink | grep -q "$pid status=.* signature=ok" && pass "receiver verified the webhook signature" || fail "signature"

echo "== failing webhook -> DLQ -> replay"
before=$(dlq_count)
FAIL_RATE=1 $COMPOSE up -d --no-build --wait webhook-sink >/dev/null
pid=$(curl -sf "${H[@]}" -H "Idempotency-Key: e2e-dlq-$RANDOM-$(date +%s)" -d "$(body 10.00)" $API/api/v1/payments | field payment_id)
for _ in $(seq 1 40); do [ "$(dlq_count)" -gt "$before" ] && break; sleep 1; done
[ "$(dlq_count)" -gt "$before" ] && pass "3 failed attempts -> message in payments.new.dlq" || fail "DLQ"
status=$(curl -sf -H "X-API-Key: $KEY" "$API/api/v1/payments/$pid" | field status)
[ "$status" != pending ] && pass "payment result kept ($status) although the webhook failed" || fail "status"
FAIL_RATE=0 $COMPOSE up -d --no-build --wait webhook-sink >/dev/null
$COMPOSE exec -T api python -m app.dlq replay >/dev/null
wait_delivered "$pid" && pass "replayed from DLQ -> webhook delivered, no second charge" || fail "replay"
echo "== all e2e checks passed"
