#!/usr/bin/env bash
# Shows a lost provider response being recovered with exactly one ledger posting.
# Needs the Compose stack (make up). Takes about 35 seconds.
set -euo pipefail
cd "$(dirname "$0")/.."

PORT=${DEMO_PORT:-8099}
URL="http://localhost:$PORT"
PSQL=${PSQL:-docker compose exec -T postgres psql -U payment_user -d payments}
KEY="demo-$(date +%s)"
BODY="{\"merchant_id\":\"demo-shop\",\"ref_id\":\"$KEY\",\"idempotency_key\":\"$KEY\",\"amount\":49900,\"currency\":\"INR\",\"payment_mode\":\"UPI\"}"
WORK=$(mktemp -d)

step() { printf '\n\033[1m%s\033[0m\n' "$*"; }
field() { sed -E "s/.*\"$1\":\"([^\"]*)\".*/\1/"; }
pay() { curl -sS "$URL/api/pay" -H 'Content-Type: application/json' -d "$1"; }

go build -o "$WORK/api" ./cmd/api
HTTP_ADDR=":$PORT" RECONCILE_INTERVAL_MS=1000 \
MOCK_RAZORPAY_OUTCOME=LOST_RESPONSE MOCK_STRIPE_OUTCOME=LOST_RESPONSE \
  "$WORK/api" >"$WORK/api.log" 2>&1 &
API=$!
trap 'kill $API 2>/dev/null || true; wait $API 2>/dev/null || true; rm -rf "$WORK"' EXIT
for _ in $(seq 50); do curl -fsS "$URL/healthz" >/dev/null 2>&1 && break; sleep 0.2; done
kill -0 $API 2>/dev/null || { cat "$WORK/api.log"; exit 1; }

step "1. Pay INR 499. The provider charges the customer, but its response is lost."
RESULT=$(pay "$BODY"); echo "$RESULT"
ID=$(echo "$RESULT" | field txn_id)

step "2. The client retries with the same key. Same payment, no second charge."
pay "$BODY"

step "3. The same key with a different amount is rejected."
pay "${BODY/49900/99900}"

step "4. Waiting for reconciliation (30-second grace period)."
STATUS=UNKNOWN
for _ in $(seq 60); do
  STATUS=$(curl -sS "$URL/api/pay/$ID" | field payment_status)
  [ "$STATUS" = CAPTURED ] && break
  printf '.'; sleep 1
done
echo " $STATUS"
[ "$STATUS" = CAPTURED ] || { echo "payment was not recovered"; cat "$WORK/api.log"; exit 1; }

step "5. The ledger has one balanced posting."
$PSQL -c "SELECT account_id, entry_type, amount_minor, currency FROM ledger_entries WHERE txn_id='$ID' ORDER BY entry_type DESC"
