# Payment Orchestration and Ledger Engine

A Go service that takes a payment request, routes it to one of several providers, and records the result in a double-entry ledger. It is built around one question: **what happens when a provider charges the customer but the response never arrives?**

The answer here is that the payment becomes `UNKNOWN`, never `FAILED`. A background worker asks the provider what happened and posts the charge to the ledger exactly once.

This is a prototype. The providers are mocks with configurable failures, not live Razorpay or Stripe integrations.

## Architecture

```mermaid
flowchart LR
    Client -->|POST /api/pay| API[Payment service]
    API -->|idempotency fast path, routing weights| Redis[(Redis)]
    API -->|payments, attempts, ledger| PG[(PostgreSQL)]
    API -->|rate-limited call| Providers[Mock providers]
    Worker[Reconciliation worker] -->|claim with SKIP LOCKED| PG
    Worker -->|status lookup| Providers
    Worker -->|aggregate outcomes| Redis
```

PostgreSQL is the source of truth. Redis only makes things faster: if it is down, payments still work and routing uses the configured weights.

```mermaid
stateDiagram-v2
    [*] --> PENDING: payment stored
    PENDING --> PROCESSING: attempt stored, then provider called
    PROCESSING --> CAPTURED: success
    PROCESSING --> FAILED: declined
    PROCESSING --> UNKNOWN: timeout or lost response
    UNKNOWN --> CAPTURED: reconciled
    UNKNOWN --> FAILED: reconciled
```

## Try it

You need Go 1.25+ and Docker.

```bash
make up      # PostgreSQL, PgBouncer and Redis
make demo    # lose a provider response, then watch it recover (about 35 seconds)
```

To run the API itself, use `cp .env.example .env && make run`, then:

```bash
curl localhost:8080/api/pay -H 'Content-Type: application/json' -d '{
  "merchant_id": "shop-1", "ref_id": "order-42", "idempotency_key": "order-42-try-1",
  "amount": 49900, "currency": "INR", "payment_mode": "UPI"}'
```

| Endpoint | Purpose |
|---|---|
| `POST /api/pay` | Create a payment. `amount` is in minor units (paise). |
| `GET /api/pay/{txn_id}` | Read the current state |
| `GET /healthz` | Check that PostgreSQL is reachable |

## Design decisions

**Idempotency.** A unique constraint on `(merchant_id, idempotency_key)` decides who wins. Redis `SET NX` catches quick duplicates earlier but is never trusted alone. Each request is fingerprinted, so reusing a key with different details returns HTTP 409.

**Attempt stored before the call.** If the process dies during a provider call, the database already shows which provider to ask. The payment ID is the provider's idempotency key, so asking again is safe.

**Capture and ledger in one transaction.** A payment cannot be `CAPTURED` without its debit and credit. A unique constraint on `(txn_id, posting_type)` stops a second posting.

**Reconciliation.** Workers claim due payments using `FOR UPDATE SKIP LOCKED` and a lease, so replicas don't take the same work. Each sweep continues until no due payments are left. Unresolved payments back off from 5 minutes up to an hour, with jitter.

**Routing.** Weights follow each provider's success rate over the current and previous five-minute windows. Timeouts count against a provider just as failures do. A failing provider keeps a tenth of its weight, so the service notices when it recovers.

## Measurements

From `cmd/loadtest` with 32 clients for 10 seconds, on a Windows 11 laptop (Ryzen 5 5500U, 8 GB RAM) that also ran the load generator, with PostgreSQL and Redis in Docker Desktop. The API connected directly to PostgreSQL, and the mock providers answered instantly.

| Provider pacing | Throughput | p50 | p99 |
|---|---|---|---|
| Default, one call per 100 ms per provider | 18 requests/s | 1.65 s | 3.24 s |
| Off (`PROVIDER_MIN_INTERVAL_MS=0`) | 265 requests/s | 120 ms | 279 ms |

By default the provider limit is the bottleneck, on purpose. About 1 in 11 requests was a retry of an existing key. Afterwards every captured payment had exactly two ledger entries, and debits equalled credits.

Claiming a batch of 20 from 500,000 payments, 100,000 of them unresolved, took about 90 ms without the partial index in migration 005 and 1.5 ms with it (median of 7 runs).

## Tests

```bash
make test               # unit tests
make test-integration   # adds PostgreSQL and Redis tests; needs make up
```

The integration tests cover concurrent requests with one key, concurrent ledger posting, competing reconciliation workers, recovery of a lost response, timeouts lowering routing weight, and upgrades from the original schema. PostgreSQL tests run in a temporary schema. CI runs everything with the race detector.

## Configuration

Environment variables override `.env`.

| Variable | Default | Purpose |
|---|---|---|
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` | Local Compose stack | PostgreSQL connection |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `HTTP_ADDR` | `:8080` | Listen address |
| `PROVIDER_MIN_INTERVAL_MS` | `100` | Gap between calls to one provider; `0` turns pacing off |
| `RECONCILE_INTERVAL_MS` | `30000` | Time between sweeps |
| `MOCK_RAZORPAY_OUTCOME`, `MOCK_STRIPE_OUTCOME` | `SUCCESS` | `SUCCESS`, `FAILED`, `UNKNOWN`, `TIMEOUT`, `RATE_LIMITED` or `LOST_RESPONSE` |
| `MOCK_*_STATUS_OUTCOME`, `MOCK_*_LATENCY_MS` | unset | Reconciliation answer and response delay |

## Known limits

- The API has no authentication, so `merchant_id` is trusted as sent.
- The provider rate limit is per process, not shared between replicas.
- A declined payment is not retried with another provider.
- Routing does not separate customer declines from provider faults; both count as failures.
- Refunds, webhooks and settlement are not implemented.
