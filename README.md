# Payment Orchestration & Ledger Engine

Go payment gateway prototype following `payment_orchestration_ledger_engine_technical_specification_v1_1.md` and the supplied HLD. PostgreSQL is authoritative for payment, provider-attempt, and ledger state. Redis is an optional fast path and routing-statistics store.

## Run locally

1. Start PostgreSQL, PgBouncer, and Redis with `docker compose up -d`.
2. Copy `.env.example` to `.env` and adjust the connection settings if needed.
3. Start the gateway with `go run ./cmd/api`.

Startup runs ordered SQL migrations under a PostgreSQL transaction advisory lock, seeds the mock providers, then starts the HTTP server and reconciliation loop. The service listens on `:8080` by default.

## API

`POST /api/pay` accepts a single gateway request. The caller supplies `merchant_id`, `ref_id`, `idempotency_key`, `amount` in minor units, `currency`, and `payment_mode`. Provider selection is internal.

`GET /api/pay/{txn_id}` reads current state from the primary database. `GET /healthz` checks PostgreSQL readiness.

For a matching `(merchant_id, idempotency_key)`, retries return the current payment. Reusing the key with a different canonical request fingerprint returns HTTP 409. Redis uses a 30-second SET NX fast path; the PostgreSQL unique constraint remains authoritative.

## Payment and recovery behavior

Provider attempts are stored before calling a provider and use the payment ID as a stable provider idempotency reference. A provider timeout, lost response, or rate limit leaves an unresolved payment. Reconciliation checks the persisted provider reference; when the provider reports no matching operation, it safely retries with the same provider idempotency reference.

The reconciliation loop runs immediately at startup and then every five minutes. It claims a bounded batch with `FOR UPDATE SKIP LOCKED`, a lease, and a fixed worker pool. Failed or unresolved lookups use exponential backoff capped at one hour with jitter. The provider limiter is local to each service process; it does not enforce a global rate across replicas.

Captured state, the unique logical ledger posting, and balanced debit/credit entries commit in one PostgreSQL transaction. A repeated capture cannot create another posting. New capture postings debit `provider_clearing` and credit `merchant_payable:<merchant_id>`. Monthly ledger partitions are created for the next 12 months and refreshed daily; the default partition retains existing rows and catches writes outside that horizon.

## Redis data and failure handling

- `payment:idem:{sha256(merchant_id, idempotency_key)}`: short-lived duplicate fast-path key.
- `payment:routing:base-weights`: configured provider weights, initialized from PostgreSQL when missing.
- `payment:routing:outcome-queue`: bounded FIFO list, maximum 2048 events.
- `payment:routing:outcomes`: aggregate outcome counts.
- `payment:routing:window:{five-minute-epoch}`: rolling provider outcomes, retained for 24 hours.

Lua scripts acknowledge events while updating counters atomically and drain a batch when the queue reaches capacity. Outcome delivery is best effort and repeated calls can count twice. A periodic worker also aggregates every five seconds. Provider routing uses the current and previous five-minute windows; when Redis is unavailable or has no recent observations, it falls back to configured PostgreSQL weights. Payment creation and ledger posting continue without Redis.

`MOCK_RAZORPAY_OUTCOME` and `MOCK_STRIPE_OUTCOME` accept `SUCCESS`, `FAILED`, `UNKNOWN`, `TIMEOUT`, `RATE_LIMITED`, or `LOST_RESPONSE`. Optional `MOCK_*_STATUS_OUTCOME` and `MOCK_*_LATENCY_MS` values control reconciliation and delayed responses. These modes support failure-path validation; they do not represent live provider guarantees.

## Configuration

Environment variables override `.env` values: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `REDIS_ADDR`, `HTTP_ADDR`, and `MIGRATIONS_DIR`. PostgreSQL defaults match the local Compose stack. Set `DB_TEST_DSN` to run the isolated PostgreSQL integration tests.

## Validation

Run `go test ./...` and `go vet ./...`. Unit tests cover provider routing, rate limiting, mock outcomes, timeouts, and lost responses. PostgreSQL integration tests cover concurrent idempotency, conflicting fingerprints, concurrent duplicate ledger posting, safe reconciliation claims, and upgrades from the original schema. Those tests skip unless `DB_TEST_DSN` points to a disposable test database; they create and drop a temporary schema.

No fixed throughput claim is made. Measure throughput and tail latency on a documented environment before making capacity claims. The project does not implement live provider credentials, webhooks, settlement, refunds, fraud workflows, a globally distributed rate limiter, or a configured PostgreSQL read replica.
