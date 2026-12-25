# LedgerCore

LedgerCore is a Python 3.12 starter for idempotent payment and settlement posting. It records balanced, immutable journal lines in PostgreSQL and uses a transactional outbox to publish committed journal events to Kafka/Redpanda.

## Architecture

```mermaid
flowchart LR
    Client -->|HTTP + idempotency key| API[FastAPI]
    API -->|atomic journal + outbox| PG[(PostgreSQL 16)]
    API --> Redis[(Redis 7 readiness/cache surface)]
    Worker[Outbox relay + reconciliation consumer] -->|claim unpublished events| PG
    Worker -->|ledger.transfers.v1| Kafka[(Redpanda / Kafka)]
    Kafka -->|transfer events| Worker
    Worker -->|dedupe + daily totals| PG
    Worker -->|balance invalidation + velocity TTL| Redis
    Kafka -->|exhausted messages| DLQ[ledger.transfers.dlq.v1]
    API -->|/healthz and /readyz| Probe[Orchestrator]
```

There is no account balance column. A balance is derived by summing an account's immutable journal entries. Each journal must balance debits and credits per currency, and deferred PostgreSQL triggers reject missing or unbalanced journals at commit; PostgreSQL also rejects journal entry updates and deletes. The API inserts the journal, its lines, and an outbox record in one transaction. The worker publishes transfer events with the outbox ID as the Kafka key, records retry state with capped exponential backoff, and routes exhausted or invalid events to the transfer DLQ. Its Kafka consumer commits offsets only after the settlement transaction commits. The `processed_events` primary key makes redelivery a no-op for settlement totals.

## Start locally

1. Copy `.env.example` to `.env` and replace both `CHANGE_ME` placeholders. Keep the database and Redis URLs in sync with those values; URL-encode reserved characters in passwords.
2. Start all services and apply the initial migration:

   ```powershell
   docker compose --env-file .env up --build
   ```

The API is at `http://localhost:8000`; `/healthz` checks process health and `/readyz` checks PostgreSQL, Redis, and Kafka startup. Compose runs Alembic before starting the API and worker.

Seed a small USD chart of accounts in another terminal:

```powershell
docker compose --env-file .env run --rm --no-deps api python scripts/seed.py
```

Example journal request:

```powershell
curl.exe -X POST http://localhost:8000/v1/journals `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: payment-123" `
  -H "X-Correlation-ID: request-123" `
  -d '{"description":"settlement payment","entries":[{"account_code":"cash:clearing:usd","direction":"DR","amount_minor":1250,"currency":"USD"},{"account_code":"customer:payable:usd","direction":"CR","amount_minor":1250,"currency":"USD"}]}'
```

Replaying the same key and body returns the original transaction ID with `replayed: true`. Reusing a key with another body returns HTTP 409.

`POST /v1/transfers` accepts `source_account_code`, `destination_account_code`, positive integer `amount_minor`, `currency`, and `description`; it requires `Idempotency-Key`. Both accounts must be active, in the requested currency, and have the same normal balance side. The transfer response status and body are stored for retries. A live request lease returns 409 with `Retry-After: 1`; expired leases can be recovered.

`GET /v1/accounts/{id}/balance` derives the natural-side balance from journal entries. Redis is a read-through cache with a short TTL; unavailable or invalid cache values fall back to PostgreSQL. New journals and transfers invalidate affected account balance keys. The reconciliation consumer refreshes the daily currency velocity cache from the durable settlement batch.

`GET /v1/reconciliation/daily?date=YYYY-MM-DD` returns one settlement aggregate per currency for that UTC date. `transfer_count` and `gross_minor` are updated atomically with the unique processed-event marker. Before a transfer contributes, the consumer verifies that its journal has matching source/destination lines and debit equals credit.

Example transfer between the seeded debit-normal cash accounts:

```powershell
curl.exe -X POST http://localhost:8000/v1/transfers `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: transfer-123" `
  -d '{"source_account_code":"cash:clearing:usd","destination_account_code":"cash:reserve:usd","amount_minor":500,"currency":"USD","description":"move clearing funds to reserve"}'
```

The benchmark harness posts fresh journal requests against the seeded accounts:

```powershell
python scripts/benchmark.py --count 1000 --concurrency 25
```

Replay a journal request with its stable idempotency key, or replay and rebuild a settlement day or one currency batch from transfer outbox events:

```powershell
python scripts/replay.py payment.json --idempotency-key payment-123
docker compose --env-file .env exec -T api python scripts/replay.py --date 2026-12-25
docker compose --env-file .env exec -T api python scripts/replay.py --batch 2026-12-25:USD
```

## Tests and quality checks

Install the project and development tools in a Python 3.12 environment:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
```

Run lint and type checks:

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\mypy.exe src
```

Run the unit tests:

```powershell
.\.venv\Scripts\python.exe -m pytest -m "not integration"
```

For integration tests against the Compose PostgreSQL 16 container, the host port is `5433` (Compose keeps container traffic on `postgres:5432`). Set the host-accessible URL in PowerShell and run the migration and integration tests:

```powershell
$env:DATABASE_URL = "postgresql+asyncpg://ledgercore:<url-encoded-password>@localhost:5433/ledgercore"
$env:TEST_DATABASE_URL = $env:DATABASE_URL
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m pytest -m integration
```

The integration tests write uniquely named test accounts, journal entries, idempotency records, outbox events, and settlement contributions. Use a disposable database. GitHub Actions creates temporary service credentials and runs the migration and both test groups against fresh services.

### Compose end-to-end verification

Ensure `.env` uses the Compose service names (`postgres`, `redis`, `redpanda`) in its URLs and sets `KAFKA_TOPIC=ledger.transfers.v1`, then run:

```powershell
docker compose --env-file .env up --build -d
docker compose --env-file .env run --rm --no-deps api python scripts/seed.py
$day = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
curl.exe -X POST http://localhost:8000/v1/journals `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: e2e-opening-$day" `
  -d '{"description":"e2e opening balance","entries":[{"account_code":"cash:clearing:usd","direction":"DR","amount_minor":10000,"currency":"USD"},{"account_code":"customer:payable:usd","direction":"CR","amount_minor":10000,"currency":"USD"}]}'
curl.exe -X POST http://localhost:8000/v1/transfers `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: e2e-transfer-$day" `
  -d '{"source_account_code":"cash:clearing:usd","destination_account_code":"cash:reserve:usd","amount_minor":500,"currency":"USD","description":"e2e settlement transfer"}'
Start-Sleep -Seconds 3
curl.exe "http://localhost:8000/v1/reconciliation/daily?date=$day"
$accountId = (docker compose --env-file .env exec -T postgres psql -U ledgercore -d ledgercore -Atc "SELECT id FROM accounts WHERE code='cash:clearing:usd';").Trim()
curl.exe "http://localhost:8000/v1/accounts/$accountId/balance"
```

The daily response should include a USD batch with one transfer and `gross_minor` of 500 on a fresh database. The clearing balance should be 9,500 minor units.

## Operational notes

- `Idempotency-Key` is enforced by a PostgreSQL unique constraint, so Redis is not in the request correctness path.
- No balance is stored on `accounts`; transfer availability is derived from immutable journal lines and each account's normal balance side.
- Transfer and journal posting lock account UUIDs one at a time in sorted order, so opposing requests acquire the same accounts in the same order.
- Transfer amounts are strict integer minor units. Decimal values are canonicalized for fingerprints, but floating-point request amounts are rejected.
- The outbox relay uses `FOR UPDATE SKIP LOCKED`, bounded attempts, and exponential backoff. A crash after Kafka acknowledges but before PostgreSQL commits can publish a duplicate; `processed_events.event_id` deduplicates reconciliation.
- Transfer events go to `ledger.transfers.v1`; exhausted relay events and invalid reconciliation messages go to `ledger.transfers.dlq.v1`. Journal events remain on `ledger.journals.v1`.
- Settlement batches are UTC-day and currency aggregates. The replay CLI can rebuild their totals from durable deduplicated event contributions.
- The sample Compose broker is a single development node without Kafka authentication. Configure authenticated, replicated brokers and durable PostgreSQL backups for production.
- Amounts are positive integer minor units. Currency exponents and rounding policy are not inferred by the service.
- Account creation and lifecycle administration are represented in the schema and seed script; there is no public account-management API yet.

## Trade-offs

<!-- TODO: Record project-specific trade-offs, rejected alternatives, and the rationale agreed by the owning team. -->

