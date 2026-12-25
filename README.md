# LedgerCore

LedgerCore is a Python 3.12 starter for idempotent payment and settlement posting. It records balanced, immutable journal lines in PostgreSQL and uses a transactional outbox to publish committed journal events to Kafka/Redpanda.

## Architecture

```mermaid
flowchart LR
    Client -->|HTTP + idempotency key| API[FastAPI]
    API -->|atomic journal + outbox| PG[(PostgreSQL 16)]
    API --> Redis[(Redis 7 readiness/cache surface)]
    Worker[Outbox relay] -->|claim unpublished events| PG
    Worker -->|at-least-once event| Kafka[(Redpanda / Kafka)]
    API -->|/healthz and /readyz| Probe[Orchestrator]
```

There is no account balance column. A balance is derived by summing an account's immutable journal entries. Each journal must balance debits and credits per currency, and deferred PostgreSQL triggers reject missing or unbalanced journals at commit; PostgreSQL also rejects journal entry updates and deletes. The API inserts the journal, its lines, and an outbox record in one transaction. The worker publishes outbox events with the outbox ID as the Kafka key.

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

For integration tests, start Compose with `docker compose --env-file .env up --build`, then set the host-accessible database URL in PowerShell and run the migration and integration test:

```powershell
$env:DATABASE_URL = "postgresql+asyncpg://ledgercore:<url-encoded-password>@localhost:5432/ledgercore"
$env:TEST_DATABASE_URL = $env:DATABASE_URL
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m pytest -m integration
```

The integration tests write uniquely named test accounts, journal entries, idempotency records, and outbox events. Use a disposable database. GitHub Actions creates temporary service credentials and runs the migration and both test groups against fresh services.

## Operational notes

- `Idempotency-Key` is enforced by a PostgreSQL unique constraint, so Redis is not in the request correctness path.
- No balance is stored on `accounts`; transfer availability is derived from immutable journal lines and each account's normal balance side.
- Transfer and journal posting lock account UUIDs one at a time in sorted order, so opposing requests acquire the same accounts in the same order.
- Transfer amounts are strict integer minor units. Decimal values are canonicalized for fingerprints, but floating-point request amounts are rejected.
- The outbox relay uses `FOR UPDATE SKIP LOCKED`. A crash after Kafka acknowledges but before PostgreSQL commits can publish a duplicate; consumers should deduplicate by `event_id`.
- The sample Compose broker is a single development node without Kafka authentication. Configure authenticated, replicated brokers and durable PostgreSQL backups for production.
- Amounts are positive integer minor units. Currency exponents and rounding policy are not inferred by the service.
- Account creation and lifecycle administration are represented in the schema and seed script; there is no public account-management API yet.

## Trade-offs

<!-- TODO: Record project-specific trade-offs, rejected alternatives, and the rationale agreed by the owning team. -->

