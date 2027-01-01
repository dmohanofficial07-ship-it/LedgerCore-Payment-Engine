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

## Core invariants

- Accounts hold no mutable balance. Balances derive from immutable `journal_entries`; PostgreSQL rejects entry updates and deletes.
- Every journal balances debit and credit minor units per currency. Deferred PostgreSQL triggers check the committed journal, and money inputs reject floats and non-positive integers.
- Transfers lock account UUIDs in sorted order and respect each account's natural debit or credit side.
- An idempotency record binds a key to a canonical request hash. Reclaimed leases get a new fencing token, so an old worker cannot overwrite a newer response.
- Journal, entries, and outbox event commit together. Kafka delivery is at least once; `processed_events.event_id` makes settlement effects idempotent.
- PostgreSQL is the balance and settlement source of truth. Redis is a TTL cache; reads fall back to PostgreSQL and new journal/transfer writes invalidate affected account keys.

The worker publishes transfer events with the outbox ID as the Kafka key, records retry state with capped exponential backoff, and routes exhausted or invalid events to the transfer DLQ. Its Kafka consumer commits offsets only after the settlement transaction commits.

## Start locally

1. Copy `.env.example` to `.env`. For native Windows, keep the `localhost` URLs. For Compose, use the documented Compose URL overrides (`postgres`, `redis`, and `redpanda`). Replace `CHANGE_ME` values where used, and URL-encode reserved characters in passwords.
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

The benchmark harness supports unique transfer bursts, retry storms after the original request has completed, opposing account transfers, or all three. It prints transaction TPS, request RPS, p50/p95/p99 latency, deduplicated retry count, failures, and before/after balance totals. It exits non-zero on request failures or any balance drift. Supply account IDs from the balance endpoint or a local SQL lookup:

```powershell
$accountAId = (docker compose --env-file .env exec -T postgres psql -U ledgercore -d ledgercore -Atc "SELECT id FROM accounts WHERE code='cash:clearing:usd';").Trim()
$accountBId = (docker compose --env-file .env exec -T postgres psql -U ledgercore -d ledgercore -Atc "SELECT id FROM accounts WHERE code='cash:reserve:usd';").Trim()
python scripts/benchmark.py --account-a-id $accountAId --account-b-id $accountBId --count 100 --concurrency 25 --amount-minor 100 --scenario all --retry-count 5
```

Both accounts need enough initial funds for the selected burst size. Narrow a run with `--scenario transfer-burst`, `--scenario retry-storm`, or `--scenario opposing`.

Replay a journal request with its stable idempotency key, or replay and rebuild a settlement day or one currency batch from transfer outbox events:

```powershell
python scripts/replay.py payment.json --idempotency-key payment-123
docker compose --env-file .env exec -T api python scripts/replay.py --date 2026-12-25
docker compose --env-file .env exec -T api python scripts/replay.py --batch 2026-12-25:USD
```

## Local Native Windows (Docker-Free) Runbook

Use the native services when Docker Desktop is unavailable: PostgreSQL 19 on `localhost:5432`, Redis or Memurai on `localhost:6379`, and Kafka in KRaft mode on `localhost:9092`. Kafka's [local quickstart](https://kafka.apache.org/44/getting-started/quickstart/) requires JDK 17 or later. [Memurai's Windows setup](https://docs.memurai.com/en/installation) can install it as a native service on port 6379 and requires administrator privileges. Start each service first and configure `.env` with the native URLs in `.env.example`; make sure Kafka has the LedgerCore transfer, journal, and DLQ topics available. Keep `.env` private.

From the extracted Kafka directory, bootstrap the single-node KRaft broker once, then leave it running in that window. Do not format its storage again after the first initialization:

```powershell
$clusterId = (& .\bin\windows\kafka-storage.bat random-uuid).Trim()
.\bin\windows\kafka-storage.bat format --standalone -t $clusterId -c .\config\server.properties
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

In another Kafka-directory window, create the three local topics once:

```powershell
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic ledger.transfers.v1 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic ledger.journals.v1 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic ledger.transfers.dlq.v1 --partitions 1 --replication-factor 1
```

In the first PowerShell window, apply migrations and start the API:

```powershell
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m uvicorn ledgercore.api.main:app --host 127.0.0.1 --port 8000
```

In a second PowerShell window, start the outbox relay and reconciliation worker:

```powershell
.\.venv\Scripts\python.exe -m ledgercore.messaging.worker
```

In a third PowerShell window, run read-only health checks, seed the sample accounts, and post a balanced opening journal so both cash accounts can participate in the transfer benchmark. Seeding, journals, transfers, and the benchmark write ledger data; use a dedicated local development database, never production:

```powershell
.\scripts\smoke_check.ps1
.\.venv\Scripts\python.exe scripts/seed.py
$day = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
curl.exe -X POST http://localhost:8000/v1/journals `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: native-opening-$day" `
  -d '{"description":"native opening balance","entries":[{"account_code":"cash:clearing:usd","direction":"DR","amount_minor":100000,"currency":"USD"},{"account_code":"cash:reserve:usd","direction":"DR","amount_minor":100000,"currency":"USD"},{"account_code":"customer:payable:usd","direction":"CR","amount_minor":200000,"currency":"USD"}]}'
curl.exe -X POST http://localhost:8000/v1/transfers `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: native-transfer-$day" `
  -d '{"source_account_code":"cash:clearing:usd","destination_account_code":"cash:reserve:usd","amount_minor":500,"currency":"USD","description":"native settlement transfer"}'
Start-Sleep -Seconds 3
curl.exe "http://localhost:8000/v1/reconciliation/daily?date=$day"
$accountId = (psql -h localhost -p 5432 -U ledgercore -d ledgercore -Atc "SELECT id FROM accounts WHERE code='cash:clearing:usd';").Trim()
curl.exe "http://localhost:8000/v1/accounts/$accountId/balance"
```

The smoke script only sends `GET /healthz` and `GET /readyz`; it does not create or change ledger data. After opening both cash accounts, run the live transfer benchmark:

```powershell
$accountBId = (psql -h localhost -p 5432 -U ledgercore -d ledgercore -Atc "SELECT id FROM accounts WHERE code='cash:reserve:usd';").Trim()
.\.venv\Scripts\python.exe scripts/benchmark.py --account-a-id $accountId --account-b-id $accountBId --count 100 --concurrency 25 --amount-minor 100 --scenario all --retry-count 5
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

Failure-mode coverage:

| Failure mode | Test |
| --- | --- |
| Payload mismatch returns 409 | `test_payload_mismatch_returns_409_without_second_posting` |
| Insufficient funds is stored and replayed | `test_insufficient_funds_rejection_is_stored_and_replayed` |
| Live lease rejects; expired lease is reclaimed | `test_live_lease_returns_409_and_expired_lease_is_recovered` |
| Stale lease owner is fenced | `test_reclaimed_lease_fences_original_worker` |
| Exhausted outbox event reaches DLQ | `test_outbox_retries_with_backoff_then_routes_exhausted_event_to_dlq` |
| Retry and consumer replay do not double-post | `test_duplicate_retry_replays_status_and_exact_body`, `test_consumer_deduplicates_daily_totals_and_balance_endpoint_derives_ledger`, and `test_posting_is_idempotent_and_writes_outbox_event` |

### Compose end-to-end verification

Ensure `.env` uses the Compose service names (`postgres`, `redis`, `redpanda`) in its URLs and sets `KAFKA_TOPIC=ledger.transfers.v1`, then run:

```powershell
docker compose --env-file .env up --build -d
docker compose --env-file .env run --rm --no-deps api python scripts/seed.py
$day = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
curl.exe -X POST http://localhost:8000/v1/journals `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: e2e-opening-$day" `
  -d '{"description":"e2e opening balance","entries":[{"account_code":"cash:clearing:usd","direction":"DR","amount_minor":100000,"currency":"USD"},{"account_code":"cash:reserve:usd","direction":"DR","amount_minor":100000,"currency":"USD"},{"account_code":"customer:payable:usd","direction":"CR","amount_minor":200000,"currency":"USD"}]}'
curl.exe -X POST http://localhost:8000/v1/transfers `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: e2e-transfer-$day" `
  -d '{"source_account_code":"cash:clearing:usd","destination_account_code":"cash:reserve:usd","amount_minor":500,"currency":"USD","description":"e2e settlement transfer"}'
Start-Sleep -Seconds 3
curl.exe "http://localhost:8000/v1/reconciliation/daily?date=$day"
$accountId = (docker compose --env-file .env exec -T postgres psql -U ledgercore -d ledgercore -Atc "SELECT id FROM accounts WHERE code='cash:clearing:usd';").Trim()
curl.exe "http://localhost:8000/v1/accounts/$accountId/balance"
```

The daily response should include a USD batch with one transfer and `gross_minor` of 500 on a fresh database. The clearing balance should be 99,500 minor units. Both cash accounts now have enough funds to run the opposing-transfer benchmark.

### Full Compose verification

With `.env` configured for Compose (`postgres:5432` internally) and Docker Desktop running, these PowerShell commands run the complete checks against the Compose PostgreSQL 16 service:

```powershell
docker compose --env-file .env up --wait -d postgres redis redpanda
$env:DATABASE_URL = "postgresql+asyncpg://ledgercore:<url-encoded-password>@localhost:5433/ledgercore"
$env:TEST_DATABASE_URL = $env:DATABASE_URL
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\mypy.exe src
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m alembic check
.\.venv\Scripts\python.exe -m pytest -m "not integration"
.\.venv\Scripts\python.exe -m pytest -m integration
git diff --check
```

Use a URL-encoded database password in the local test URL. Compose PostgreSQL listens on host port `5433` so a local PostgreSQL service can keep host port `5432`; containers connect to `postgres:5432`.

## Measured Results

This section is gated: paste output here only after a real benchmark run completes successfully against a named environment. Do not use estimates or sample numbers.

```text
run_date_utc=<YYYY-MM-DD>
commit=<git-sha>
environment=<CPU, memory, Windows/Docker host, PostgreSQL and Kafka/Redpanda versions>
command=<exact scripts/benchmark.py command>
scenario=<transfer-burst | retry-storm | opposing | all>
requests=<count>
created_transfers=<count>
deduplicated_retry_count=<count>
failures=<count>
tps=<transactions/second>
request_rps=<requests/second>
p50_ms=<latency>
p95_ms=<latency>
p99_ms=<latency>
balance_drift_minor=<0 expected>
```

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

- Append-only entries provide a durable audit trail and keep balances explainable, at the cost of aggregation work. Short-lived Redis caches reduce read cost without becoming a correctness dependency.
- Fenced idempotency uses PostgreSQL leases and compare-and-set completion. It prevents stale owners from replacing newer results, while a request can still be retried after lease expiry.
- The transactional outbox makes ledger commits and event creation atomic, but publication remains at least once. Settlement deduplication is durable in PostgreSQL; any future consumer must also dedupe by `event_id`.
- Exponential retries keep transient broker faults off the hot path. The DLQ stops poison events from blocking the relay, but operations must inspect and replay them deliberately.
- Settlement batches are UTC-day/currency aggregates. The replay command rebuilds a selected date or batch from durable outbox events and deduplicated contributions.
- Compose pins PostgreSQL 16 for the declared stack and publishes it on host port 5433 to avoid colliding with a local PostgreSQL service on 5432.

