# Double-Entry FinTech Ledger API

[![CI](https://github.com/nebolix/fintech-double-entry-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/nebolix/fintech-double-entry-ledger/actions/workflows/ci.yml)
[![CodeQL](https://github.com/nebolix/fintech-double-entry-ledger/actions/workflows/codeql.yml/badge.svg)](https://github.com/nebolix/fintech-double-entry-ledger/actions/workflows/codeql.yml)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776ab?logo=python&logoColor=white)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

> **Status:** Active (`v2.0.0`) · Immutable, multi-tenant double-entry ledger built with **FastAPI, SQLAlchemy 2.0 (async), PostgreSQL 16, Alembic, Redis, and OpenTelemetry**.

Every mutation enforces database-level invariants — no mutable `balance` columns, no floating-point arithmetic, no lost updates, and zero duplicate webhook deliveries under concurrent workers.

## Architecture

```mermaid
flowchart LR
  C["Client / Typed Python SDK / UI Console"] --> API["FastAPI API<br/>Rate Limit · Auth · Request-ID · Tenant Context"]
  API -->|"Primary RW"| PG[("PostgreSQL 16<br/>Append-Only Triggers<br/>Deferred Balance Check<br/>FORCE RLS · Outbox")]
  API -.->|"Optional RO"| PGR[("Read Replica<br/>READ_DATABASE_URL")]
  API -.->|"Optional Distributed"| R[("Redis Lua<br/>Rate Limiter")]
  PG -->|"SELECT ... FOR UPDATE SKIP LOCKED"| W["Outbox Worker<br/>src/worker.py"]
  W -->|"HMAC-SHA256 + SSRF Guard"| WH["External Webhooks"]
  API -->|"W3C traceparent / OTLP / Prometheus"| OBS["Observability<br/>Grafana · /metrics"]
```

## Guarantees

| Rule | How |
|---|---|
| Immutable, append-only ledger | No `balance` column; balance = `SUM(credits) - SUM(debits)`. DB triggers reject `UPDATE`/`DELETE` on ledger tables. |
| Double entry | Deferred constraint trigger enforces `SUM(debits) = SUM(credits)` per `(entry, currency)` at commit. |
| No overdraft / no deadlock | `SELECT ... FOR UPDATE` on accounts ordered by id (reversals lock entry PK first); balance check under lock; retries on `40001`/`40P01`. |
| Append-only reversals | Reversals append inverse entries linked by `reverses_entry_id`; partial unique index enforces at most one reversal per entry. |
| Two-phase holds | Reserve funds without posting ledger lines (`available_balance = balance - held_amount`); full/partial capture settles atomically, void/expiry releases funds. |
| Immutable checkpoints | Append-only `balance_checkpoints` accelerate balance reads (`latest_checkpoint + delta`) without mutable balance counters. |
| Reconciliation & observability | Per-currency `/api/v1/ledger/trial-balance`, `X-Request-ID` + structured JSON access logs, zero-dependency Prometheus `/metrics`. |
| Transactional outbox & webhooks | Atomic `outbox_events` emitted inside each mutation tx; `SKIP LOCKED` dispatcher with HMAC-SHA256 `X-Ledger-Signature`, backoff retries, and dead-lettering. |
| Auth & rate limiting (opt-in) | SHA-256 hashed scoped API keys (`read`/`write`/`admin`) and token-bucket `RateLimitMiddleware` (`X-RateLimit-*`, `429`). |
| Multi-currency FX & lifecycle | Atomic 4-leg integer-rate FX conversions via clearing accounts (`/api/v1/fx/conversions`) and `ACTIVE`/`FROZEN`/`CLOSED` account controls. |
| Typed SDK & Explorer UI | Zero-extra-dependency async `LedgerClient` (`src/sdk`) and self-contained interactive Ledger Console at `/ui`. |
| Production hardening & worker | Security headers + `MAX_REQUEST_BODY_BYTES` (`413`), graceful `src/worker.py` outbox drainer, and 6-invariant reconciliation CLI/API. |
| Multi-tenant isolation & RLS | `X-Tenant-ID` scoping (default `"default"`), tenant-bound API keys, composite `(tenant_id, key)` idempotency, and PostgreSQL `FORCE ROW LEVEL SECURITY` policies (migration `0006`). |
| Webhook SSRF & encryption | Registration + dispatch DNS/IP validation blocking private/metadata targets, disabled redirects, and optional Encrypt-then-MAC (`enc:v1:...`) signing-secret encryption at rest. |
| Point-in-time & CSV statements | `?as_of=<ISO-8601>` historical balances/holds and RFC 4180 `/statement.csv` export with running balances and CSV formula-injection neutralization. |
| Multi-replica scale & tracing | Optional Redis Lua rate limiter with fallback, `READ_DATABASE_URL` read-replica routing, W3C `traceparent` + optional OTLP/HTTP JSON export, Grafana dashboard, and K8s manifests. |
| Idempotent mutations | Mandatory `Idempotency-Key` scoped per `(tenant_id, operation)`; replay returns the original response, different payload returns `422`. |
| No float bugs | `BIGINT` minor units + ISO 4217 currency code. |

Design rationale: [ADR 0001](docs/adr/0001-append-only-ledger-over-mutable-balance.md),
[ADR 0002](docs/adr/0002-pessimistic-locking-and-idempotency.md),
[ADR 0003](docs/adr/0003-multi-leg-reversals-and-cursor-pagination.md),
[ADR 0004](docs/adr/0004-holds-checkpoints-and-observability.md),
[ADR 0005](docs/adr/0005-transactional-outbox-auth-and-rate-limiting.md),
[ADR 0006](docs/adr/0006-fx-conversions-account-lifecycle-and-sdk.md),
[ADR 0007](docs/adr/0007-enterprise-scale-security-and-multi-tenancy.md).

## Engineering Trade-offs & What Broke

- **Deadlocks under opposing concurrent transfers (`40P01`)**: Locking `from_account` then `to_account` deadlocked immediately under concurrent `A → B` and `B → A` traffic. Resolved by sorting account IDs before `SELECT ... FOR UPDATE`, locking entry primary keys first during reversals, and retrying serialization/deadlock SQLSTATEs (`40001`/`40P01`) cleanly ([ADR 0002](docs/adr/0002-pessimistic-locking-and-idempotency.md)).
- **Mutable balance drift vs. O(N) ledger scans**: Storing a mutable `balance` column invites silent drift when a service bypasses a code path, while summing the entire history grows linearly. Resolved with immutable `balance_checkpoints` (`latest_checkpoint + delta`) so balance reads stay fast without sacrificing append-only auditability ([ADR 0004](docs/adr/0004-holds-checkpoints-and-observability.md)).
- **Webhook SSRF & spreadsheet formula injection**: Outbound webhook URLs can target cloud metadata endpoints (`169.254.169.254`) or loopback services, and exported CSV descriptions can execute formulas in Excel/Sheets. Both registration and dispatch validate resolved IPs with redirects disabled, and `/statement.csv` neutralizes leading `= + - @` characters ([ADR 0007](docs/adr/0007-enterprise-scale-security-and-multi-tenancy.md)).

## Quickstart (< 30s)

```bash
docker compose up --build        # API on http://localhost:8000 (/docs & Ledger Console at /ui)
```

Optional security & throttling environment variables (see `.env.example`):
`AUTH_ENABLED=true`, `BOOTSTRAP_ADMIN_KEY=<secret>`, `RATE_LIMIT_ENABLED=true`,
`RATE_LIMIT_RPM=120`, `RATE_LIMIT_BURST=30`, `OUTBOX_MAX_ATTEMPTS=5`,
`MAX_REQUEST_BODY_BYTES=1048576`, `OUTBOX_POLL_INTERVAL_SECONDS=1.0`, `OUTBOX_BATCH_SIZE=50`.

Background outbox worker and independent reconciliation audit:

```bash
python -m src.worker              # drains pending outbox events (also runs via docker compose)
python scripts/reconcile.py       # verifies 6 core DB invariants (exits 0 when healthy)
```

## API

```bash
# system account = funding source (may go negative); wallets may not
curl -X POST localhost:8000/api/v1/accounts -H 'content-type: application/json' \
  -d '{"name":"treasury","currency":"USD","kind":"SYSTEM"}'
curl -X POST localhost:8000/api/v1/accounts -H 'content-type: application/json' \
  -d '{"name":"alice","currency":"USD"}'

curl -X POST localhost:8000/api/v1/transfers \
  -H 'content-type: application/json' -H 'Idempotency-Key: 7d1f...' \
  -d '{"from_account_id":"<treasury>","to_account_id":"<alice>","amount":10000,"currency":"USD"}'

# multi-leg entry (payment with fee split)
curl -X POST localhost:8000/api/v1/journal-entries \
  -H 'content-type: application/json' -H 'Idempotency-Key: 9a2e...' \
  -d '{"currency":"USD","description":"order #1","lines":[
    {"account_id":"<alice>","direction":"DEBIT","amount":1000},
    {"account_id":"<bob>","direction":"CREDIT","amount":970},
    {"account_id":"<fees>","direction":"CREDIT","amount":30}
  ]}'

# two-phase hold -> partial capture (or /void)
curl -X POST localhost:8000/api/v1/holds \
  -H 'content-type: application/json' -H 'Idempotency-Key: h100...' \
  -d '{"account_id":"<alice>","amount":500,"currency":"USD","expires_in_seconds":3600}'
curl -X POST localhost:8000/api/v1/holds/<hold_id>/capture \
  -H 'content-type: application/json' -H 'Idempotency-Key: c100...' \
  -d '{"to_account_id":"<bob>","amount":350}'

# append-only reversal, checkpoints, statement, reconciliation & metrics
curl -X POST localhost:8000/api/v1/journal-entries/<entry_id>/reverse \
  -H 'Idempotency-Key: c4b0...'
curl -X POST localhost:8000/api/v1/accounts/<alice>/checkpoints
curl "localhost:8000/api/v1/accounts/<alice>/entries?limit=50"
curl localhost:8000/api/v1/ledger/trial-balance
curl localhost:8000/metrics

curl localhost:8000/api/v1/accounts/<alice>   # {"balance": ..., "held_amount": ..., "available_balance": ...}
```

`amount` is an integer in minor units (`10000` = 100.00 USD).

| Endpoint | Description |
|---|---|
| `GET /api/v1/accounts` | List accounts with batched derived balances (`currency`, `kind`, `status`) |
| `POST /api/v1/accounts` | Create account (`WALLET` or `SYSTEM`) |
| `GET /api/v1/accounts/{id}` | Account with derived `balance`, `held_amount`, `available_balance` (supports `?as_of=<ISO-8601>`) |
| `GET /api/v1/accounts/{id}/statement.csv` | RFC 4180 CSV statement export with running balances (`from`, `to`, formula-safe) |
| `PATCH /api/v1/accounts/{id}/status` | Transition account status (`ACTIVE` / `FROZEN` / `CLOSED`, `admin`) |
| `GET /api/v1/accounts/{id}/entries` | Keyset cursor-paginated account statement (`limit`, `cursor`) |
| `POST /api/v1/accounts/{id}/checkpoints` | Append immutable balance checkpoint at latest ledger line |
| `GET /api/v1/accounts/{id}/checkpoints` | List balance checkpoints (newest first) |
| `POST /api/v1/transfers` | Two-leg transfer (requires `Idempotency-Key`) |
| `POST /api/v1/journal-entries` | N-leg balanced journal entry (requires `Idempotency-Key`) |
| `GET /api/v1/journal-entries/{id}` | Journal entry with lines and reversal link |
| `POST /api/v1/journal-entries/{id}/reverse` | Append-only reversal (requires `Idempotency-Key`) |
| `POST /api/v1/holds` | Place hold on available balance (requires `Idempotency-Key`) |
| `GET /api/v1/holds/{id}` | Read hold state |
| `POST /api/v1/holds/{id}/capture` | Full or partial capture into journal entry (requires `Idempotency-Key`) |
| `POST /api/v1/holds/{id}/void` | Release active hold (requires `Idempotency-Key`) |
| `POST /api/v1/fx/conversions` | Atomic 4-leg integer-rate FX conversion (requires `Idempotency-Key`) |
| `GET /api/v1/ledger/trial-balance` | Per-currency reconciliation & active hold totals |
| `GET /api/v1/ledger/reconcile` | Independent 6-invariant database audit including cross-tenant checks (`admin`) |
| `POST /api/v1/ledger/maintenance/prune-idempotency-keys` | Prune aged idempotency records (`admin`) |
| `GET /api/v1/events` | Cursor-paginated transactional outbox events (`status`, `event_type`) |
| `POST /api/v1/events/dispatch` | Drain pending outbox events with `SKIP LOCKED` (`admin`) |
| `POST / GET /api/v1/webhooks` | Register (secret shown once) and list webhook endpoints |
| `DELETE /api/v1/webhooks/{id}` | Deactivate webhook endpoint (`admin`) |
| `POST / GET /api/v1/api-keys` | Issue (raw key shown once) and list scoped API keys (`admin`) |
| `DELETE /api/v1/api-keys/{id}` | Revoke API key (`admin`) |
| `GET /ui` | Interactive Ledger Explorer Web Console (zero external deps) |
| `GET /health` | Liveness + DB check |
| `GET /metrics` | Prometheus text exposition metrics |

## Python SDK

```python
from src.sdk import LedgerClient

async with LedgerClient("http://localhost:8000", api_key="ldgr_...") as sdk:
    usd = await sdk.create_account("alice-usd", "USD")
    eur = await sdk.create_account("alice-eur", "EUR")
    fx = await sdk.convert_fx(usd.id, eur.id, 10_000, rate_numerator=92, rate_denominator=100)
    print(fx.target_amount, (await sdk.get_trial_balance()).balanced)
```

Errors: `401 unauthorized`, `403 forbidden`, `404 account_not_found | entry_not_found | hold_not_found | webhook_not_found | api_key_not_found`,
`409 account_frozen | account_closed | entry_already_reversed | hold_not_active | hold_expired`,
`413 payload_too_large`,
`422 insufficient_funds | invalid_transfer | idempotency_key_reuse`,
`429 rate_limit_exceeded`.

## Tests & Benchmark

The suite needs PostgreSQL. With Docker:

```bash
docker compose --profile test run --rm tests
```

Or locally (Python 3.12+, Postgres with a `ledger_test` database):

```bash
pip install -e ".[dev]"
pytest
ruff check . && mypy
python scripts/benchmark.py --accounts 10 --transfers 200 --concurrency 20
```

`tests/test_concurrency.py` covers 30 concurrent debits at one account (exactly 10 succeed),
20 concurrent requests with one idempotency key (executes once), 60 opposing transfers
(no deadlock, money conserved), 20 concurrent reversals of the same entry (exactly 1 succeeds),
10 reversals racing 10 full-balance spends (no overdraft), 25 concurrent holds against one wallet
(exactly 10 succeed), 10 captures racing 10 voids on one hold (exactly 1 settles), and
5 concurrent `SKIP LOCKED` outbox workers over 10 events (zero duplicate deliveries).

## Security & Supply Chain

See [SECURITY.md](SECURITY.md) for vulnerability reporting and security architecture. CI workflows use least-privilege `permissions`, commit-SHA-pinned GitHub Actions, weekly Dependabot updates, CodeQL analysis, OpenSSF Scorecard, and a reproducible [DevContainer](.devcontainer/devcontainer.json).

## Layout

`src/api` routes, `src/services` business logic, `src/models` schema + DB triggers,
`src/core` config/DB/observability, `alembic/` migrations, `deploy/` K8s + Grafana,
`scripts/` benchmark & reconcile, `docs/adr` decisions.

## Release History

See [CHANGELOG.md](CHANGELOG.md).

## License

MIT
