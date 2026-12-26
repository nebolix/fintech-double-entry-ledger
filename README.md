# Double-Entry FinTech Ledger API

[![CI](https://github.com/nebolix/fintech-double-entry-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/nebolix/fintech-double-entry-ledger/actions)

A production-grade double-entry ledger built with **FastAPI, SQLAlchemy 2.0 (async), PostgreSQL 16, Alembic**.

## Guarantees

| Rule | How |
|---|---|
| Immutable, append-only ledger | No `balance` column; balance = `SUM(credits) - SUM(debits)`. DB triggers reject `UPDATE`/`DELETE` on ledger tables. |
| Double entry | Deferred constraint trigger enforces `SUM(debits) = SUM(credits)` per entry at commit. |
| No overdraft / no deadlock | `SELECT ... FOR UPDATE` on accounts ordered by id; balance check under lock; retries on `40001`/`40P01`. |
| Idempotent transfers | Mandatory `Idempotency-Key`; replay returns the original response, different payload returns `422`. |
| No float bugs | `BIGINT` minor units + ISO 4217 currency code. |

Design rationale: [ADR 0001](docs/adr/0001-append-only-ledger-over-mutable-balance.md),
[ADR 0002](docs/adr/0002-pessimistic-locking-and-idempotency.md).

## Run

```bash
docker compose up --build        # API on http://localhost:8000 (docs at /docs)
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

curl localhost:8000/api/v1/accounts/<alice>   # {"balance": 10000, ...}
```

`amount` is an integer in minor units (`10000` = 100.00 USD).

| Endpoint | Description |
|---|---|
| `POST /api/v1/accounts` | Create account (`WALLET` or `SYSTEM`) |
| `GET /api/v1/accounts/{id}` | Account with derived balance |
| `POST /api/v1/transfers` | Transfer (requires `Idempotency-Key`) |
| `GET /health` | Liveness + DB check |

Errors: `404 account_not_found`, `422 insufficient_funds | invalid_transfer | idempotency_key_reuse`.

## Tests

The suite needs PostgreSQL. With Docker:

```bash
docker compose --profile test run --rm tests
```

Or locally (Python 3.12+, Postgres with a `ledger_test` database):

```bash
pip install -e ".[dev]"
pytest
ruff check . && mypy
```

`tests/test_concurrency.py` fires 30 concurrent debits at one account (exactly 10 may succeed),
20 concurrent requests with one idempotency key (executes once), and 60 opposing transfers
(no deadlock, money conserved).

## Layout

`src/api` routes, `src/services` business logic, `src/models` schema + DB triggers,
`alembic/` migrations, `docs/adr` decisions.

## License

MIT
