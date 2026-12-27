# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-27

### Added
- **Immutable Double-Entry Ledger Core**: append-only `accounts`, `journal_entries`, `ledger_lines`, and `idempotency_keys` with PostgreSQL triggers blocking `UPDATE`/`DELETE` and enforcing per-`(entry_id, currency)` balance at commit (ADR 0001).
- **Concurrency & Idempotency**: deterministic ascending-UUID `SELECT ... FOR UPDATE` row locking, `40001`/`40P01` retry handling, and operation-scoped `Idempotency-Key` replay/conflict detection (ADR 0002).
- **Multi-Leg Entries, Reversals & Statements**: N-leg balanced journal entries (`POST /api/v1/journal-entries`), append-only single-use reversals (`POST /api/v1/journal-entries/{id}/reverse`), and keyset cursor-paginated account statements (`GET /api/v1/accounts/{id}/entries`) (ADR 0003).
- **Two-Phase Holds, Balance Checkpoints & Observability**: `Hold / Capture / Void` with partial capture and expiration, immutable `balance_checkpoints` (`latest_checkpoint + delta`), per-currency trial balance (`GET /api/v1/ledger/trial-balance`), `X-Request-ID`, JSON access logs, Prometheus `/metrics`, and `scripts/benchmark.py` (ADR 0004).
- **Transactional Outbox, Auth & Rate Limiting**: atomic `outbox_events` with `FOR UPDATE SKIP LOCKED` dispatching and HMAC-SHA256 webhook signing, opt-in SHA-256 hashed scoped API keys (`read`/`write`/`admin`), and opt-in token-bucket rate limiting (ADR 0005).
- **Multi-Currency FX, Account Lifecycle, SDK & Web Console**: atomic 4-leg integer-rate FX conversions (`POST /api/v1/fx/conversions`), `ACTIVE`/`FROZEN`/`CLOSED` account status enforcement, idempotency key pruning, typed async Python SDK (`src/sdk`), and zero-dependency Ledger Explorer UI at `/ui` (ADR 0006).
- **Production Hardening**: pure ASGI security headers & `MAX_REQUEST_BODY_BYTES` (`413`) middleware (`src/core/hardening.py`), graceful outbox background worker (`src/worker.py` + Docker Compose `worker` service), independent 5-invariant reconciliation engine (`GET /api/v1/ledger/reconcile` + `scripts/reconcile.py`), and CI Alembic migration + reconciliation gates.
