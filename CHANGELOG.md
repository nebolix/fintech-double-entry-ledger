# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.0](https://github.com/nebolix/fintech-double-entry-ledger/compare/v2.0.0...v2.1.0) (2027-01-02)


### Features

* **devx:** add devcontainer and release-please config ([9f901b9](https://github.com/nebolix/fintech-double-entry-ledger/commit/9f901b99a1c5e3da397bc17c24bc6c17db3809e7))


### Documentation

* add Mermaid architecture diagram, social preview, and trade-offs ([48bd347](https://github.com/nebolix/fintech-double-entry-ledger/commit/48bd3476af814c8dc49e865418f3c487fed281c6))

## [2.0.0] - 2026-12-28

### Added
- **Multi-Tenant Isolation & PostgreSQL RLS**: `tenant_id` scoping across all ledger tables, composite `(tenant_id, key)` idempotency primary key, `X-Tenant-ID` header validation (default `"default"` for backwards compatibility), tenant-bound API keys, Alembic migration `0006` with `ENABLE` + `FORCE ROW LEVEL SECURITY` policies, and a 6th cross-tenant reconciliation invariant (ADR 0007).
- **Webhook SSRF Protection & Encryption at Rest**: DNS/IP validation rejecting private, loopback, link-local, multicast, reserved, unspecified, non-global, and IPv4-mapped addresses at both registration and dispatch time (mitigating DNS rebinding), disabled redirects on outbound delivery, and zero-dependency Encrypt-then-MAC (`enc:v1:...`) encryption for `webhook_endpoints.signing_secret` via `WEBHOOK_SECRET_ENCRYPTION_KEY`.
- **Point-in-Time Balances & CSV Statements**: `?as_of=<ISO-8601>` historical balance/hold derivation on `GET /api/v1/accounts/{id}` and RFC 4180 `GET /api/v1/accounts/{id}/statement.csv` export with opening/running balances and OWASP CSV formula-injection neutralization.
- **Multi-Replica Scaling Architecture**: zero-dependency async Redis RESP2 + Lua token-bucket rate limiter (`RATE_LIMIT_BACKEND=redis`) with automatic in-memory fallback, optional `READ_DATABASE_URL` read-replica routing for read-heavy endpoints, `redis:7-alpine` in `docker-compose.yml`, batch checkpoint CLI (`scripts/checkpoint_all.py`), and `docs/sql/partitioning_guide.sql`.
- **OpenTelemetry Tracing, Grafana & Kubernetes**: W3C `traceparent` propagation across HTTP, worker logs, and webhooks; optional async OTLP/HTTP JSON span exporter (`OTEL_EXPORTER_OTLP_ENDPOINT`); `deploy/grafana/ledger-dashboard.json`; and `deploy/k8s/` manifests (API, worker, Service, HPA, reconciliation CronJob).

## [1.0.0] - 2026-12-27

### Added
- **Immutable Double-Entry Ledger Core**: append-only `accounts`, `journal_entries`, `ledger_lines`, and `idempotency_keys` with PostgreSQL triggers blocking `UPDATE`/`DELETE` and enforcing per-`(entry_id, currency)` balance at commit (ADR 0001).
- **Concurrency & Idempotency**: deterministic ascending-UUID `SELECT ... FOR UPDATE` row locking, `40001`/`40P01` retry handling, and operation-scoped `Idempotency-Key` replay/conflict detection (ADR 0002).
- **Multi-Leg Entries, Reversals & Statements**: N-leg balanced journal entries (`POST /api/v1/journal-entries`), append-only single-use reversals (`POST /api/v1/journal-entries/{id}/reverse`), and keyset cursor-paginated account statements (`GET /api/v1/accounts/{id}/entries`) (ADR 0003).
- **Two-Phase Holds, Balance Checkpoints & Observability**: `Hold / Capture / Void` with partial capture and expiration, immutable `balance_checkpoints` (`latest_checkpoint + delta`), per-currency trial balance (`GET /api/v1/ledger/trial-balance`), `X-Request-ID`, JSON access logs, Prometheus `/metrics`, and `scripts/benchmark.py` (ADR 0004).
- **Transactional Outbox, Auth & Rate Limiting**: atomic `outbox_events` with `FOR UPDATE SKIP LOCKED` dispatching and HMAC-SHA256 webhook signing, opt-in SHA-256 hashed scoped API keys (`read`/`write`/`admin`), and opt-in token-bucket rate limiting (ADR 0005).
- **Multi-Currency FX, Account Lifecycle, SDK & Web Console**: atomic 4-leg integer-rate FX conversions (`POST /api/v1/fx/conversions`), `ACTIVE`/`FROZEN`/`CLOSED` account status enforcement, idempotency key pruning, typed async Python SDK (`src/sdk`), and zero-dependency Ledger Explorer UI at `/ui` (ADR 0006).
- **Production Hardening**: pure ASGI security headers & `MAX_REQUEST_BODY_BYTES` (`413`) middleware (`src/core/hardening.py`), graceful outbox background worker (`src/worker.py` + Docker Compose `worker` service), independent 5-invariant reconciliation engine (`GET /api/v1/ledger/reconcile` + `scripts/reconcile.py`), and CI Alembic migration + reconciliation gates.
