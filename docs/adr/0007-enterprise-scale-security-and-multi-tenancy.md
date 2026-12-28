# ADR 0007: Enterprise Scale, Webhook Security, Observability, and Multi-Tenancy

- **Status:** Accepted
- **Date:** 2026-12-28

## Context

`v1.0.0` established an immutable double-entry ledger with pessimistic locking, idempotency keys,
reversals, two-phase holds, balance checkpoints, transactional outbox delivery, FX conversions,
scoped API keys, and an independent reconciliation CLI. Operating this system at Stripe/Revolut
scale introduces five additional requirements:

1. Outbound webhook endpoints must not enable SSRF against internal metadata services or leak
   signing secrets if the database is dumped.
2. Compliance and audit workflows require exact point-in-time balances (`?as_of=`) and
   spreadsheet-safe CSV statement exports with running balances.
3. Horizontal scaling requires distributed rate limiting, read-replica routing for heavy reporting
   queries, batch checkpoint maintenance, and a clear time-partitioning path for `ledger_lines`.
4. Distributed systems need W3C `traceparent` propagation, OTLP export, dashboards, and Kubernetes
   deployment manifests.
5. B2B SaaS deployments need strict multi-tenant isolation enforced both in application queries and
   directly inside PostgreSQL via Row-Level Security (RLS).

## Decisions

### 1. Webhook SSRF Defense & Encrypt-then-MAC Secret Storage
- Every webhook URL is validated in `src/core/ssrf.py` (scheme, no embedded credentials, blocked
  hostnames, DNS resolution checking every returned IP including IPv4-mapped IPv6 against
  private/loopback/link-local/multicast/reserved/unspecified/non-global ranges) at **both**
  registration time and dispatch time to mitigate DNS rebinding.
- `_default_sender` disables HTTP redirects (`follow_redirects=False`).
- When `WEBHOOK_SECRET_ENCRYPTION_KEY` is configured, `src/core/crypto.py` encrypts
  `webhook_endpoints.signing_secret` at rest with zero extra dependencies using Encrypt-then-MAC
  (`enc:v1:<nonce>.<ciphertext>.<tag>` with domain-separated HMAC-SHA256 subkeys and
  constant-time tag verification). Plaintext legacy rows remain readable when unset.

### 2. Point-in-Time Historical Balances & Safe CSV Export
- `GET /api/v1/accounts/{id}?as_of=<ISO-8601>` derives exact historical `balance` from
  `ledger_lines` joined with `journal_entries` where `created_at <= as_of`, and `held_amount` from
  holds active and unexpired at `as_of`.
- `GET /api/v1/accounts/{id}/statement.csv` computes opening balance prior to `from`, streams
  chronological rows with exact running balances, and neutralizes CSV formula injection by
  prefixing `'` to text cells starting with `=`, `+`, `-`, `@`, `\t`, or `\r`.

### 3. Multi-Replica Scaling Architecture
- `src/core/database.py` exposes an optional `read_engine` / `get_read_session()` backed by
  `READ_DATABASE_URL` (defaulting to the primary engine) for read-heavy reporting routes.
- `src/core/redis_rate_limit.py` implements a minimal zero-dependency async RESP2 client running
  an atomic Lua token-bucket script when `RATE_LIMIT_BACKEND=redis`, gracefully falling back to
  in-memory throttling (with a Prometheus fallback counter) if Redis is unreachable.
- `scripts/checkpoint_all.py` batches checkpoint creation for accounts exceeding a threshold, and
  `docs/sql/partitioning_guide.sql` documents the zero-downtime range-partitioning cutover for
  billion-row `ledger_lines` tables without breaking Alembic `0001 -> 0006`.

### 4. W3C Tracing, OTLP/HTTP JSON Export, Grafana & Kubernetes
- `src/core/tracing.py` parses/generates W3C `traceparent` headers, binds `trace_id`/`span_id`
  `ContextVar`s across HTTP and worker JSON logs, propagates `traceparent` into webhook headers,
  and optionally posts OTLP/HTTP JSON spans asynchronously when `OTEL_EXPORTER_OTLP_ENDPOINT` is
  set.
- `deploy/grafana/ledger-dashboard.json` and `deploy/k8s/` provide production-ready observability
  and deployment templates (API, worker, HPA, and scheduled reconciliation CronJob).

### 5. Multi-Tenant Isolation & PostgreSQL Row-Level Security
- Migration `0006` adds `tenant_id` (`server_default='default'`) across all 9 tables, switches
  `idempotency_keys` to composite primary key `(tenant_id, key)`, widens
  `webhook_endpoints.signing_secret` to `VARCHAR(512)`, and enables `ENABLE` + `FORCE ROW LEVEL
  SECURITY` policies scoped to `COALESCE(NULLIF(current_setting('app.tenant_id', true), ''), 'default')`.
- `TenantMiddleware` validates `X-Tenant-ID` (`^[a-z0-9][a-z0-9_-]{0,63}$`, defaulting to
  `"default"` for backwards compatibility). Under `AUTH_ENABLED=true`, API keys are strictly bound
  to their `tenant_id`.
- Every DB transaction calls `SELECT set_config('app.tenant_id', :tid, true)` (asyncpg-safe), and
  all service queries also explicitly filter by `tenant_id` for defense in depth (since PostgreSQL
  superusers bypass RLS). Reconciliation adds a 6th check verifying zero cross-tenant line/entry/
  account mismatches.

## Consequences
- Zero new third-party Python dependencies are required.
- All `v1.0.0` API contracts and the existing 47 tests remain 100% backwards-compatible on the
  `"default"` tenant.
- Production deployments should connect with a non-superuser PostgreSQL application role so
  `FORCE ROW LEVEL SECURITY` provides hard database-level tenant isolation in addition to
  application-layer scoping.
