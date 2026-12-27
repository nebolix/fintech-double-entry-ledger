# ADR 0005: Transactional outbox, scoped API keys, and rate limiting

- Status: Accepted

## Context
Downstream services (notifications, risk engines, billing) need reliable delivery of ledger events
without dual-write bugs. Production deployments also need least-privilege API key authentication
and protection against abusive request bursts while keeping local development frictionless.

## Decision

### 1. Transactional outbox & HMAC-SHA256 webhooks
- Every ledger mutation (`transfer.posted`, `journal_entry.posted`, `entry.reversed`,
  `hold.created`, `hold.captured`, `hold.voided`) writes an `outbox_events` row **inside the same
  database transaction** as the ledger change. Rolled-back operations and idempotent replays never
  emit events.
- `dispatch_pending_events()` claims due `PENDING` events with
  `SELECT ... ORDER BY id ASC LIMIT :batch FOR UPDATE SKIP LOCKED`, so multiple concurrent workers
  can drain the queue without double-delivering or blocking each other.
- Deliveries include `X-Ledger-Event-Id`, `X-Ledger-Event-Type`, and Stripe-style
  `X-Ledger-Signature: t=<unix>,v1=<hmac_sha256>`.
- Failed deliveries retry with capped exponential backoff (`min(300, 2 ** attempts)` seconds) and
  move to `DEAD_LETTER` after `OUTBOX_MAX_ATTEMPTS`.
- Webhook signing secrets are returned **once** at registration time and omitted from list reads.

### 2. Scoped API key authentication (opt-in)
- Controlled by `AUTH_ENABLED` (default `false` for frictionless local dev and existing tests).
- Raw keys (`ldgr_<token>`) are shown **once** on creation and stored solely as SHA-256 digests
  (`api_keys.key_hash`).
- Scopes: `read`, `write`, and `admin` (`admin` implies `read` and `write`).
- Keys are accepted via `X-API-Key` or `Authorization: Bearer <key>`.
- `BOOTSTRAP_ADMIN_KEY` supports initial admin provisioning before database keys exist.
- `/health` and `/metrics` remain unauthenticated for probes and scrapers.

### 3. Token-bucket rate limiting (opt-in)
- Controlled by `RATE_LIMIT_ENABLED`, `RATE_LIMIT_RPM`, and `RATE_LIMIT_BURST`.
- Pure ASGI `RateLimitMiddleware` sits inside `ObservabilityMiddleware` so `429` responses still
  receive `X-Request-ID`, structured JSON logs, and Prometheus metrics.
- Bucket key uses a hashed API key prefix when authenticated, otherwise the client IP.
- Emits `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` on
  `HTTP 429`. `/health` and `/metrics` are exempt.

## Consequences
+ Guaranteed at-least-once event persistence with zero dual-write drift and safe parallel dispatch.
+ Least-privilege access control and burst protection with zero new runtime infrastructure.
- In-memory token buckets are per-process; multi-replica production deployments should move bucket
  state to Redis or enforce limits at the API gateway.
