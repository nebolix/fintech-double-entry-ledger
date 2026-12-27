# ADR 0004: Two-phase holds, balance checkpoints, and observability

- Status: Accepted

## Context
Real payment flows need to reserve funds before final settlement (authorization -> capture/void),
keep balance derivation fast as `ledger_lines` grows (ADR 0001), verify global invariants across
currencies, and expose request-scoped diagnostics and Prometheus metrics without heavy external
dependencies.

## Decision

### 1. Two-phase holds (`ACTIVE` -> `CAPTURED` | `VOIDED`)
- Holds live in the `holds` table and never write `ledger_lines` until captured.
- `GET /api/v1/accounts/{id}` preserves `balance` (posted balance) and exposes `held_amount` and
  `available_balance = balance - held_amount`.
- `_lock_accounts_and_validate()` enforces `available_balance + delta >= 0` for all `WALLET`
  debits, multi-leg entries, reversals, and new holds.
- Expired holds (`expires_at <= now()`) stop reducing `available_balance` immediately and return
  `409 hold_expired` on capture attempts.
- **Lock hierarchy:** mutations targeting an existing record (`journal_entries` on reversal,
  `holds` on capture/void) always acquire that row lock **first**, then lock involved `accounts`
  in ascending UUID order (`ORDER BY id FOR UPDATE`). Normal transfers/entries/holds never lock
  `journal_entries` or `holds` rows first, keeping the lock graph acyclic and deadlock-free.
- Partial capture settles the requested `amount <= hold.amount` into a new balanced
  `JournalEntry` (`capture_entry_id`) and releases any uncaptured remainder.

### 2. Append-only balance checkpoints
- `balance_checkpoints` stores `(account_id, through_line_id, balance)` protected by the existing
  `ledger_forbid_mutation()` trigger (`BEFORE UPDATE OR DELETE`).
- Creating a checkpoint locks the `accounts` row, reads the latest `ledger_lines.id` and derived
  balance, and inserts an immutable snapshot (returning `200` with the existing row if already
  checkpointed at that line).
- `get_balances()` derives each account's balance as
  `latest_checkpoint.balance + SUM(delta lines where id > through_line_id)` using the composite
  index `ix_ledger_lines_account_id_id`.
- `get_full_scan_balance()` remains available for independent reconciliation tests.

### 3. Trial balance reconciliation & observability
- `GET /api/v1/ledger/trial-balance` aggregates `total_debits`, `total_credits`, `imbalance`,
  `line_count`, `entry_count`, and active non-expired `active_holds_total` per ISO 4217 currency.
- A pure ASGI `ObservabilityMiddleware` generates/echoes `X-Request-ID`, logs one structured JSON
  access line per request, and records Prometheus metrics using FastAPI's route template path to
  keep label cardinality bounded.
- `GET /metrics` exposes `ledger_http_requests_total`, `ledger_http_request_duration_seconds`, and
  `ledger_operations_total` in Prometheus text format (`0.0.4`) with zero extra dependencies.

## Consequences
+ Complete authorization/settlement lifecycle with atomic capture and zero double-spending.
+ Bounded balance-read latency with immutable checkpoints instead of mutable counters.
+ Built-in audit reconciliation, correlation IDs, JSON logs, and Prometheus metrics out of the box.
- Holds do not support multiple sequential partial captures on a single hold; remaining funds are
  released upon capture.
