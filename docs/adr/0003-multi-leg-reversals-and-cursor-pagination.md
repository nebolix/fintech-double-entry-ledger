# ADR 0003: Multi-leg entries, append-only reversals, and cursor pagination

- Status: Accepted

## Context
Simple two-leg transfers cannot represent fee splits or multi-party settlements atomically.
Corrections must never mutate existing ledger rows (ADR 0001). Account statements need stable,
fast pagination as `ledger_lines` grows.

## Decision

### 1. Multi-leg journal entries & per-currency balance trigger
- `POST /api/v1/journal-entries` accepts 2–100 `DEBIT`/`CREDIT` lines in a single currency.
- The service validates at least one debit, at least one credit, and `SUM(debits) == SUM(credits)`.
- Net balance deltas are aggregated **per account** before checking wallet overdrafts, so an entry
  with multiple debits against the same wallet cannot slip past individual checks.
- `ledger_assert_entry_balanced()` checks `SUM(debits) = SUM(credits)` **grouped by `currency`**
  at commit time so a cross-currency entry cannot accidentally balance numerically.
- Idempotency hashes include an operation tag (`"transfer"`, `"journal_entry"`, `"reverse"`),
  preventing key collisions across endpoints.

### 2. Append-only reversals
- Reversals are stored as new `journal_entries` rows referencing `reverses_entry_id`.
- A `CHECK (reverses_entry_id IS NULL OR reverses_entry_id <> id)` constraint blocks self-reversals.
- A partial unique index `uq_journal_entries_reverses_entry_id` (`WHERE reverses_entry_id IS NOT NULL`)
  guarantees at the database level that an entry can be reversed at most once.
- Reversing a reversal is rejected with `422 invalid_transfer`.
- Lock ordering in `reverse_journal_entry`:
  1. Lock the target `journal_entries` row (`FOR UPDATE`).
  2. Verify it has not already been reversed.
  3. Lock all affected `accounts` rows in ascending UUID order (`ORDER BY id FOR UPDATE`), then
     verify no `WALLET` account would go negative after applying the inverted deltas.
  Because regular transfers/entries never lock `journal_entries`, this two-level lock order is
  deadlock-free with concurrent transfers and concurrent reversals.

### 3. Keyset cursor pagination for statements
- `GET /api/v1/accounts/{account_id}/entries` paginates with `cursor` (`line_id`, monotonically
  increasing `BIGINT IDENTITY`) and `limit` (1–200, default 50), ordered newest-first (`id DESC`).
- Backed by the composite index `ix_ledger_lines_account_id_id` (`(account_id, id)`).
- Keyset pagination runs in `O(log N + limit)` regardless of page depth and avoids skipped or
  duplicate rows when new entries are appended during traversal.

## Consequences
+ Atomic fee splits, auditable single-use reversals, and stable statement pagination.
+ All core invariants remain enforced inside PostgreSQL, not only in Python.
- Multi-currency entries inside one API request (FX conversion) are intentionally out of scope
  until explicit FX rate legs are modeled.
