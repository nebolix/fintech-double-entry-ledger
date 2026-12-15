# ADR 0001: Append-only ledger over a mutable balance column

- Status: Accepted

## Context
A common design stores `accounts.balance` and mutates it on every transfer. That makes the
balance the only source of truth, so any bug, manual fix, or partial failure silently
corrupts money, and there is no audit trail to detect or repair it.

## Decision
- `accounts` has **no balance column**.
- Every transfer writes one immutable `journal_entries` row and two or more `ledger_lines`
  rows (`DEBIT` / `CREDIT`). Balance = `SUM(CREDIT) - SUM(DEBIT)`.
- Invariants are enforced in PostgreSQL, not only in application code:
  - a `BEFORE UPDATE OR DELETE` trigger rejects any mutation of `journal_entries` and `ledger_lines`;
  - a deferred constraint trigger checks `SUM(debits) = SUM(credits)` per entry at COMMIT;
  - `CHECK (amount > 0)`, ISO 4217 currency checks.
- Money is `BIGINT` minor units plus a currency code. No floats or decimals.
- Corrections are made by appending reversing entries.

## Consequences
+ Full audit trail; balances can be re-derived and verified at any time.
+ Impossible to create money through a buggy code path: the database rejects it.
- Balance reads are `O(lines per account)`. Mitigation (future work): periodic immutable
  balance checkpoints plus a delta query, never a mutable counter.
