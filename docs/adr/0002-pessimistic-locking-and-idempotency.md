# ADR 0002: Pessimistic locking and idempotency

- Status: Accepted

## Context
Concurrent transfers must never overdraft an account or double-execute, and clients retry
on timeouts.

## Decision
### Locking
Each transfer runs in a single transaction that first executes
`SELECT ... FROM accounts WHERE id IN (...) ORDER BY id FOR UPDATE`.
- Locks are taken in ascending account-id order, so `A -> B` and `B -> A` cannot deadlock.
- The balance check and the line inserts happen while the source row is locked, so two
  debits of the same account are serialized.

### Isolation level
Default is `READ COMMITTED`, **not** `SERIALIZABLE`, deliberately. Under
`REPEATABLE READ`/`SERIALIZABLE` the snapshot is taken at the first statement. A transaction
that waited on `FOR UPDATE` would then compute the balance from a stale snapshot, because the
account row itself is never modified by a transfer (only locked). Under `READ COMMITTED` each
statement sees everything committed by the transaction that just released the lock, which is
exactly what the balance check needs.
`DB_ISOLATION_LEVEL=SERIALIZABLE` is supported as defense in depth: the service retries on
SQLSTATE `40001` (serialization failure) and `40P01` (deadlock).

### Idempotency
`POST /api/v1/transfers` requires an `Idempotency-Key` header.
1. In the same transaction we `INSERT ... ON CONFLICT DO NOTHING` into `idempotency_keys`
   with the SHA-256 of the canonical payload. A concurrent request with the same key blocks
   on the unique index until the first one commits or rolls back.
2. If the row already existed: same hash returns the stored response (`200`,
   `Idempotent-Replayed: true`); different hash returns `422 idempotency_key_reuse`.
3. The response is stored in the same transaction as the ledger lines, so a key can never be
   recorded without its transfer (or vice versa).
Failed business validations (e.g. insufficient funds) roll back the key too, so the client may
retry the same key after funding the account.

## Consequences
+ Deterministic, deadlock-free, overdraft-proof under high concurrency (see `tests/test_concurrency.py`).
- Hot accounts serialize their writes; throughput per account is bounded by commit latency.
