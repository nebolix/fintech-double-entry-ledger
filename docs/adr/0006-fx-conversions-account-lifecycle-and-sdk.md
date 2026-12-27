# ADR 0006: Atomic FX conversions, account lifecycle, Python SDK, and Ledger Console

- Status: Accepted

## Context
A production ledger needs multi-currency conversions without floating-point rounding bugs,
operational controls to freeze or close accounts safely, periodic cleanup of expired idempotency
keys, a typed client library for Python consumers, and a lightweight visual console for manual
verification and demos.

## Decision

### 1. Multi-currency atomic FX conversions
- `POST /api/v1/fx/conversions` accepts an integer rational rate (`rate_numerator` /
  `rate_denominator`, both positive integers) and computes
  `target_amount = (source_amount * rate_numerator) // rate_denominator`. No floats are accepted.
- Every conversion posts a **single 4-leg `JournalEntry`**:
  1. `DEBIT` source account (`source_amount`, source currency)
  2. `CREDIT` source clearing `SYSTEM` account (`source_amount`, source currency)
  3. `DEBIT` target clearing `SYSTEM` account (`target_amount`, target currency)
  4. `CREDIT` destination account (`target_amount`, target currency)
- Default clearing accounts (`fx-clearing-<CCY>`, `kind='SYSTEM'`) are resolved or created
  lazily before locking all 4 accounts in ascending UUID order.
- The deferred DB trigger (`ledger_assert_entry_balanced()`) validates balance independently for
  both currencies at commit, and existing `POST /api/v1/journal-entries/{id}/reverse` reverses FX
  conversions atomically.

### 2. Account lifecycle (`ACTIVE` <-> `FROZEN` -> `CLOSED`)
- `accounts.status` is constrained at the database level via `ck_accounts_status`.
- `FROZEN` accounts block outgoing debits and new holds (`409 account_frozen`) while still
  accepting incoming credits (settlements/refunds).
- `CLOSED` requires zero posted balance and zero active holds (`422` otherwise); once closed, an
  account rejects both debits and credits (`409 account_closed`) and cannot be reopened.
- Status transitions emit `account.status_changed` outbox events inside the same transaction.

### 3. Maintenance, typed SDK, and zero-build Explorer UI
- `POST /api/v1/ledger/maintenance/prune-idempotency-keys` (`admin` scope) removes aged
  `idempotency_keys` rows without ever touching immutable ledger tables.
- `src/sdk/LedgerClient` wraps the API with typed Pydantic models, automatic `Idempotency-Key`
  headers, and `LedgerAPIError` using only runtime dependencies (`httpx`, `pydantic`).
- `GET /ui` serves a self-contained HTML/CSS/JS Ledger Console (`src/static/index.html`) with no
  build step or external CDN dependencies. All dynamic DOM updates use `createElement` and
  `textContent` (no `innerHTML` injection).

## Consequences
+ Strict per-currency balance preservation across FX conversions and reversals.
+ Complete operational lifecycle, zero-dependency developer UI, and typed async SDK.
- Integer floor rounding (`//`) truncates sub-unit remainders in favor of the ledger clearing pool;
  callers needing bankers' rounding should supply exact scaled minor-unit rates.
