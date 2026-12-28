import csv
import hashlib
import io
import json
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, delete, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.errors import (
    AccountClosed,
    AccountFrozen,
    AccountNotFound,
    EntryAlreadyReversed,
    EntryNotFound,
    HoldExpired,
    HoldNotActive,
    HoldNotFound,
    IdempotencyKeyReuse,
    InsufficientFunds,
    InvalidTransfer,
    LedgerError,
)
from src.core.observability import metrics
from src.core.tenancy import get_current_tenant_id, set_session_tenant
from src.models.ledger import (
    Account,
    AccountKind,
    AccountStatus,
    BalanceCheckpoint,
    Direction,
    Hold,
    HoldStatus,
    IdempotencyKey,
    JournalEntry,
    LedgerLine,
)
from src.schemas.ledger import (
    AccountBalance,
    AccountCreate,
    AccountEntriesPage,
    AccountEntryItem,
    AccountRead,
    BalanceCheckpointRead,
    CurrencyTrialBalance,
    FxConversionCreate,
    FxConversionRead,
    HoldCaptureCreate,
    HoldCreate,
    HoldRead,
    JournalEntryCreate,
    JournalEntryRead,
    LedgerLineRead,
    PruneIdempotencyResult,
    TransferCreate,
    TransferRead,
    TrialBalanceRead,
)
from src.services.outbox_service import enqueue_event

RETRYABLE_SQLSTATES = {"40001", "40P01"}  # serialization_failure, deadlock_detected
UNIQUE_VIOLATION_SQLSTATE = "23505"

__all__ = [
    "AccountClosed",
    "AccountFrozen",
    "AccountNotFound",
    "EntryAlreadyReversed",
    "EntryNotFound",
    "HoldExpired",
    "HoldNotActive",
    "HoldNotFound",
    "IdempotencyKeyReuse",
    "InsufficientFunds",
    "InvalidTransfer",
    "LedgerError",
]


def _sqlstate(exc: BaseException) -> str | None:
    for candidate in (getattr(exc, "orig", None), getattr(exc, "__cause__", None)):
        state = getattr(candidate, "sqlstate", None) or getattr(candidate, "pgcode", None)
        if state:
            return str(state)
        cause = getattr(candidate, "__cause__", None)
        state = getattr(cause, "sqlstate", None)
        if state:
            return str(state)
    return None


def _request_hash(op: str, payload: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"op": op, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


async def _with_retries[T](
    session: AsyncSession,
    fn: Callable[[], Awaitable[T]],
) -> T:
    attempts = get_settings().max_transaction_retries
    for attempt in range(1, attempts + 1):
        try:
            async with session.begin():
                await set_session_tenant(session)
                return await fn()
        except DBAPIError as exc:
            if _sqlstate(exc) in RETRYABLE_SQLSTATES and attempt < attempts:
                continue
            raise
    raise RuntimeError("unreachable")  # pragma: no cover


async def _run_observed[T](
    operation: str,
    session: AsyncSession,
    fn: Callable[[], Awaitable[T]],
) -> T:
    try:
        result = await _with_retries(session, fn)
    except Exception:
        metrics.inc_operation(operation, "error")
        raise
    metrics.inc_operation(operation, "ok")
    return result


async def _claim_or_replay(
    session: AsyncSession,
    idempotency_key: str,
    request_hash: str,
) -> dict[str, Any] | None:
    """Claim an idempotency key or return the previously stored response body.

    A concurrent request with the same (tenant_id, key) blocks on the primary key
    until the first transaction commits or rolls back, then sees the stored row.
    """
    tid = get_current_tenant_id()
    inserted = await session.execute(
        pg_insert(IdempotencyKey)
        .values(tenant_id=tid, key=idempotency_key, request_hash=request_hash)
        .on_conflict_do_nothing(index_elements=[IdempotencyKey.tenant_id, IdempotencyKey.key])
        .returning(IdempotencyKey.key)
    )
    if inserted.scalar_one_or_none() is None:
        stored = (
            await session.execute(
                select(IdempotencyKey).where(
                    IdempotencyKey.tenant_id == tid,
                    IdempotencyKey.key == idempotency_key,
                )
            )
        ).scalar_one()
        if stored.request_hash != request_hash:
            raise IdempotencyKeyReuse("Idempotency-Key was already used with a different payload")
        assert stored.response_body is not None
        return stored.response_body
    return None


async def _store_idempotency_response(
    session: AsyncSession,
    idempotency_key: str,
    body: dict[str, Any],
) -> None:
    tid = get_current_tenant_id()
    key_row = (
        await session.execute(
            select(IdempotencyKey).where(
                IdempotencyKey.tenant_id == tid,
                IdempotencyKey.key == idempotency_key,
            )
        )
    ).scalar_one()
    key_row.response_body = body


async def create_account(session: AsyncSession, data: AccountCreate) -> Account:
    tid = await set_session_tenant(session)
    account = Account(tenant_id=tid, name=data.name, currency=data.currency, kind=data.kind)
    session.add(account)
    await session.commit()
    await session.refresh(account)
    return account


async def get_balances(session: AsyncSession, account_ids: list[uuid.UUID]) -> dict[uuid.UUID, int]:
    """Derive balances from latest immutable checkpoint plus newer ledger lines."""
    if not account_ids:
        return {}
    tid = await set_session_tenant(session)
    unique_ids = list(set(account_ids))
    latest_cp = (
        select(
            BalanceCheckpoint.account_id.label("account_id"),
            BalanceCheckpoint.through_line_id.label("through_line_id"),
            BalanceCheckpoint.balance.label("balance"),
        )
        .where(
            BalanceCheckpoint.tenant_id == tid,
            BalanceCheckpoint.account_id.in_(unique_ids),
        )
        .distinct(BalanceCheckpoint.account_id)
        .order_by(BalanceCheckpoint.account_id, BalanceCheckpoint.through_line_id.desc())
        .cte("latest_cp")
    )
    balances = {account_id: 0 for account_id in unique_ids}
    for acc_id, _through_line_id, cp_balance in (await session.execute(select(latest_cp))).all():
        balances[acc_id] = int(cp_balance)

    signed = case(
        (LedgerLine.direction == Direction.CREDIT.value, LedgerLine.amount),
        else_=-LedgerLine.amount,
    )
    delta_stmt = (
        select(LedgerLine.account_id, func.coalesce(func.sum(signed), 0))
        .outerjoin(latest_cp, LedgerLine.account_id == latest_cp.c.account_id)
        .where(
            LedgerLine.tenant_id == tid,
            LedgerLine.account_id.in_(unique_ids),
            LedgerLine.id > func.coalesce(latest_cp.c.through_line_id, 0),
        )
        .group_by(LedgerLine.account_id)
    )
    for acc_id, delta in (await session.execute(delta_stmt)).all():
        balances[acc_id] += int(delta)
    return balances


async def get_balance(session: AsyncSession, account_id: uuid.UUID) -> int:
    """Balance is always derived from the immutable ledger (checkpoint + delta)."""
    return (await get_balances(session, [account_id]))[account_id]


async def get_balance_as_of(
    session: AsyncSession,
    account_id: uuid.UUID,
    as_of: datetime,
) -> int:
    """Derive point-in-time historical balance for entries created at or before ``as_of``."""
    tid = await set_session_tenant(session)
    signed = case(
        (LedgerLine.direction == Direction.CREDIT.value, LedgerLine.amount),
        else_=-LedgerLine.amount,
    )
    result = await session.execute(
        select(func.coalesce(func.sum(signed), 0))
        .join(JournalEntry, LedgerLine.entry_id == JournalEntry.id)
        .where(
            LedgerLine.tenant_id == tid,
            LedgerLine.account_id == account_id,
            JournalEntry.created_at <= as_of,
        )
    )
    return int(result.scalar_one())


async def get_full_scan_balance(session: AsyncSession, account_id: uuid.UUID) -> int:
    """Full-scan balance derivation ignoring checkpoints (used for reconciliation)."""
    tid = await set_session_tenant(session)
    signed = case(
        (LedgerLine.direction == Direction.CREDIT.value, LedgerLine.amount),
        else_=-LedgerLine.amount,
    )
    result = await session.execute(
        select(func.coalesce(func.sum(signed), 0)).where(
            LedgerLine.tenant_id == tid,
            LedgerLine.account_id == account_id,
        )
    )
    return int(result.scalar_one())


async def get_held_amounts(
    session: AsyncSession,
    account_ids: list[uuid.UUID],
    *,
    exclude_hold_id: uuid.UUID | None = None,
) -> dict[uuid.UUID, int]:
    """Sum active, non-expired hold amounts per account."""
    if not account_ids:
        return {}
    tid = await set_session_tenant(session)
    unique_ids = list(set(account_ids))
    conditions = [
        Hold.tenant_id == tid,
        Hold.account_id.in_(unique_ids),
        Hold.status == HoldStatus.ACTIVE.value,
        or_(Hold.expires_at.is_(None), Hold.expires_at > func.now()),
    ]
    if exclude_hold_id is not None:
        conditions.append(Hold.id != exclude_hold_id)
    rows = (
        await session.execute(
            select(Hold.account_id, func.coalesce(func.sum(Hold.amount), 0))
            .where(*conditions)
            .group_by(Hold.account_id)
        )
    ).all()
    held = {account_id: 0 for account_id in unique_ids}
    for acc_id, total in rows:
        held[acc_id] = int(total)
    return held


async def get_held_amount(session: AsyncSession, account_id: uuid.UUID) -> int:
    return (await get_held_amounts(session, [account_id]))[account_id]


async def get_held_amount_as_of(
    session: AsyncSession,
    account_id: uuid.UUID,
    as_of: datetime,
) -> int:
    """Sum holds that were active and unexpired at ``as_of``."""
    tid = await set_session_tenant(session)
    result = await session.execute(
        select(func.coalesce(func.sum(Hold.amount), 0)).where(
            Hold.tenant_id == tid,
            Hold.account_id == account_id,
            Hold.created_at <= as_of,
            or_(Hold.settled_at.is_(None), Hold.settled_at > as_of),
            or_(Hold.expires_at.is_(None), Hold.expires_at > as_of),
        )
    )
    return int(result.scalar_one())


async def get_account(session: AsyncSession, account_id: uuid.UUID) -> Account:
    tid = await set_session_tenant(session)
    account = (
        await session.execute(
            select(Account).where(Account.id == account_id, Account.tenant_id == tid)
        )
    ).scalar_one_or_none()
    if account is None:
        raise AccountNotFound(f"account {account_id} not found")
    return account


async def ledger_totals(session: AsyncSession) -> tuple[int, int]:
    """Global (total_debits, total_credits) for the current tenant. Must always be equal."""
    tid = await set_session_tenant(session)
    result = await session.execute(
        select(
            func.coalesce(
                func.sum(LedgerLine.amount).filter(LedgerLine.direction == Direction.DEBIT.value),
                0,
            ),
            func.coalesce(
                func.sum(LedgerLine.amount).filter(LedgerLine.direction == Direction.CREDIT.value),
                0,
            ),
        ).where(LedgerLine.tenant_id == tid)
    )
    debits, credits = result.one()
    return int(debits), int(credits)


async def _lock_accounts_and_validate(
    session: AsyncSession,
    account_ids: list[uuid.UUID],
    expected_currency: str | None,
    net_deltas: dict[uuid.UUID, int],
    *,
    exclude_hold_id: uuid.UUID | None = None,
) -> dict[uuid.UUID, Account]:
    """Lock accounts in ascending UUID order and enforce currency & available-balance invariants."""
    tid = get_current_tenant_id()
    ids = sorted(set(account_ids))
    locked = (
        (
            await session.execute(
                select(Account)
                .where(Account.tenant_id == tid, Account.id.in_(ids))
                .order_by(Account.id)
                .with_for_update()
            )
        )
        .scalars()
        .all()
    )
    accounts = {a.id: a for a in locked}
    for account_id in ids:
        if account_id not in accounts:
            raise AccountNotFound(f"account {account_id} not found")

    if expected_currency is not None:
        for account_id in ids:
            if accounts[account_id].currency != expected_currency:
                raise InvalidTransfer("currency mismatch between accounts and transfer")

    for account_id in ids:
        acct = accounts[account_id]
        if acct.status == AccountStatus.CLOSED.value:
            raise AccountClosed(f"account {account_id} is closed")
        if acct.status == AccountStatus.FROZEN.value and net_deltas.get(account_id, 0) < 0:
            raise AccountFrozen(f"account {account_id} is frozen for debits")

    # Rows are locked, so no concurrent debit or hold can interleave between check and insert.
    wallets_to_check = [
        account_id
        for account_id in ids
        if accounts[account_id].kind != AccountKind.SYSTEM.value
        and net_deltas.get(account_id, 0) < 0
    ]
    if wallets_to_check:
        balances = await get_balances(session, wallets_to_check)
        held = await get_held_amounts(session, wallets_to_check, exclude_hold_id=exclude_hold_id)
        for account_id in wallets_to_check:
            delta = net_deltas[account_id]
            available = balances[account_id] - held[account_id]
            if available + delta < 0:
                raise InsufficientFunds(
                    f"available balance {available} is less than amount {-delta}"
                )

    return accounts


async def create_transfer(
    session: AsyncSession, idempotency_key: str, data: TransferCreate
) -> tuple[TransferRead, bool]:
    """Execute (or replay) a transfer. Returns (response, replayed)."""

    async def _op() -> tuple[TransferRead, bool]:
        return await _transfer_once(session, idempotency_key, data)

    return await _run_observed("transfer", session, _op)


async def _transfer_once(
    session: AsyncSession, idempotency_key: str, data: TransferCreate
) -> tuple[TransferRead, bool]:
    req_hash = _request_hash("transfer", data.model_dump(mode="json"))
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return TransferRead.model_validate(cached), True

    if data.from_account_id == data.to_account_id:
        raise InvalidTransfer("source and destination accounts must differ")

    net_deltas = {
        data.from_account_id: -data.amount,
        data.to_account_id: data.amount,
    }
    accounts = await _lock_accounts_and_validate(
        session,
        list(net_deltas.keys()),
        data.currency,
        net_deltas,
    )
    source = accounts[data.from_account_id]
    destination = accounts[data.to_account_id]

    tid = get_current_tenant_id()
    entry = JournalEntry(tenant_id=tid, description=data.description)
    session.add(entry)
    await session.flush()
    session.add_all(
        [
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=source.id,
                direction=Direction.DEBIT.value,
                amount=data.amount,
                currency=data.currency,
            ),
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=destination.id,
                direction=Direction.CREDIT.value,
                amount=data.amount,
                currency=data.currency,
            ),
        ]
    )
    await session.flush()
    await session.refresh(entry)

    response = TransferRead(
        entry_id=entry.id,
        from_account_id=source.id,
        to_account_id=destination.id,
        amount=data.amount,
        currency=data.currency,
        description=data.description,
        created_at=entry.created_at,
    )
    payload = response.model_dump(mode="json")
    enqueue_event(session, "transfer.posted", entry.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


def _build_entry_read(
    entry: JournalEntry,
    lines: list[LedgerLine],
    reversed_by_entry_id: uuid.UUID | None = None,
) -> JournalEntryRead:
    return JournalEntryRead(
        id=entry.id,
        description=entry.description,
        reverses_entry_id=entry.reverses_entry_id,
        reversed_by_entry_id=reversed_by_entry_id,
        created_at=entry.created_at,
        lines=[LedgerLineRead.model_validate(line) for line in lines],
    )


async def create_journal_entry(
    session: AsyncSession,
    idempotency_key: str,
    data: JournalEntryCreate,
) -> tuple[JournalEntryRead, bool]:
    """Execute (or replay) an N-leg balanced journal entry. Returns (response, replayed)."""

    async def _op() -> tuple[JournalEntryRead, bool]:
        return await _journal_entry_once(session, idempotency_key, data)

    return await _run_observed("journal_entry", session, _op)


async def _journal_entry_once(
    session: AsyncSession,
    idempotency_key: str,
    data: JournalEntryCreate,
) -> tuple[JournalEntryRead, bool]:
    req_hash = _request_hash("journal_entry", data.model_dump(mode="json"))
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return JournalEntryRead.model_validate(cached), True

    debit_total = 0
    credit_total = 0
    has_debit = False
    has_credit = False
    net_deltas: dict[uuid.UUID, int] = defaultdict(int)
    for line in data.lines:
        if line.direction == Direction.DEBIT:
            debit_total += line.amount
            has_debit = True
            net_deltas[line.account_id] -= line.amount
        else:
            credit_total += line.amount
            has_credit = True
            net_deltas[line.account_id] += line.amount

    if not (has_debit and has_credit) or debit_total != credit_total:
        raise InvalidTransfer("journal entry must contain both debits and credits and balance")

    await _lock_accounts_and_validate(
        session,
        list(net_deltas.keys()),
        data.currency,
        dict(net_deltas),
    )

    tid = get_current_tenant_id()
    entry = JournalEntry(tenant_id=tid, description=data.description)
    session.add(entry)
    await session.flush()
    db_lines = [
        LedgerLine(
            tenant_id=tid,
            entry_id=entry.id,
            account_id=line.account_id,
            direction=line.direction.value,
            amount=line.amount,
            currency=data.currency,
        )
        for line in data.lines
    ]
    session.add_all(db_lines)
    await session.flush()
    await session.refresh(entry)
    for db_line in db_lines:
        await session.refresh(db_line)

    response = _build_entry_read(entry, db_lines)
    payload = response.model_dump(mode="json")
    enqueue_event(session, "journal_entry.posted", entry.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


async def get_journal_entry(session: AsyncSession, entry_id: uuid.UUID) -> JournalEntryRead:
    tid = await set_session_tenant(session)
    entry = (
        await session.execute(
            select(JournalEntry).where(JournalEntry.id == entry_id, JournalEntry.tenant_id == tid)
        )
    ).scalar_one_or_none()
    if entry is None:
        raise EntryNotFound(f"journal entry {entry_id} not found")
    lines = list(
        (
            await session.execute(
                select(LedgerLine)
                .where(LedgerLine.tenant_id == tid, LedgerLine.entry_id == entry_id)
                .order_by(LedgerLine.id.asc())
            )
        )
        .scalars()
        .all()
    )
    reversed_by = (
        await session.execute(
            select(JournalEntry.id).where(
                JournalEntry.tenant_id == tid,
                JournalEntry.reverses_entry_id == entry_id,
            )
        )
    ).scalar_one_or_none()
    return _build_entry_read(entry, lines, reversed_by_entry_id=reversed_by)


async def reverse_journal_entry(
    session: AsyncSession,
    idempotency_key: str,
    entry_id: uuid.UUID,
    description: str | None = None,
) -> tuple[JournalEntryRead, bool]:
    """Append an inverse journal entry reversing ``entry_id``. Returns (response, replayed)."""

    async def _op() -> tuple[JournalEntryRead, bool]:
        return await _reverse_once(session, idempotency_key, entry_id, description)

    return await _run_observed("reverse", session, _op)


async def _reverse_once(
    session: AsyncSession,
    idempotency_key: str,
    entry_id: uuid.UUID,
    description: str | None,
) -> tuple[JournalEntryRead, bool]:
    req_hash = _request_hash(
        "reverse",
        {"entry_id": str(entry_id), "description": description},
    )
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return JournalEntryRead.model_validate(cached), True

    tid = get_current_tenant_id()
    # Lock target journal_entry FIRST, then accounts in ascending UUID order.
    # Normal transfers/entries never lock journal_entries, so this order is deadlock-free.
    target = (
        await session.execute(
            select(JournalEntry)
            .where(JournalEntry.id == entry_id, JournalEntry.tenant_id == tid)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if target is None:
        raise EntryNotFound(f"journal entry {entry_id} not found")
    if target.reverses_entry_id is not None:
        raise InvalidTransfer("cannot reverse a reversal entry")

    existing_reversal = (
        await session.execute(
            select(JournalEntry.id).where(
                JournalEntry.tenant_id == tid,
                JournalEntry.reverses_entry_id == entry_id,
            )
        )
    ).scalar_one_or_none()
    if existing_reversal is not None:
        raise EntryAlreadyReversed(f"journal entry {entry_id} was already reversed")

    original_lines = list(
        (
            await session.execute(
                select(LedgerLine)
                .where(LedgerLine.tenant_id == tid, LedgerLine.entry_id == entry_id)
                .order_by(LedgerLine.id.asc())
            )
        )
        .scalars()
        .all()
    )

    net_deltas: dict[uuid.UUID, int] = defaultdict(int)
    inverted_specs: list[tuple[uuid.UUID, str, int, str]] = []
    for line in original_lines:
        if line.direction == Direction.DEBIT.value:
            inv_dir = Direction.CREDIT.value
            net_deltas[line.account_id] += line.amount
        else:
            inv_dir = Direction.DEBIT.value
            net_deltas[line.account_id] -= line.amount
        inverted_specs.append((line.account_id, inv_dir, line.amount, line.currency))

    await _lock_accounts_and_validate(
        session,
        list(net_deltas.keys()),
        None,
        dict(net_deltas),
    )

    reversal_entry = JournalEntry(
        tenant_id=tid,
        description=description if description is not None else f"Reversal of {entry_id}",
        reverses_entry_id=target.id,
    )
    session.add(reversal_entry)
    try:
        await session.flush()
    except IntegrityError as exc:
        if _sqlstate(exc) == UNIQUE_VIOLATION_SQLSTATE:
            raise EntryAlreadyReversed(f"journal entry {entry_id} was already reversed") from exc
        raise

    db_lines = [
        LedgerLine(
            tenant_id=tid,
            entry_id=reversal_entry.id,
            account_id=account_id,
            direction=direction,
            amount=amount,
            currency=currency,
        )
        for account_id, direction, amount, currency in inverted_specs
    ]
    session.add_all(db_lines)
    await session.flush()
    await session.refresh(reversal_entry)
    for db_line in db_lines:
        await session.refresh(db_line)

    response = _build_entry_read(reversal_entry, db_lines)
    payload = response.model_dump(mode="json")
    enqueue_event(session, "entry.reversed", reversal_entry.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


def _sanitize_csv_cell(value: str) -> str:
    """Neutralize spreadsheet formula injection (OWASP CSV injection defense)."""
    if value and value[0] in ("=", "+", "-", "@", "\t", "\r"):
        return f"'{value}"
    return value


async def list_account_entries(
    session: AsyncSession,
    account_id: uuid.UUID,
    limit: int = 50,
    cursor: int | None = None,
) -> AccountEntriesPage:
    tid = await set_session_tenant(session)
    account = await get_account(session, account_id)
    stmt = (
        select(LedgerLine, JournalEntry)
        .join(JournalEntry, LedgerLine.entry_id == JournalEntry.id)
        .where(LedgerLine.tenant_id == tid, LedgerLine.account_id == account_id)
    )
    if cursor is not None:
        stmt = stmt.where(LedgerLine.id < cursor)
    stmt = stmt.order_by(LedgerLine.id.desc()).limit(limit + 1)

    rows = (await session.execute(stmt)).all()
    has_more = len(rows) > limit
    page_rows = rows[:limit]

    items = [
        AccountEntryItem(
            line_id=line.id,
            entry_id=line.entry_id,
            direction=line.direction,
            amount=line.amount,
            signed_amount=(
                line.amount if line.direction == Direction.CREDIT.value else -line.amount
            ),
            currency=line.currency,
            description=entry.description,
            reverses_entry_id=entry.reverses_entry_id,
            created_at=entry.created_at,
        )
        for line, entry in page_rows
    ]
    next_cursor = items[-1].line_id if has_more else None
    return AccountEntriesPage(
        account_id=account.id,
        currency=account.currency,
        items=items,
        next_cursor=next_cursor,
    )


async def export_account_statement_csv(
    session: AsyncSession,
    account_id: uuid.UUID,
    *,
    from_ts: datetime | None = None,
    to_ts: datetime | None = None,
    limit: int = 10_000,
) -> str:
    """Export an account statement as RFC 4180 CSV with exact running balances."""
    if from_ts is not None and to_ts is not None and from_ts > to_ts:
        raise InvalidTransfer("'from' timestamp must be earlier than or equal to 'to'")

    tid = await set_session_tenant(session)
    await get_account(session, account_id)

    signed = case(
        (LedgerLine.direction == Direction.CREDIT.value, LedgerLine.amount),
        else_=-LedgerLine.amount,
    )
    running = 0
    if from_ts is not None:
        opening_result = await session.execute(
            select(func.coalesce(func.sum(signed), 0))
            .join(JournalEntry, LedgerLine.entry_id == JournalEntry.id)
            .where(
                LedgerLine.tenant_id == tid,
                LedgerLine.account_id == account_id,
                JournalEntry.created_at < from_ts,
            )
        )
        running = int(opening_result.scalar_one())

    stmt = (
        select(LedgerLine, JournalEntry)
        .join(JournalEntry, LedgerLine.entry_id == JournalEntry.id)
        .where(LedgerLine.tenant_id == tid, LedgerLine.account_id == account_id)
    )
    if from_ts is not None:
        stmt = stmt.where(JournalEntry.created_at >= from_ts)
    if to_ts is not None:
        stmt = stmt.where(JournalEntry.created_at <= to_ts)
    stmt = stmt.order_by(JournalEntry.created_at.asc(), LedgerLine.id.asc()).limit(limit)

    rows = (await session.execute(stmt)).all()
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\r\n")
    writer.writerow(
        [
            "line_id",
            "entry_id",
            "created_at",
            "direction",
            "amount",
            "signed_amount",
            "running_balance",
            "currency",
            "description",
            "reverses_entry_id",
        ]
    )
    for line, entry in rows:
        signed_amount = line.amount if line.direction == Direction.CREDIT.value else -line.amount
        running += signed_amount
        writer.writerow(
            [
                line.id,
                str(line.entry_id),
                entry.created_at.isoformat(),
                line.direction,
                line.amount,
                signed_amount,
                running,
                line.currency,
                _sanitize_csv_cell(entry.description),
                str(entry.reverses_entry_id) if entry.reverses_entry_id is not None else "",
            ]
        )
    return buffer.getvalue()


async def create_hold(
    session: AsyncSession,
    idempotency_key: str,
    data: HoldCreate,
) -> tuple[HoldRead, bool]:
    """Place a hold reserving funds on an account. Returns (response, replayed)."""

    async def _op() -> tuple[HoldRead, bool]:
        return await _create_hold_once(session, idempotency_key, data)

    return await _run_observed("hold_create", session, _op)


async def _create_hold_once(
    session: AsyncSession,
    idempotency_key: str,
    data: HoldCreate,
) -> tuple[HoldRead, bool]:
    req_hash = _request_hash("hold_create", data.model_dump(mode="json"))
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return HoldRead.model_validate(cached), True

    await _lock_accounts_and_validate(
        session,
        [data.account_id],
        data.currency,
        {data.account_id: -data.amount},
    )

    expires_at: datetime | None = None
    if data.expires_in_seconds is not None:
        expires_at = datetime.now(UTC) + timedelta(seconds=data.expires_in_seconds)

    tid = get_current_tenant_id()
    hold = Hold(
        tenant_id=tid,
        account_id=data.account_id,
        currency=data.currency,
        amount=data.amount,
        description=data.description,
        expires_at=expires_at,
    )
    session.add(hold)
    await session.flush()
    await session.refresh(hold)

    response = HoldRead.model_validate(hold)
    payload = response.model_dump(mode="json")
    enqueue_event(session, "hold.created", hold.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


async def get_hold(session: AsyncSession, hold_id: uuid.UUID) -> HoldRead:
    tid = await set_session_tenant(session)
    hold = (
        await session.execute(select(Hold).where(Hold.id == hold_id, Hold.tenant_id == tid))
    ).scalar_one_or_none()
    if hold is None:
        raise HoldNotFound(f"hold {hold_id} not found")
    return HoldRead.model_validate(hold)


async def capture_hold(
    session: AsyncSession,
    idempotency_key: str,
    hold_id: uuid.UUID,
    data: HoldCaptureCreate,
) -> tuple[HoldRead, bool]:
    """Capture an active hold (full or partial) into a journal entry."""

    async def _op() -> tuple[HoldRead, bool]:
        return await _capture_hold_once(session, idempotency_key, hold_id, data)

    return await _run_observed("hold_capture", session, _op)


async def _capture_hold_once(
    session: AsyncSession,
    idempotency_key: str,
    hold_id: uuid.UUID,
    data: HoldCaptureCreate,
) -> tuple[HoldRead, bool]:
    req_hash = _request_hash(
        "hold_capture",
        {"hold_id": str(hold_id), **data.model_dump(mode="json")},
    )
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return HoldRead.model_validate(cached), True

    # Lock hold row FIRST, then accounts in ascending UUID order.
    tid = get_current_tenant_id()
    hold = (
        await session.execute(
            select(Hold).where(Hold.id == hold_id, Hold.tenant_id == tid).with_for_update()
        )
    ).scalar_one_or_none()
    if hold is None:
        raise HoldNotFound(f"hold {hold_id} not found")
    if hold.status != HoldStatus.ACTIVE.value:
        raise HoldNotActive(f"hold {hold_id} is {hold.status}")
    now = datetime.now(UTC)
    if hold.expires_at is not None and hold.expires_at <= now:
        raise HoldExpired(f"hold {hold_id} has expired")

    capture_amount = data.amount if data.amount is not None else hold.amount
    if capture_amount > hold.amount:
        raise InvalidTransfer(f"capture amount {capture_amount} exceeds hold amount {hold.amount}")
    if data.to_account_id == hold.account_id:
        raise InvalidTransfer("source and destination accounts must differ")

    await _lock_accounts_and_validate(
        session,
        [hold.account_id, data.to_account_id],
        hold.currency,
        {hold.account_id: -capture_amount, data.to_account_id: capture_amount},
        exclude_hold_id=hold.id,
    )

    entry_desc = (
        data.description
        if data.description is not None
        else (hold.description or f"Capture hold {hold_id}")
    )
    entry = JournalEntry(tenant_id=tid, description=entry_desc)
    session.add(entry)
    await session.flush()
    session.add_all(
        [
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=hold.account_id,
                direction=Direction.DEBIT.value,
                amount=capture_amount,
                currency=hold.currency,
            ),
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=data.to_account_id,
                direction=Direction.CREDIT.value,
                amount=capture_amount,
                currency=hold.currency,
            ),
        ]
    )
    hold.status = HoldStatus.CAPTURED.value
    hold.captured_amount = capture_amount
    hold.capture_entry_id = entry.id
    hold.settled_at = now
    await session.flush()
    await session.refresh(hold)

    response = HoldRead.model_validate(hold)
    payload = response.model_dump(mode="json")
    enqueue_event(session, "hold.captured", hold.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


async def void_hold(
    session: AsyncSession,
    idempotency_key: str,
    hold_id: uuid.UUID,
) -> tuple[HoldRead, bool]:
    """Void an active hold, releasing reserved funds."""

    async def _op() -> tuple[HoldRead, bool]:
        return await _void_hold_once(session, idempotency_key, hold_id)

    return await _run_observed("hold_void", session, _op)


async def _void_hold_once(
    session: AsyncSession,
    idempotency_key: str,
    hold_id: uuid.UUID,
) -> tuple[HoldRead, bool]:
    req_hash = _request_hash("hold_void", {"hold_id": str(hold_id)})
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return HoldRead.model_validate(cached), True

    tid = get_current_tenant_id()
    hold = (
        await session.execute(
            select(Hold).where(Hold.id == hold_id, Hold.tenant_id == tid).with_for_update()
        )
    ).scalar_one_or_none()
    if hold is None:
        raise HoldNotFound(f"hold {hold_id} not found")
    if hold.status != HoldStatus.ACTIVE.value:
        raise HoldNotActive(f"hold {hold_id} is {hold.status}")

    hold.status = HoldStatus.VOIDED.value
    hold.settled_at = datetime.now(UTC)
    await session.flush()
    await session.refresh(hold)

    response = HoldRead.model_validate(hold)
    payload = response.model_dump(mode="json")
    enqueue_event(session, "hold.voided", hold.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


async def create_balance_checkpoint(
    session: AsyncSession,
    account_id: uuid.UUID,
) -> tuple[BalanceCheckpointRead, bool]:
    """Append an immutable balance checkpoint at the account's latest ledger line."""

    async def _op() -> tuple[BalanceCheckpointRead, bool]:
        tid = get_current_tenant_id()
        account = (
            await session.execute(
                select(Account)
                .where(Account.id == account_id, Account.tenant_id == tid)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if account is None:
            raise AccountNotFound(f"account {account_id} not found")

        max_line_id = (
            await session.execute(
                select(func.max(LedgerLine.id)).where(
                    LedgerLine.tenant_id == tid,
                    LedgerLine.account_id == account_id,
                )
            )
        ).scalar_one_or_none()
        if max_line_id is None:
            raise InvalidTransfer("account has no ledger lines to checkpoint")

        existing = (
            await session.execute(
                select(BalanceCheckpoint).where(
                    BalanceCheckpoint.tenant_id == tid,
                    BalanceCheckpoint.account_id == account_id,
                    BalanceCheckpoint.through_line_id == max_line_id,
                )
            )
        ).scalar_one_or_none()
        if existing is not None:
            return BalanceCheckpointRead.model_validate(existing), False

        bal = await get_balance(session, account_id)
        cp = BalanceCheckpoint(
            tenant_id=tid,
            account_id=account_id,
            through_line_id=int(max_line_id),
            balance=bal,
        )
        session.add(cp)
        await session.flush()
        await session.refresh(cp)
        return BalanceCheckpointRead.model_validate(cp), True

    return await _run_observed("checkpoint_create", session, _op)


async def list_balance_checkpoints(
    session: AsyncSession,
    account_id: uuid.UUID,
    limit: int = 20,
) -> list[BalanceCheckpointRead]:
    tid = await set_session_tenant(session)
    await get_account(session, account_id)
    rows = (
        (
            await session.execute(
                select(BalanceCheckpoint)
                .where(
                    BalanceCheckpoint.tenant_id == tid,
                    BalanceCheckpoint.account_id == account_id,
                )
                .order_by(BalanceCheckpoint.through_line_id.desc())
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return [BalanceCheckpointRead.model_validate(row) for row in rows]


async def get_trial_balance(session: AsyncSession) -> TrialBalanceRead:
    """Compute per-currency trial balance and active hold totals for the current tenant."""
    tid = await set_session_tenant(session)
    line_rows = (
        await session.execute(
            select(
                LedgerLine.currency,
                func.coalesce(
                    func.sum(LedgerLine.amount).filter(
                        LedgerLine.direction == Direction.DEBIT.value
                    ),
                    0,
                ),
                func.coalesce(
                    func.sum(LedgerLine.amount).filter(
                        LedgerLine.direction == Direction.CREDIT.value
                    ),
                    0,
                ),
                func.count(LedgerLine.id),
                func.count(func.distinct(LedgerLine.entry_id)),
            )
            .where(LedgerLine.tenant_id == tid)
            .group_by(LedgerLine.currency)
            .order_by(LedgerLine.currency.asc())
        )
    ).all()

    hold_rows = (
        await session.execute(
            select(Hold.currency, func.coalesce(func.sum(Hold.amount), 0))
            .where(
                Hold.tenant_id == tid,
                Hold.status == HoldStatus.ACTIVE.value,
                or_(Hold.expires_at.is_(None), Hold.expires_at > func.now()),
            )
            .group_by(Hold.currency)
        )
    ).all()
    holds_by_ccy = {str(ccy): int(total) for ccy, total in hold_rows}
    stats_by_ccy: dict[str, tuple[int, int, int, int]] = {
        str(ccy): (int(debits), int(credits), int(line_count), int(entry_count))
        for ccy, debits, credits, line_count, entry_count in line_rows
    }

    currencies: list[CurrencyTrialBalance] = []
    for ccy in sorted(set(stats_by_ccy.keys()) | set(holds_by_ccy.keys())):
        debits, credits, line_count, entry_count = stats_by_ccy.get(ccy, (0, 0, 0, 0))
        imbalance = credits - debits
        currencies.append(
            CurrencyTrialBalance(
                currency=ccy,
                total_debits=debits,
                total_credits=credits,
                imbalance=imbalance,
                balanced=(imbalance == 0),
                line_count=line_count,
                entry_count=entry_count,
                active_holds_total=holds_by_ccy.get(ccy, 0),
            )
        )

    return TrialBalanceRead(
        balanced=all(item.balanced for item in currencies),
        currencies=currencies,
    )


async def list_accounts(
    session: AsyncSession,
    *,
    limit: int = 50,
    currency: str | None = None,
    kind: str | None = None,
    status: str | None = None,
) -> list[AccountBalance]:
    tid = await set_session_tenant(session)
    stmt = select(Account).where(Account.tenant_id == tid)
    if currency is not None:
        stmt = stmt.where(Account.currency == currency)
    if kind is not None:
        stmt = stmt.where(Account.kind == kind)
    if status is not None:
        stmt = stmt.where(Account.status == status)
    stmt = stmt.order_by(Account.created_at.desc()).limit(limit)
    accounts = list((await session.execute(stmt)).scalars().all())
    if not accounts:
        return []
    ids = [acct.id for acct in accounts]
    balances = await get_balances(session, ids)
    held = await get_held_amounts(session, ids)
    return [
        AccountBalance(
            **AccountRead.model_validate(acct).model_dump(),
            balance=balances[acct.id],
            held_amount=held[acct.id],
            available_balance=balances[acct.id] - held[acct.id],
        )
        for acct in accounts
    ]


async def update_account_status(
    session: AsyncSession,
    account_id: uuid.UUID,
    new_status: AccountStatus,
) -> AccountRead:
    async def _op() -> AccountRead:
        tid = get_current_tenant_id()
        account = (
            await session.execute(
                select(Account)
                .where(Account.id == account_id, Account.tenant_id == tid)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if account is None:
            raise AccountNotFound(f"account {account_id} not found")
        if account.status == AccountStatus.CLOSED.value and new_status != AccountStatus.CLOSED:
            raise AccountClosed("closed account cannot be reopened")
        if new_status == AccountStatus.CLOSED:
            bal = await get_balance(session, account_id)
            held = await get_held_amount(session, account_id)
            if bal != 0 or held != 0:
                raise InvalidTransfer("cannot close account with non-zero balance or active holds")
        if account.status != new_status.value:
            old_status = account.status
            account.status = new_status.value
            enqueue_event(
                session,
                "account.status_changed",
                account.id,
                {
                    "account_id": str(account.id),
                    "old_status": old_status,
                    "new_status": new_status.value,
                },
            )
            await session.flush()
            await session.refresh(account)
        return AccountRead.model_validate(account)

    return await _run_observed("account_status_update", session, _op)


async def _get_or_create_fx_clearing(
    session: AsyncSession,
    currency: str,
    explicit_id: uuid.UUID | None,
) -> uuid.UUID:
    if explicit_id is not None:
        return explicit_id
    tid = get_current_tenant_id()
    name = f"fx-clearing-{currency}"
    existing = (
        await session.execute(
            select(Account.id)
            .where(
                Account.tenant_id == tid,
                Account.name == name,
                Account.currency == currency,
                Account.kind == AccountKind.SYSTEM.value,
            )
            .limit(1)
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing
    clearing = Account(tenant_id=tid, name=name, currency=currency, kind=AccountKind.SYSTEM.value)
    session.add(clearing)
    await session.flush()
    return clearing.id


async def create_fx_conversion(
    session: AsyncSession,
    idempotency_key: str,
    data: FxConversionCreate,
) -> tuple[FxConversionRead, bool]:
    """Execute an atomic 4-leg multi-currency FX conversion using integer rational rates."""

    async def _op() -> tuple[FxConversionRead, bool]:
        return await _fx_conversion_once(session, idempotency_key, data)

    return await _run_observed("fx_conversion", session, _op)


async def _fx_conversion_once(
    session: AsyncSession,
    idempotency_key: str,
    data: FxConversionCreate,
) -> tuple[FxConversionRead, bool]:
    req_hash = _request_hash("fx_conversion", data.model_dump(mode="json"))
    cached = await _claim_or_replay(session, idempotency_key, req_hash)
    if cached is not None:
        return FxConversionRead.model_validate(cached), True

    if data.from_account_id == data.to_account_id:
        raise InvalidTransfer("source and destination accounts must differ")

    target_amount = (data.source_amount * data.rate_numerator) // data.rate_denominator
    if target_amount <= 0:
        raise InvalidTransfer("converted target amount must be positive")

    tid = get_current_tenant_id()
    src_preview = (
        await session.execute(
            select(Account).where(Account.id == data.from_account_id, Account.tenant_id == tid)
        )
    ).scalar_one_or_none()
    if src_preview is None:
        raise AccountNotFound(f"account {data.from_account_id} not found")
    dst_preview = (
        await session.execute(
            select(Account).where(Account.id == data.to_account_id, Account.tenant_id == tid)
        )
    ).scalar_one_or_none()
    if dst_preview is None:
        raise AccountNotFound(f"account {data.to_account_id} not found")
    if src_preview.currency == dst_preview.currency:
        raise InvalidTransfer("FX conversion requires two different currencies")

    src_ccy = src_preview.currency
    dst_ccy = dst_preview.currency
    src_clearing_id = await _get_or_create_fx_clearing(
        session, src_ccy, data.source_clearing_account_id
    )
    dst_clearing_id = await _get_or_create_fx_clearing(
        session, dst_ccy, data.target_clearing_account_id
    )
    all_ids = [data.from_account_id, data.to_account_id, src_clearing_id, dst_clearing_id]
    if len(set(all_ids)) != 4:
        raise InvalidTransfer("FX conversion requires four distinct accounts")

    net_deltas = {
        data.from_account_id: -data.source_amount,
        src_clearing_id: data.source_amount,
        dst_clearing_id: -target_amount,
        data.to_account_id: target_amount,
    }
    accounts = await _lock_accounts_and_validate(session, all_ids, None, net_deltas)

    src_clearing = accounts[src_clearing_id]
    dst_clearing = accounts[dst_clearing_id]
    if src_clearing.kind != AccountKind.SYSTEM.value or src_clearing.currency != src_ccy:
        raise InvalidTransfer(f"source clearing account must be SYSTEM in {src_ccy}")
    if dst_clearing.kind != AccountKind.SYSTEM.value or dst_clearing.currency != dst_ccy:
        raise InvalidTransfer(f"target clearing account must be SYSTEM in {dst_ccy}")

    entry = JournalEntry(
        tenant_id=tid,
        description=data.description
        or f"FX {data.source_amount} {src_ccy} -> {target_amount} {dst_ccy}",
    )
    session.add(entry)
    await session.flush()
    session.add_all(
        [
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=data.from_account_id,
                direction=Direction.DEBIT.value,
                amount=data.source_amount,
                currency=src_ccy,
            ),
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=src_clearing_id,
                direction=Direction.CREDIT.value,
                amount=data.source_amount,
                currency=src_ccy,
            ),
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=dst_clearing_id,
                direction=Direction.DEBIT.value,
                amount=target_amount,
                currency=dst_ccy,
            ),
            LedgerLine(
                tenant_id=tid,
                entry_id=entry.id,
                account_id=data.to_account_id,
                direction=Direction.CREDIT.value,
                amount=target_amount,
                currency=dst_ccy,
            ),
        ]
    )
    await session.flush()
    await session.refresh(entry)

    response = FxConversionRead(
        entry_id=entry.id,
        from_account_id=data.from_account_id,
        to_account_id=data.to_account_id,
        source_clearing_account_id=src_clearing_id,
        target_clearing_account_id=dst_clearing_id,
        source_amount=data.source_amount,
        source_currency=src_ccy,
        target_amount=target_amount,
        target_currency=dst_ccy,
        rate_numerator=data.rate_numerator,
        rate_denominator=data.rate_denominator,
        description=entry.description,
        created_at=entry.created_at,
    )
    payload = response.model_dump(mode="json")
    enqueue_event(session, "fx.converted", entry.id, payload)
    await _store_idempotency_response(session, idempotency_key, payload)
    return response, False


async def prune_idempotency_keys(
    session: AsyncSession,
    *,
    older_than_hours: int = 24,
) -> PruneIdempotencyResult:
    """Delete idempotency records older than ``older_than_hours`` without touching ledger data."""
    cutoff = datetime.now(UTC) - timedelta(hours=older_than_hours)
    async with session.begin():
        tid = await set_session_tenant(session)
        result = await session.execute(
            delete(IdempotencyKey).where(
                IdempotencyKey.tenant_id == tid,
                IdempotencyKey.created_at <= cutoff,
            )
        )
        deleted = int(getattr(result, "rowcount", 0) or 0)
    return PruneIdempotencyResult(deleted=deleted, cutoff=cutoff)
