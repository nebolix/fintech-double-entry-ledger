import hashlib
import json
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy import case, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.models.ledger import (
    Account,
    AccountKind,
    Direction,
    IdempotencyKey,
    JournalEntry,
    LedgerLine,
)
from src.schemas.ledger import (
    AccountCreate,
    AccountEntriesPage,
    AccountEntryItem,
    JournalEntryCreate,
    JournalEntryRead,
    LedgerLineRead,
    TransferCreate,
    TransferRead,
)

RETRYABLE_SQLSTATES = {"40001", "40P01"}  # serialization_failure, deadlock_detected
UNIQUE_VIOLATION_SQLSTATE = "23505"


class LedgerError(Exception):
    status_code = 400
    code = "ledger_error"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class AccountNotFound(LedgerError):
    status_code = 404
    code = "account_not_found"


class EntryNotFound(LedgerError):
    status_code = 404
    code = "entry_not_found"


class EntryAlreadyReversed(LedgerError):
    status_code = 409
    code = "entry_already_reversed"


class InvalidTransfer(LedgerError):
    status_code = 422
    code = "invalid_transfer"


class InsufficientFunds(LedgerError):
    status_code = 422
    code = "insufficient_funds"


class IdempotencyKeyReuse(LedgerError):
    status_code = 422
    code = "idempotency_key_reuse"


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
                return await fn()
        except DBAPIError as exc:
            if _sqlstate(exc) in RETRYABLE_SQLSTATES and attempt < attempts:
                continue
            raise
    raise RuntimeError("unreachable")  # pragma: no cover


async def _claim_or_replay(
    session: AsyncSession,
    idempotency_key: str,
    request_hash: str,
) -> dict[str, Any] | None:
    """Claim an idempotency key or return the previously stored response body.

    A concurrent request with the same key blocks on the unique index until the
    first transaction commits or rolls back, then sees the stored row.
    """
    inserted = await session.execute(
        pg_insert(IdempotencyKey)
        .values(key=idempotency_key, request_hash=request_hash)
        .on_conflict_do_nothing(index_elements=[IdempotencyKey.key])
        .returning(IdempotencyKey.key)
    )
    if inserted.scalar_one_or_none() is None:
        stored = (
            await session.execute(
                select(IdempotencyKey).where(IdempotencyKey.key == idempotency_key)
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
    key_row = await session.get(IdempotencyKey, idempotency_key)
    assert key_row is not None
    key_row.response_body = body


async def create_account(session: AsyncSession, data: AccountCreate) -> Account:
    account = Account(name=data.name, currency=data.currency, kind=data.kind)
    session.add(account)
    await session.commit()
    await session.refresh(account)
    return account


async def get_balances(session: AsyncSession, account_ids: list[uuid.UUID]) -> dict[uuid.UUID, int]:
    """Derive balances for multiple accounts in a single query."""
    if not account_ids:
        return {}
    signed = case(
        (LedgerLine.direction == Direction.CREDIT.value, LedgerLine.amount),
        else_=-LedgerLine.amount,
    )
    rows = (
        await session.execute(
            select(LedgerLine.account_id, func.coalesce(func.sum(signed), 0))
            .where(LedgerLine.account_id.in_(account_ids))
            .group_by(LedgerLine.account_id)
        )
    ).all()
    balances = {account_id: 0 for account_id in account_ids}
    for account_id, total in rows:
        balances[account_id] = int(total)
    return balances


async def get_balance(session: AsyncSession, account_id: uuid.UUID) -> int:
    """Balance is always derived from the immutable lines, never stored."""
    return (await get_balances(session, [account_id]))[account_id]


async def get_account(session: AsyncSession, account_id: uuid.UUID) -> Account:
    account = await session.get(Account, account_id)
    if account is None:
        raise AccountNotFound(f"account {account_id} not found")
    return account


async def ledger_totals(session: AsyncSession) -> tuple[int, int]:
    """Global (total_debits, total_credits). Must always be equal."""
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
        )
    )
    debits, credits = result.one()
    return int(debits), int(credits)


async def _lock_accounts_and_validate(
    session: AsyncSession,
    account_ids: list[uuid.UUID],
    expected_currency: str | None,
    net_deltas: dict[uuid.UUID, int],
) -> dict[uuid.UUID, Account]:
    """Lock accounts in ascending UUID order and enforce currency & overdraft invariants."""
    ids = sorted(set(account_ids))
    locked = (
        (
            await session.execute(
                select(Account).where(Account.id.in_(ids)).order_by(Account.id).with_for_update()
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

    # Rows are locked, so no concurrent debit can interleave between balance check and insert.
    wallets_to_check = [
        account_id
        for account_id in ids
        if accounts[account_id].kind != AccountKind.SYSTEM.value
        and net_deltas.get(account_id, 0) < 0
    ]
    if wallets_to_check:
        balances = await get_balances(session, wallets_to_check)
        for account_id in wallets_to_check:
            delta = net_deltas[account_id]
            balance = balances[account_id]
            if balance + delta < 0:
                raise InsufficientFunds(f"balance {balance} is less than amount {-delta}")

    return accounts


async def create_transfer(
    session: AsyncSession, idempotency_key: str, data: TransferCreate
) -> tuple[TransferRead, bool]:
    """Execute (or replay) a transfer. Returns (response, replayed)."""

    async def _op() -> tuple[TransferRead, bool]:
        return await _transfer_once(session, idempotency_key, data)

    return await _with_retries(session, _op)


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

    entry = JournalEntry(description=data.description)
    session.add(entry)
    await session.flush()
    session.add_all(
        [
            LedgerLine(
                entry_id=entry.id,
                account_id=source.id,
                direction=Direction.DEBIT.value,
                amount=data.amount,
                currency=data.currency,
            ),
            LedgerLine(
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
    await _store_idempotency_response(session, idempotency_key, response.model_dump(mode="json"))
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

    return await _with_retries(session, _op)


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

    entry = JournalEntry(description=data.description)
    session.add(entry)
    await session.flush()
    db_lines = [
        LedgerLine(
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
    await _store_idempotency_response(session, idempotency_key, response.model_dump(mode="json"))
    return response, False


async def get_journal_entry(session: AsyncSession, entry_id: uuid.UUID) -> JournalEntryRead:
    entry = await session.get(JournalEntry, entry_id)
    if entry is None:
        raise EntryNotFound(f"journal entry {entry_id} not found")
    lines = list(
        (
            await session.execute(
                select(LedgerLine)
                .where(LedgerLine.entry_id == entry_id)
                .order_by(LedgerLine.id.asc())
            )
        )
        .scalars()
        .all()
    )
    reversed_by = (
        await session.execute(
            select(JournalEntry.id).where(JournalEntry.reverses_entry_id == entry_id)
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

    return await _with_retries(session, _op)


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

    # Lock target journal_entry FIRST, then accounts in ascending UUID order.
    # Normal transfers/entries never lock journal_entries, so this order is deadlock-free.
    target = (
        await session.execute(
            select(JournalEntry).where(JournalEntry.id == entry_id).with_for_update()
        )
    ).scalar_one_or_none()
    if target is None:
        raise EntryNotFound(f"journal entry {entry_id} not found")
    if target.reverses_entry_id is not None:
        raise InvalidTransfer("cannot reverse a reversal entry")

    existing_reversal = (
        await session.execute(
            select(JournalEntry.id).where(JournalEntry.reverses_entry_id == entry_id)
        )
    ).scalar_one_or_none()
    if existing_reversal is not None:
        raise EntryAlreadyReversed(f"journal entry {entry_id} was already reversed")

    original_lines = list(
        (
            await session.execute(
                select(LedgerLine)
                .where(LedgerLine.entry_id == entry_id)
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
    await _store_idempotency_response(session, idempotency_key, response.model_dump(mode="json"))
    return response, False


async def list_account_entries(
    session: AsyncSession,
    account_id: uuid.UUID,
    limit: int = 50,
    cursor: int | None = None,
) -> AccountEntriesPage:
    account = await get_account(session, account_id)
    stmt = (
        select(LedgerLine, JournalEntry)
        .join(JournalEntry, LedgerLine.entry_id == JournalEntry.id)
        .where(LedgerLine.account_id == account_id)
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
