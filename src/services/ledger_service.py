import hashlib
import json
import uuid
from typing import Any

from sqlalchemy import case, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError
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
from src.schemas.ledger import AccountCreate, TransferCreate, TransferRead

RETRYABLE_SQLSTATES = {"40001", "40P01"}  # serialization_failure, deadlock_detected


class LedgerError(Exception):
    status_code = 400
    code = "ledger_error"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class AccountNotFound(LedgerError):
    status_code = 404
    code = "account_not_found"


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


def _request_hash(payload: TransferCreate) -> str:
    canonical = json.dumps(payload.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_account(session: AsyncSession, data: AccountCreate) -> Account:
    account = Account(name=data.name, currency=data.currency, kind=data.kind)
    session.add(account)
    await session.commit()
    await session.refresh(account)
    return account


async def get_balance(session: AsyncSession, account_id: uuid.UUID) -> int:
    """Balance is always derived from the immutable lines, never stored."""
    signed = case(
        (LedgerLine.direction == Direction.CREDIT.value, LedgerLine.amount),
        else_=-LedgerLine.amount,
    )
    result = await session.execute(
        select(func.coalesce(func.sum(signed), 0)).where(LedgerLine.account_id == account_id)
    )
    return int(result.scalar_one())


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


async def create_transfer(
    session: AsyncSession, idempotency_key: str, data: TransferCreate
) -> tuple[TransferRead, bool]:
    """Execute (or replay) a transfer. Returns (response, replayed)."""
    attempts = get_settings().max_transaction_retries
    for attempt in range(1, attempts + 1):
        try:
            async with session.begin():
                return await _transfer_once(session, idempotency_key, data)
        except DBAPIError as exc:
            if _sqlstate(exc) in RETRYABLE_SQLSTATES and attempt < attempts:
                continue
            raise
    raise RuntimeError("unreachable")  # pragma: no cover


async def _transfer_once(
    session: AsyncSession, idempotency_key: str, data: TransferCreate
) -> tuple[TransferRead, bool]:
    request_hash = _request_hash(data)

    # Idempotency gate. A concurrent request with the same key blocks on the unique index
    # until we commit/rollback, then sees the stored row.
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
        return TransferRead.model_validate(stored.response_body), True

    if data.from_account_id == data.to_account_id:
        raise InvalidTransfer("source and destination accounts must differ")

    # Pessimistic locking: always acquire row locks in ascending account-id order so that
    # opposing transfers (A->B and B->A) can never deadlock.
    ids = sorted({data.from_account_id, data.to_account_id})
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
    source, destination = accounts[data.from_account_id], accounts[data.to_account_id]

    if not (source.currency == destination.currency == data.currency):
        raise InvalidTransfer("currency mismatch between accounts and transfer")

    # Source row is locked, so no concurrent debit can interleave between check and insert.
    if source.kind != AccountKind.SYSTEM.value:
        balance = await get_balance(session, source.id)
        if balance < data.amount:
            raise InsufficientFunds(f"balance {balance} is less than amount {data.amount}")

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
    body: dict[str, Any] = response.model_dump(mode="json")
    key_row = await session.get(IdempotencyKey, idempotency_key)
    assert key_row is not None
    key_row.response_body = body
    return response, False
