import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import require_scope
from src.schemas.ledger import (
    AccountBalance,
    AccountCreate,
    AccountEntriesPage,
    AccountRead,
    AccountStatusUpdate,
    BalanceCheckpointRead,
)
from src.services import ledger_service

router = APIRouter(prefix="/accounts", tags=["accounts"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]


@router.post(
    "",
    response_model=AccountRead,
    status_code=201,
    dependencies=[Depends(require_scope("write"))],
)
async def create_account(data: AccountCreate, session: SessionDep) -> AccountRead:
    account = await ledger_service.create_account(session, data)
    return AccountRead.model_validate(account)


@router.get(
    "",
    response_model=list[AccountBalance],
    dependencies=[Depends(require_scope("read"))],
)
async def list_accounts(
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    currency: Annotated[str | None, Query(pattern=r"^[A-Z]{3}$")] = None,
    kind: Annotated[str | None, Query(pattern=r"^(WALLET|SYSTEM)$")] = None,
    status: Annotated[str | None, Query(pattern=r"^(ACTIVE|FROZEN|CLOSED)$")] = None,
) -> list[AccountBalance]:
    return await ledger_service.list_accounts(
        session,
        limit=limit,
        currency=currency,
        kind=kind,
        status=status,
    )


@router.get(
    "/{account_id}",
    response_model=AccountBalance,
    dependencies=[Depends(require_scope("read"))],
)
async def read_account(account_id: uuid.UUID, session: SessionDep) -> AccountBalance:
    account = await ledger_service.get_account(session, account_id)
    balance = await ledger_service.get_balance(session, account_id)
    held_amount = await ledger_service.get_held_amount(session, account_id)
    return AccountBalance(
        **AccountRead.model_validate(account).model_dump(),
        balance=balance,
        held_amount=held_amount,
        available_balance=balance - held_amount,
    )


@router.patch(
    "/{account_id}/status",
    response_model=AccountRead,
    dependencies=[Depends(require_scope("admin"))],
)
async def update_account_status(
    account_id: uuid.UUID,
    data: AccountStatusUpdate,
    session: SessionDep,
) -> AccountRead:
    return await ledger_service.update_account_status(session, account_id, data.status)


@router.post(
    "/{account_id}/checkpoints",
    response_model=BalanceCheckpointRead,
    status_code=201,
    dependencies=[Depends(require_scope("write"))],
)
async def create_checkpoint(
    account_id: uuid.UUID,
    response: Response,
    session: SessionDep,
) -> BalanceCheckpointRead:
    checkpoint, created = await ledger_service.create_balance_checkpoint(session, account_id)
    if not created:
        response.status_code = 200
    return checkpoint


@router.get(
    "/{account_id}/checkpoints",
    response_model=list[BalanceCheckpointRead],
    dependencies=[Depends(require_scope("read"))],
)
async def list_checkpoints(
    account_id: uuid.UUID,
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> list[BalanceCheckpointRead]:
    return await ledger_service.list_balance_checkpoints(session, account_id, limit=limit)


@router.get(
    "/{account_id}/entries",
    response_model=AccountEntriesPage,
    dependencies=[Depends(require_scope("read"))],
)
async def read_account_entries(
    account_id: uuid.UUID,
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[int | None, Query(gt=0)] = None,
) -> AccountEntriesPage:
    return await ledger_service.list_account_entries(
        session, account_id, limit=limit, cursor=cursor
    )
