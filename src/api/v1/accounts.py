import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.schemas.ledger import AccountBalance, AccountCreate, AccountEntriesPage, AccountRead
from src.services import ledger_service

router = APIRouter(prefix="/accounts", tags=["accounts"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]


@router.post("", response_model=AccountRead, status_code=201)
async def create_account(data: AccountCreate, session: SessionDep) -> AccountRead:
    account = await ledger_service.create_account(session, data)
    return AccountRead.model_validate(account)


@router.get("/{account_id}", response_model=AccountBalance)
async def read_account(account_id: uuid.UUID, session: SessionDep) -> AccountBalance:
    account = await ledger_service.get_account(session, account_id)
    balance = await ledger_service.get_balance(session, account_id)
    return AccountBalance(**AccountRead.model_validate(account).model_dump(), balance=balance)


@router.get("/{account_id}/entries", response_model=AccountEntriesPage)
async def read_account_entries(
    account_id: uuid.UUID,
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[int | None, Query(gt=0)] = None,
) -> AccountEntriesPage:
    return await ledger_service.list_account_entries(
        session, account_id, limit=limit, cursor=cursor
    )
