from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import require_scope
from src.schemas.ledger import TrialBalanceRead
from src.services import ledger_service

router = APIRouter(prefix="/ledger", tags=["ledger"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]


@router.get(
    "/trial-balance", response_model=TrialBalanceRead, dependencies=[Depends(require_scope("read"))]
)
async def read_trial_balance(session: SessionDep) -> TrialBalanceRead:
    return await ledger_service.get_trial_balance(session)
