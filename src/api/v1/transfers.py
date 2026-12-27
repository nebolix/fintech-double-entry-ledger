from typing import Annotated

from fastapi import APIRouter, Depends, Header, Response
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import require_scope
from src.schemas.ledger import TransferCreate, TransferRead
from src.services import ledger_service

router = APIRouter(prefix="/transfers", tags=["transfers"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]


@router.post(
    "", response_model=TransferRead, status_code=201, dependencies=[Depends(require_scope("write"))]
)
async def create_transfer(
    data: TransferCreate,
    response: Response,
    session: SessionDep,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
) -> TransferRead:
    result, replayed = await ledger_service.create_transfer(session, idempotency_key, data)
    if replayed:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return result
