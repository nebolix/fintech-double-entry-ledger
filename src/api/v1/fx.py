from typing import Annotated

from fastapi import APIRouter, Depends, Header, Response
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import require_scope
from src.schemas.ledger import FxConversionCreate, FxConversionRead
from src.services import ledger_service

router = APIRouter(prefix="/fx", tags=["fx"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]
IdempotencyKeyHeader = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)]


@router.post(
    "/conversions",
    response_model=FxConversionRead,
    status_code=201,
    dependencies=[Depends(require_scope("write"))],
)
async def convert_fx(
    data: FxConversionCreate,
    response: Response,
    session: SessionDep,
    idempotency_key: IdempotencyKeyHeader,
) -> FxConversionRead:
    result, replayed = await ledger_service.create_fx_conversion(session, idempotency_key, data)
    if replayed:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return result
