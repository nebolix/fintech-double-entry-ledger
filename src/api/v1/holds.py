import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Response
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import require_scope
from src.schemas.ledger import HoldCaptureCreate, HoldCreate, HoldRead
from src.services import ledger_service

router = APIRouter(prefix="/holds", tags=["holds"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]
IdempotencyKeyHeader = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)]


@router.post(
    "", response_model=HoldRead, status_code=201, dependencies=[Depends(require_scope("write"))]
)
async def create_hold(
    data: HoldCreate,
    response: Response,
    session: SessionDep,
    idempotency_key: IdempotencyKeyHeader,
) -> HoldRead:
    result, replayed = await ledger_service.create_hold(session, idempotency_key, data)
    if replayed:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return result


@router.get("/{hold_id}", response_model=HoldRead, dependencies=[Depends(require_scope("read"))])
async def read_hold(hold_id: uuid.UUID, session: SessionDep) -> HoldRead:
    return await ledger_service.get_hold(session, hold_id)


@router.post(
    "/{hold_id}/capture",
    response_model=HoldRead,
    status_code=201,
    dependencies=[Depends(require_scope("write"))],
)
async def capture_hold(
    hold_id: uuid.UUID,
    data: HoldCaptureCreate,
    response: Response,
    session: SessionDep,
    idempotency_key: IdempotencyKeyHeader,
) -> HoldRead:
    result, replayed = await ledger_service.capture_hold(session, idempotency_key, hold_id, data)
    if replayed:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return result


@router.post(
    "/{hold_id}/void",
    response_model=HoldRead,
    status_code=200,
    dependencies=[Depends(require_scope("write"))],
)
async def void_hold(
    hold_id: uuid.UUID,
    response: Response,
    session: SessionDep,
    idempotency_key: IdempotencyKeyHeader,
) -> HoldRead:
    result, replayed = await ledger_service.void_hold(session, idempotency_key, hold_id)
    if replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return result
