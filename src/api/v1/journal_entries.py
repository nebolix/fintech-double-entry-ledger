import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Response
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import require_scope
from src.schemas.ledger import JournalEntryCreate, JournalEntryRead, ReversalCreate
from src.services import ledger_service

router = APIRouter(prefix="/journal-entries", tags=["journal-entries"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]
IdempotencyKeyHeader = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)]


@router.post(
    "",
    response_model=JournalEntryRead,
    status_code=201,
    dependencies=[Depends(require_scope("write"))],
)
async def create_journal_entry(
    data: JournalEntryCreate,
    response: Response,
    session: SessionDep,
    idempotency_key: IdempotencyKeyHeader,
) -> JournalEntryRead:
    result, replayed = await ledger_service.create_journal_entry(session, idempotency_key, data)
    if replayed:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return result


@router.get(
    "/{entry_id}", response_model=JournalEntryRead, dependencies=[Depends(require_scope("read"))]
)
async def read_journal_entry(entry_id: uuid.UUID, session: SessionDep) -> JournalEntryRead:
    return await ledger_service.get_journal_entry(session, entry_id)


@router.post(
    "/{entry_id}/reverse",
    response_model=JournalEntryRead,
    status_code=201,
    dependencies=[Depends(require_scope("write"))],
)
async def reverse_journal_entry(
    entry_id: uuid.UUID,
    response: Response,
    session: SessionDep,
    idempotency_key: IdempotencyKeyHeader,
    data: ReversalCreate | None = None,
) -> JournalEntryRead:
    description = data.description if data is not None else None
    result, replayed = await ledger_service.reverse_journal_entry(
        session, idempotency_key, entry_id, description
    )
    if replayed:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return result
