import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.security import create_api_key, list_api_keys, require_scope, revoke_api_key
from src.schemas.ledger import ApiKeyCreate, ApiKeyCreatedRead, ApiKeyRead

router = APIRouter(prefix="/api-keys", tags=["api-keys"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]


@router.post(
    "",
    response_model=ApiKeyCreatedRead,
    status_code=201,
    dependencies=[Depends(require_scope("admin"))],
)
async def create_key(
    data: ApiKeyCreate,
    request: Request,
    session: SessionDep,
) -> ApiKeyCreatedRead:
    allow_cross_tenant = bool(request.scope.get("ledger_is_bootstrap_admin", False))
    return await create_api_key(session, data, allow_cross_tenant=allow_cross_tenant)


@router.get(
    "",
    response_model=list[ApiKeyRead],
    dependencies=[Depends(require_scope("admin"))],
)
async def list_keys(session: SessionDep) -> list[ApiKeyRead]:
    return await list_api_keys(session)


@router.delete(
    "/{key_id}",
    response_model=ApiKeyRead,
    dependencies=[Depends(require_scope("admin"))],
)
async def revoke_key(key_id: uuid.UUID, session: SessionDep) -> ApiKeyRead:
    return await revoke_api_key(session, key_id)
