import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_read_session, get_session
from src.core.security import require_scope
from src.core.tenancy import get_current_tenant_id
from src.schemas.ledger import (
    DispatchSummary,
    OutboxEventsPage,
    WebhookCreate,
    WebhookCreatedRead,
    WebhookRead,
)
from src.services import outbox_service

router = APIRouter(tags=["events"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]
ReadSessionDep = Annotated[AsyncSession, Depends(get_read_session)]


@router.get(
    "/events",
    response_model=OutboxEventsPage,
    dependencies=[Depends(require_scope("read"))],
)
async def read_events(
    session: ReadSessionDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[int | None, Query(gt=0)] = None,
    status: Annotated[str | None, Query(pattern=r"^(PENDING|DELIVERED|DEAD_LETTER)$")] = None,
    event_type: Annotated[str | None, Query(max_length=64)] = None,
) -> OutboxEventsPage:
    return await outbox_service.list_events(
        session,
        limit=limit,
        cursor=cursor,
        status=status,
        event_type=event_type,
    )


@router.post(
    "/events/dispatch",
    response_model=DispatchSummary,
    dependencies=[Depends(require_scope("admin"))],
)
async def dispatch_events(
    session: SessionDep,
    batch_size: Annotated[int, Query(ge=1, le=200)] = 50,
) -> DispatchSummary:
    return await outbox_service.dispatch_pending_events(
        session,
        batch_size=batch_size,
        tenant_id=get_current_tenant_id(),
    )


@router.post(
    "/webhooks",
    response_model=WebhookCreatedRead,
    status_code=201,
    dependencies=[Depends(require_scope("admin"))],
)
async def register_webhook(
    data: WebhookCreate,
    session: SessionDep,
) -> WebhookCreatedRead:
    return await outbox_service.create_webhook(session, data)


@router.get(
    "/webhooks",
    response_model=list[WebhookRead],
    dependencies=[Depends(require_scope("read"))],
)
async def list_webhooks(session: ReadSessionDep) -> list[WebhookRead]:
    return await outbox_service.list_webhooks(session)


@router.delete(
    "/webhooks/{webhook_id}",
    response_model=WebhookRead,
    dependencies=[Depends(require_scope("admin"))],
)
async def delete_webhook(webhook_id: uuid.UUID, session: SessionDep) -> WebhookRead:
    return await outbox_service.delete_webhook(session, webhook_id)
