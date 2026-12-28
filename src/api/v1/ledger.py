from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_read_session, get_session
from src.core.security import require_scope
from src.core.tenancy import get_current_tenant_id
from src.schemas.ledger import PruneIdempotencyResult, ReconciliationReport, TrialBalanceRead
from src.services import ledger_service
from src.services.reconciliation import run_reconciliation

router = APIRouter(prefix="/ledger", tags=["ledger"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]
ReadSessionDep = Annotated[AsyncSession, Depends(get_read_session)]


@router.get(
    "/trial-balance",
    response_model=TrialBalanceRead,
    dependencies=[Depends(require_scope("read"))],
)
async def read_trial_balance(session: ReadSessionDep) -> TrialBalanceRead:
    return await ledger_service.get_trial_balance(session)


@router.post(
    "/maintenance/prune-idempotency-keys",
    response_model=PruneIdempotencyResult,
    dependencies=[Depends(require_scope("admin"))],
)
async def prune_idempotency(
    session: SessionDep,
    older_than_hours: Annotated[int, Query(ge=0, le=8760)] = 24,
) -> PruneIdempotencyResult:
    return await ledger_service.prune_idempotency_keys(session, older_than_hours=older_than_hours)


@router.get(
    "/reconcile",
    response_model=ReconciliationReport,
    dependencies=[Depends(require_scope("admin"))],
)
async def reconcile_ledger(session: ReadSessionDep) -> ReconciliationReport:
    return await run_reconciliation(session, tenant_id=get_current_tenant_id())
