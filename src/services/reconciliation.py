"""Independent PostgreSQL reconciliation audit checking 6 core ledger invariants."""

from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.tenancy import set_session_tenant
from src.schemas.ledger import ReconciliationReport

_ENTRY_BALANCE_SQL = """
SELECT COUNT(*) FROM (
    SELECT entry_id, currency
      FROM ledger_lines
     WHERE (CAST(:tid AS text) IS NULL OR tenant_id = CAST(:tid AS text))
     GROUP BY entry_id, currency
    HAVING COALESCE(SUM(amount) FILTER (WHERE direction = 'DEBIT'), 0)
        <> COALESCE(SUM(amount) FILTER (WHERE direction = 'CREDIT'), 0)
) t
"""

_NEGATIVE_WALLET_SQL = """
SELECT COUNT(*) FROM (
    SELECT a.id
      FROM accounts a
      LEFT JOIN ledger_lines l ON l.account_id = a.id
     WHERE a.kind = 'WALLET'
       AND (CAST(:tid AS text) IS NULL OR a.tenant_id = CAST(:tid AS text))
     GROUP BY a.id
    HAVING COALESCE(
        SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE -l.amount END),
        0
    ) < 0
) t
"""

_NEGATIVE_AVAILABLE_SQL = """
SELECT COUNT(*) FROM (
    WITH bal AS (
        SELECT a.id,
               COALESCE(
                   SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE -l.amount END),
                   0
               ) AS posted
          FROM accounts a
          LEFT JOIN ledger_lines l ON l.account_id = a.id
         WHERE a.kind = 'WALLET'
           AND (CAST(:tid AS text) IS NULL OR a.tenant_id = CAST(:tid AS text))
         GROUP BY a.id
    ),
    h AS (
        SELECT account_id, COALESCE(SUM(amount), 0) AS held
          FROM holds
         WHERE status = 'ACTIVE'
           AND (expires_at IS NULL OR expires_at > now())
           AND (CAST(:tid AS text) IS NULL OR tenant_id = CAST(:tid AS text))
         GROUP BY account_id
    )
    SELECT bal.id
      FROM bal
      LEFT JOIN h ON h.account_id = bal.id
     WHERE bal.posted - COALESCE(h.held, 0) < 0
) t
"""

_CHECKPOINT_DRIFT_SQL = """
SELECT COUNT(*)
  FROM balance_checkpoints cp
 WHERE (CAST(:tid AS text) IS NULL OR cp.tenant_id = CAST(:tid AS text))
   AND cp.balance <> (
     SELECT COALESCE(
         SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE -l.amount END),
         0
     )
       FROM ledger_lines l
      WHERE l.account_id = cp.account_id
        AND l.id <= cp.through_line_id
 )
"""

_DOUBLE_REVERSAL_SQL = """
SELECT COUNT(*) FROM (
    SELECT reverses_entry_id
      FROM journal_entries
     WHERE reverses_entry_id IS NOT NULL
       AND (CAST(:tid AS text) IS NULL OR tenant_id = CAST(:tid AS text))
     GROUP BY reverses_entry_id
    HAVING COUNT(*) > 1
) t
"""

_CROSS_TENANT_ENTRY_SQL = """
SELECT COUNT(*)
  FROM ledger_lines l
  JOIN journal_entries j ON j.id = l.entry_id
  JOIN accounts a ON a.id = l.account_id
 WHERE (CAST(:tid AS text) IS NULL OR l.tenant_id = CAST(:tid AS text))
   AND (l.tenant_id <> j.tenant_id OR l.tenant_id <> a.tenant_id)
"""


async def run_reconciliation(
    session: AsyncSession,
    *,
    tenant_id: str | None = None,
) -> ReconciliationReport:
    """Run all six independent invariant audits and return a structured report."""
    if tenant_id is not None:
        await set_session_tenant(session, tenant_id)
    params = {"tid": tenant_id}
    entry_violations = int((await session.execute(text(_ENTRY_BALANCE_SQL), params)).scalar_one())
    negative_wallets = int((await session.execute(text(_NEGATIVE_WALLET_SQL), params)).scalar_one())
    negative_available = int(
        (await session.execute(text(_NEGATIVE_AVAILABLE_SQL), params)).scalar_one()
    )
    checkpoint_drift = int(
        (await session.execute(text(_CHECKPOINT_DRIFT_SQL), params)).scalar_one()
    )
    double_reversals = int((await session.execute(text(_DOUBLE_REVERSAL_SQL), params)).scalar_one())
    cross_tenant = int((await session.execute(text(_CROSS_TENANT_ENTRY_SQL), params)).scalar_one())

    ok = (
        entry_violations == 0
        and negative_wallets == 0
        and negative_available == 0
        and checkpoint_drift == 0
        and double_reversals == 0
        and cross_tenant == 0
    )
    return ReconciliationReport(
        ok=ok,
        entry_balance_violations=entry_violations,
        negative_wallet_balances=negative_wallets,
        negative_available_balances=negative_available,
        checkpoint_drift_count=checkpoint_drift,
        double_reversal_count=double_reversals,
        cross_tenant_violations=cross_tenant,
        checked_at=datetime.now(UTC),
    )
