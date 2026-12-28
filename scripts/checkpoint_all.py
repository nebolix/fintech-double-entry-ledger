"""Batch CLI creating immutable balance checkpoints for high-volume accounts.

Finds accounts with at least ``--min-uncheckpointed`` ledger lines past their latest
checkpoint and appends a new immutable checkpoint inside each account's tenant context.
"""

import argparse
import asyncio
import json
import sys
import uuid

from sqlalchemy import text

from src.core.database import SessionFactory, engine
from src.core.tenancy import set_session_tenant, tenant_id_var
from src.services.ledger_service import create_balance_checkpoint

_CANDIDATES_SQL = """
WITH latest_cp AS (
    SELECT account_id, MAX(through_line_id) AS through_line_id
      FROM balance_checkpoints
     WHERE (CAST(:tid AS text) IS NULL OR tenant_id = CAST(:tid AS text))
     GROUP BY account_id
)
SELECT l.tenant_id, l.account_id, COUNT(*) AS uncheckpointed
  FROM ledger_lines l
  LEFT JOIN latest_cp cp ON cp.account_id = l.account_id
 WHERE (CAST(:tid AS text) IS NULL OR l.tenant_id = CAST(:tid AS text))
   AND l.id > COALESCE(cp.through_line_id, 0)
 GROUP BY l.tenant_id, l.account_id
HAVING COUNT(*) >= :min_lines
 ORDER BY COUNT(*) DESC
"""


async def run_checkpoints(*, min_uncheckpointed: int, tenant_id: str | None) -> dict[str, object]:
    checked = 0
    created = 0
    skipped = 0
    try:
        async with SessionFactory() as session:
            if tenant_id is not None:
                await set_session_tenant(session, tenant_id)
            rows = (
                await session.execute(
                    text(_CANDIDATES_SQL),
                    {"tid": tenant_id, "min_lines": min_uncheckpointed},
                )
            ).all()

        for row_tid, raw_account_id, _count in rows:
            checked += 1
            account_id = uuid.UUID(str(raw_account_id))
            token = tenant_id_var.set(str(row_tid))
            try:
                async with SessionFactory() as session:
                    _cp, was_created = await create_balance_checkpoint(session, account_id)
                if was_created:
                    created += 1
                else:
                    skipped += 1
            finally:
                tenant_id_var.reset(token)

        return {
            "checked_accounts": checked,
            "checkpoints_created": created,
            "checkpoints_skipped": skipped,
            "min_uncheckpointed": min_uncheckpointed,
            "tenant_filter": tenant_id,
        }
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Create balance checkpoints in batch")
    parser.add_argument(
        "--min-uncheckpointed",
        type=int,
        default=100,
        help="Minimum uncheckpointed lines required before checkpointing an account",
    )
    parser.add_argument(
        "--tenant",
        type=str,
        default=None,
        help="Optional tenant_id filter",
    )
    args = parser.parse_args()
    summary = asyncio.run(
        run_checkpoints(min_uncheckpointed=args.min_uncheckpointed, tenant_id=args.tenant)
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
