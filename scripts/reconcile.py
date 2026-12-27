"""Standalone CLI running independent ledger reconciliation checks.

Exits 0 when all invariants pass, 1 when any violation is detected.
"""

import asyncio
import sys

from src.core.database import SessionFactory, engine
from src.services.reconciliation import run_reconciliation


async def _main() -> int:
    try:
        async with SessionFactory() as session:
            report = await run_reconciliation(session)
        print(report.model_dump_json(indent=2))
        return 0 if report.ok else 1
    finally:
        await engine.dispose()


if __name__ == "__main__":
    sys.exit(asyncio.run(_main()))
