from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from src.api.v1 import (
    accounts,
    api_keys,
    events,
    fx,
    health,
    holds,
    journal_entries,
    ledger,
    transfers,
    ui,
)
from src.core.database import engine, read_engine
from src.core.errors import LedgerError
from src.core.hardening import SecurityHeadersAndSizeMiddleware
from src.core.observability import ObservabilityMiddleware, configure_logging
from src.core.rate_limit import RateLimitMiddleware
from src.core.tenancy import TenantMiddleware

configure_logging()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    yield
    await engine.dispose()
    if read_engine is not engine:
        await read_engine.dispose()


app = FastAPI(title="Double-Entry Ledger API", version="2.0.0", lifespan=lifespan)
app.add_middleware(SecurityHeadersAndSizeMiddleware)
app.add_middleware(RateLimitMiddleware)
app.add_middleware(TenantMiddleware)
app.add_middleware(ObservabilityMiddleware)


@app.exception_handler(LedgerError)
async def ledger_error_handler(_: Request, exc: LedgerError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code, content={"error": exc.code, "detail": exc.message}
    )


app.include_router(health.router)
app.include_router(ui.router)
app.include_router(accounts.router, prefix="/api/v1")
app.include_router(transfers.router, prefix="/api/v1")
app.include_router(journal_entries.router, prefix="/api/v1")
app.include_router(holds.router, prefix="/api/v1")
app.include_router(fx.router, prefix="/api/v1")
app.include_router(ledger.router, prefix="/api/v1")
app.include_router(events.router, prefix="/api/v1")
app.include_router(api_keys.router, prefix="/api/v1")
