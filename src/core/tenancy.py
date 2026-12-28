"""Multi-tenant context propagation and PostgreSQL RLS session binding."""

import json
import re
from collections.abc import Awaitable, Callable, MutableMapping
from contextvars import ContextVar
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.errors import InvalidTenant

DEFAULT_TENANT_ID = "default"
TENANT_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")

tenant_id_var: ContextVar[str] = ContextVar("tenant_id", default=DEFAULT_TENANT_ID)


def get_current_tenant_id() -> str:
    return tenant_id_var.get()


def validate_tenant_id(raw: str) -> str:
    candidate = raw.strip()
    if not TENANT_ID_PATTERN.match(candidate):
        raise InvalidTenant("invalid X-Tenant-ID: must match ^[a-z0-9][a-z0-9_-]{0,63}$")
    return candidate


async def set_session_tenant(session: AsyncSession, tenant_id: str | None = None) -> str:
    """Bind ``app.tenant_id`` locally for the current PostgreSQL transaction.

    Uses ``set_config(..., true)`` because asyncpg does not accept bind parameters in ``SET``.
    """
    tid = tenant_id if tenant_id is not None else get_current_tenant_id()
    await session.execute(
        text("SELECT set_config('app.tenant_id', :tid, true)"),
        {"tid": tid},
    )
    return tid


ASGIScope = MutableMapping[str, Any]
ASGIMessage = MutableMapping[str, Any]
ASGIReceive = Callable[[], Awaitable[ASGIMessage]]
ASGISend = Callable[[ASGIMessage], Awaitable[None]]
ASGIApp = Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]


class TenantMiddleware:
    """Pure ASGI middleware extracting and validating the X-Tenant-ID header."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        raw_tenant: str | None = None
        for raw_key, raw_value in scope.get("headers", []):
            if raw_key.lower() == b"x-tenant-id":
                raw_tenant = raw_value.decode("latin1")
                break

        if raw_tenant is None:
            tid = DEFAULT_TENANT_ID
            scope["ledger_tenant_explicit"] = False
        else:
            try:
                tid = validate_tenant_id(raw_tenant)
            except InvalidTenant as exc:
                body = json.dumps(
                    {"error": exc.code, "detail": exc.message},
                    separators=(",", ":"),
                ).encode("utf-8")
                await send(
                    {
                        "type": "http.response.start",
                        "status": exc.status_code,
                        "headers": [
                            (b"content-type", b"application/json"),
                            (b"content-length", str(len(body)).encode("latin1")),
                        ],
                    }
                )
                await send({"type": "http.response.body", "body": body})
                return
            scope["ledger_tenant_explicit"] = True

        scope["ledger_tenant_id"] = tid
        token = tenant_id_var.set(tid)
        try:
            await self.app(scope, receive, send)
        finally:
            tenant_id_var.reset(token)
