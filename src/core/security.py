"""SHA-256 hashed scoped API key authentication and management."""

import hashlib
import hmac
import secrets
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.database import get_session
from src.core.errors import ApiKeyNotFound, Forbidden, Unauthorized
from src.core.tenancy import get_current_tenant_id, set_session_tenant, tenant_id_var
from src.models.ledger import ApiKey
from src.schemas.ledger import ApiKeyCreate, ApiKeyCreatedRead, ApiKeyRead

VALID_SCOPES = frozenset({"read", "write", "admin"})


def hash_api_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def _extract_api_key(request: Request) -> str | None:
    header_key = request.headers.get("x-api-key")
    if header_key:
        return header_key.strip()
    auth = request.headers.get("authorization")
    if auth and auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return None


async def create_api_key(
    session: AsyncSession,
    data: ApiKeyCreate,
    *,
    allow_cross_tenant: bool = False,
) -> ApiKeyCreatedRead:
    current_tid = get_current_tenant_id()
    tid = data.tenant_id or current_tid
    if tid != current_tid and not allow_cross_tenant:
        raise Forbidden("cannot create API key for another tenant")
    await set_session_tenant(session, tid)
    raw_key = f"ldgr_{secrets.token_urlsafe(32)}"
    key_prefix = raw_key[:13]
    scopes = sorted(set(data.scopes))
    row = ApiKey(
        tenant_id=tid,
        name=data.name,
        key_prefix=key_prefix,
        key_hash=hash_api_key(raw_key),
        scopes=scopes,
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return ApiKeyCreatedRead(
        **ApiKeyRead.model_validate(row).model_dump(),
        raw_key=raw_key,
    )


async def list_api_keys(session: AsyncSession) -> list[ApiKeyRead]:
    tid = await set_session_tenant(session)
    rows = (
        (
            await session.execute(
                select(ApiKey).where(ApiKey.tenant_id == tid).order_by(ApiKey.created_at.desc())
            )
        )
        .scalars()
        .all()
    )
    return [ApiKeyRead.model_validate(row) for row in rows]


async def revoke_api_key(session: AsyncSession, key_id: uuid.UUID) -> ApiKeyRead:
    tid = await set_session_tenant(session)
    row = (
        await session.execute(select(ApiKey).where(ApiKey.id == key_id, ApiKey.tenant_id == tid))
    ).scalar_one_or_none()
    if row is None:
        raise ApiKeyNotFound(f"api key {key_id} not found")
    if row.is_active:
        row.is_active = False
        row.revoked_at = datetime.now(UTC)
        await session.commit()
        await session.refresh(row)
    return ApiKeyRead.model_validate(row)


def require_scope(required: str) -> Callable[..., Awaitable[None]]:
    """FastAPI dependency enforcing an API key scope when AUTH_ENABLED is true."""

    async def _dependency(
        request: Request,
        session: Annotated[AsyncSession, Depends(get_session)],
    ) -> None:
        settings = get_settings()
        if not settings.auth_enabled:
            return

        raw_key = _extract_api_key(request)
        if not raw_key:
            raise Unauthorized("missing API key")

        if settings.bootstrap_admin_key and hmac.compare_digest(
            raw_key, settings.bootstrap_admin_key
        ):
            request.scope["ledger_is_bootstrap_admin"] = True
            return

        row = (
            await session.execute(
                select(ApiKey).where(
                    ApiKey.key_hash == hash_api_key(raw_key),
                    ApiKey.is_active.is_(True),
                )
            )
        ).scalar_one_or_none()
        if row is None:
            raise Unauthorized("invalid or revoked API key")

        scopes = frozenset(row.scopes)
        effective = VALID_SCOPES if "admin" in scopes else scopes
        if required not in effective:
            raise Forbidden(f"missing required scope '{required}'")

        explicit_tenant = bool(request.scope.get("ledger_tenant_explicit", False))
        requested_tenant = get_current_tenant_id()
        if explicit_tenant and requested_tenant != row.tenant_id:
            raise Forbidden("API key is not authorized for requested tenant")

        tenant_id_var.set(row.tenant_id)
        request.scope["ledger_tenant_id"] = row.tenant_id

        row.last_used_at = datetime.now(UTC)
        await session.commit()

    return _dependency
