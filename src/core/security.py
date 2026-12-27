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


async def create_api_key(session: AsyncSession, data: ApiKeyCreate) -> ApiKeyCreatedRead:
    raw_key = f"ldgr_{secrets.token_urlsafe(32)}"
    key_prefix = raw_key[:13]
    scopes = sorted(set(data.scopes))
    row = ApiKey(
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
    rows = (
        (await session.execute(select(ApiKey).order_by(ApiKey.created_at.desc()))).scalars().all()
    )
    return [ApiKeyRead.model_validate(row) for row in rows]


async def revoke_api_key(session: AsyncSession, key_id: uuid.UUID) -> ApiKeyRead:
    row = await session.get(ApiKey, key_id)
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

        row.last_used_at = datetime.now(UTC)
        await session.commit()

    return _dependency
