"""Transactional outbox events and HMAC-SHA256 webhook delivery."""

import hashlib
import hmac
import json
import secrets
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.crypto import decrypt_secret, encrypt_secret
from src.core.errors import InvalidWebhookUrl, WebhookNotFound
from src.core.observability import metrics
from src.core.ssrf import HostResolver, validate_webhook_url
from src.core.tenancy import get_current_tenant_id, set_session_tenant
from src.core.tracing import current_traceparent, format_traceparent, new_span_id, new_trace_id
from src.models.ledger import OutboxEvent, OutboxStatus, WebhookEndpoint
from src.schemas.ledger import (
    DispatchSummary,
    OutboxEventRead,
    OutboxEventsPage,
    WebhookCreate,
    WebhookCreatedRead,
    WebhookRead,
)

WebhookSender = Callable[[str, dict[str, str], bytes], Awaitable[int]]


def sign_webhook_payload(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed_content = f"{timestamp}.".encode() + raw_body
    mac = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify_webhook_signature(
    secret: str,
    header: str,
    raw_body: bytes,
    *,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> bool:
    parts: dict[str, str] = {}
    for segment in header.split(","):
        if "=" not in segment:
            continue
        k, v = segment.split("=", 1)
        parts[k.strip()] = v.strip()
    raw_ts = parts.get("t")
    provided = parts.get("v1")
    if not raw_ts or not provided or not raw_ts.isdigit():
        return False
    ts = int(raw_ts)
    current = int(time.time()) if now is None else now
    if abs(current - ts) > tolerance_seconds:
        return False
    expected = sign_webhook_payload(secret, ts, raw_body).split("v1=", 1)[1]
    return hmac.compare_digest(expected, provided)


def enqueue_event(
    session: AsyncSession,
    event_type: str,
    aggregate_id: uuid.UUID,
    payload: dict[str, Any],
    *,
    tenant_id: str | None = None,
) -> OutboxEvent:
    """Attach an outbox event to the caller's open transaction (no commit)."""
    tid = tenant_id if tenant_id is not None else get_current_tenant_id()
    event = OutboxEvent(
        tenant_id=tid,
        event_type=event_type,
        aggregate_id=aggregate_id,
        payload=payload,
    )
    session.add(event)
    return event


async def list_events(
    session: AsyncSession,
    *,
    limit: int = 50,
    cursor: int | None = None,
    status: str | None = None,
    event_type: str | None = None,
) -> OutboxEventsPage:
    tid = await set_session_tenant(session)
    stmt = select(OutboxEvent).where(OutboxEvent.tenant_id == tid)
    if cursor is not None:
        stmt = stmt.where(OutboxEvent.id < cursor)
    if status is not None:
        stmt = stmt.where(OutboxEvent.status == status)
    if event_type is not None:
        stmt = stmt.where(OutboxEvent.event_type == event_type)
    stmt = stmt.order_by(OutboxEvent.id.desc()).limit(limit + 1)
    rows = list((await session.execute(stmt)).scalars().all())
    has_more = len(rows) > limit
    page = rows[:limit]
    items = [OutboxEventRead.model_validate(row) for row in page]
    next_cursor = items[-1].id if has_more else None
    return OutboxEventsPage(items=items, next_cursor=next_cursor)


async def create_webhook(
    session: AsyncSession,
    data: WebhookCreate,
    *,
    resolver: HostResolver | None = None,
) -> WebhookCreatedRead:
    await validate_webhook_url(data.url, resolver=resolver)
    tid = await set_session_tenant(session)
    secret = data.signing_secret or f"whsec_{secrets.token_hex(24)}"
    stored_secret = encrypt_secret(secret)
    row = WebhookEndpoint(
        tenant_id=tid,
        url=data.url,
        signing_secret=stored_secret,
        event_types=sorted(set(data.event_types)),
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return WebhookCreatedRead(
        **WebhookRead.model_validate(row).model_dump(),
        signing_secret=secret,
    )


async def list_webhooks(session: AsyncSession) -> list[WebhookRead]:
    tid = await set_session_tenant(session)
    rows = (
        (
            await session.execute(
                select(WebhookEndpoint)
                .where(WebhookEndpoint.tenant_id == tid)
                .order_by(WebhookEndpoint.created_at.desc())
            )
        )
        .scalars()
        .all()
    )
    return [WebhookRead.model_validate(row) for row in rows]


async def delete_webhook(session: AsyncSession, webhook_id: uuid.UUID) -> WebhookRead:
    tid = await set_session_tenant(session)
    row = (
        await session.execute(
            select(WebhookEndpoint).where(
                WebhookEndpoint.id == webhook_id,
                WebhookEndpoint.tenant_id == tid,
            )
        )
    ).scalar_one_or_none()
    if row is None:
        raise WebhookNotFound(f"webhook {webhook_id} not found")
    if row.is_active:
        row.is_active = False
        await session.commit()
        await session.refresh(row)
    return WebhookRead.model_validate(row)


async def _default_sender(url: str, headers: dict[str, str], body: bytes) -> int:
    async with httpx.AsyncClient(timeout=5.0, follow_redirects=False) as client:
        response = await client.post(url, content=body, headers=headers)
        return response.status_code


async def dispatch_pending_events(
    session: AsyncSession,
    *,
    batch_size: int = 50,
    max_attempts: int | None = None,
    sender: WebhookSender | None = None,
    tenant_id: str | None = None,
    resolver: HostResolver | None = None,
) -> DispatchSummary:
    """Claim due pending outbox events with SKIP LOCKED and deliver to active webhooks."""
    limit_attempts = (
        max_attempts if max_attempts is not None else get_settings().outbox_max_attempts
    )
    deliver = sender or _default_sender
    delivered = 0
    retried = 0
    dead_lettered = 0
    url_check_cache: dict[str, str | None] = {}

    async with session.begin():
        wh_stmt = select(WebhookEndpoint).where(WebhookEndpoint.is_active.is_(True))
        ev_stmt = select(OutboxEvent).where(
            OutboxEvent.status == OutboxStatus.PENDING.value,
            OutboxEvent.next_attempt_at <= func.now(),
        )
        if tenant_id is not None:
            await set_session_tenant(session, tenant_id)
            wh_stmt = wh_stmt.where(WebhookEndpoint.tenant_id == tenant_id)
            ev_stmt = ev_stmt.where(OutboxEvent.tenant_id == tenant_id)

        webhooks = list((await session.execute(wh_stmt)).scalars().all())
        events = list(
            (
                await session.execute(
                    ev_stmt.order_by(OutboxEvent.id.asc())
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        now = datetime.now(UTC)
        now_ts = int(now.timestamp())
        traceparent = current_traceparent() or format_traceparent(new_trace_id(), new_span_id())

        for event in events:
            matching = [
                wh
                for wh in webhooks
                if wh.tenant_id == event.tenant_id
                and (not wh.event_types or event.event_type in wh.event_types)
            ]
            if not matching:
                event.status = OutboxStatus.DELIVERED.value
                event.delivered_at = now
                event.last_error = None
                delivered += 1
                metrics.inc_operation("outbox_dispatch", "delivered")
                continue

            envelope = {
                "id": event.id,
                "tenant_id": event.tenant_id,
                "type": event.event_type,
                "aggregate_id": str(event.aggregate_id),
                "data": event.payload,
                "created_at": event.created_at.isoformat(),
            }
            raw_body = json.dumps(envelope, separators=(",", ":"), sort_keys=True).encode("utf-8")

            last_err: str | None = None
            all_ok = True
            for wh in matching:
                if wh.url not in url_check_cache:
                    try:
                        await validate_webhook_url(wh.url, resolver=resolver)
                        url_check_cache[wh.url] = None
                    except InvalidWebhookUrl as exc:
                        url_check_cache[wh.url] = f"SSRF blocked: {exc.message}"
                ssrf_err = url_check_cache[wh.url]
                if ssrf_err is not None:
                    all_ok = False
                    last_err = ssrf_err
                    continue

                try:
                    plain_secret = decrypt_secret(wh.signing_secret)
                except Exception as exc:  # noqa: BLE001
                    all_ok = False
                    last_err = f"SecretDecryptError: {exc}"
                    continue

                headers = {
                    "Content-Type": "application/json",
                    "X-Ledger-Event-Id": str(event.id),
                    "X-Ledger-Event-Type": event.event_type,
                    "X-Ledger-Tenant-ID": event.tenant_id,
                    "X-Ledger-Signature": sign_webhook_payload(plain_secret, now_ts, raw_body),
                    "traceparent": traceparent,
                }
                try:
                    status_code = await deliver(wh.url, headers, raw_body)
                    if not (200 <= status_code < 300):
                        all_ok = False
                        last_err = f"HTTP {status_code} from {wh.url}"
                except Exception as exc:  # noqa: BLE001
                    all_ok = False
                    last_err = f"{type(exc).__name__}: {exc}"

            event.attempts += 1
            if all_ok:
                event.status = OutboxStatus.DELIVERED.value
                event.delivered_at = now
                event.last_error = None
                delivered += 1
                metrics.inc_operation("outbox_dispatch", "delivered")
            elif event.attempts >= limit_attempts:
                event.status = OutboxStatus.DEAD_LETTER.value
                event.last_error = (last_err or "delivery failed")[:500]
                dead_lettered += 1
                metrics.inc_operation("outbox_dispatch", "dead_letter")
            else:
                backoff_seconds = min(300, 2**event.attempts)
                event.next_attempt_at = now + timedelta(seconds=backoff_seconds)
                event.last_error = (last_err or "delivery failed")[:500]
                retried += 1
                metrics.inc_operation("outbox_dispatch", "retry")

    return DispatchSummary(
        claimed=len(events),
        delivered=delivered,
        retried=retried,
        dead_lettered=dead_lettered,
    )
