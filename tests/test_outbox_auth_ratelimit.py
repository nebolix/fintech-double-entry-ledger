import time
import uuid

import httpx
import pytest
from sqlalchemy import text

from src.core.config import get_settings
from src.core.database import SessionFactory
from src.core.rate_limit import rate_limiter
from src.services.outbox_service import (
    dispatch_pending_events,
    sign_webhook_payload,
    verify_webhook_signature,
)
from tests.conftest import make_account, transfer


async def test_outbox_events_are_atomic_across_all_ledger_mutations(
    client: httpx.AsyncClient,
) -> None:
    treasury = await make_account(client, kind="SYSTEM", name="treasury")
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")

    # Fund Alice -> transfer.posted
    t_key = str(uuid.uuid4())
    t1 = await transfer(client, treasury, alice, 1_000, key=t_key)
    assert t1.status_code == 201
    # Replay does not emit a duplicate outbox event
    t1_replay = await transfer(client, treasury, alice, 1_000, key=t_key)
    assert t1_replay.status_code == 200

    # Failed transfer writes NO outbox event
    bad = await transfer(client, alice, bob, 5_000)
    assert bad.status_code == 422

    # Multi-leg entry -> journal_entry.posted
    je = await client.post(
        "/api/v1/journal-entries",
        json={
            "currency": "USD",
            "description": "multi",
            "lines": [
                {"account_id": alice, "direction": "DEBIT", "amount": 200},
                {"account_id": bob, "direction": "CREDIT", "amount": 200},
            ],
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert je.status_code == 201

    # Reversal -> entry.reversed
    rev = await client.post(
        f"/api/v1/journal-entries/{je.json()['id']}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev.status_code == 201

    # Hold create + capture -> hold.created, hold.captured
    h1 = await client.post(
        "/api/v1/holds",
        json={"account_id": alice, "amount": 300, "currency": "USD"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert h1.status_code == 201
    cap = await client.post(
        f"/api/v1/holds/{h1.json()['id']}/capture",
        json={"to_account_id": bob},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert cap.status_code == 201

    # Hold create + void -> hold.created, hold.voided
    h2 = await client.post(
        "/api/v1/holds",
        json={"account_id": alice, "amount": 100, "currency": "USD"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert h2.status_code == 201
    void = await client.post(
        f"/api/v1/holds/{h2.json()['id']}/void",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert void.status_code == 200

    # Keyset cursor pagination across all 7 events
    items: list[dict[str, object]] = []
    cursor: int | None = None
    while True:
        params: dict[str, int] = {"limit": 3}
        if cursor is not None:
            params["cursor"] = cursor
        r = await client.get("/api/v1/events", params=params)
        assert r.status_code == 200
        page = r.json()
        items.extend(page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert len(items) == 7
    event_types = [item["event_type"] for item in items]
    assert event_types == [
        "hold.voided",
        "hold.created",
        "hold.captured",
        "hold.created",
        "entry.reversed",
        "journal_entry.posted",
        "transfer.posted",
    ]

    # Filter by event_type
    filtered = await client.get("/api/v1/events", params={"event_type": "hold.created"})
    assert filtered.status_code == 200
    assert len(filtered.json()["items"]) == 2


async def test_webhook_hmac_delivery_retry_and_dead_letter(
    client: httpx.AsyncClient,
) -> None:
    now_ts = int(time.time())
    sample_body = b'{"hello":"world"}'
    sig = sign_webhook_payload("whsec_test_secret", now_ts, sample_body)
    assert verify_webhook_signature("whsec_test_secret", sig, sample_body, now=now_ts)
    assert not verify_webhook_signature("wrong_secret", sig, sample_body, now=now_ts)
    assert not verify_webhook_signature("whsec_test_secret", sig, b'{"tampered":true}', now=now_ts)
    assert not verify_webhook_signature("whsec_test_secret", sig, sample_body, now=now_ts + 301)

    wh_r = await client.post(
        "/api/v1/webhooks",
        json={"url": "https://example.com/hook", "event_types": ["transfer.posted"]},
    )
    assert wh_r.status_code == 201
    created = wh_r.json()
    secret = created["signing_secret"]
    wh_id = created["id"]

    # Listing hides signing_secret
    listed = await client.get("/api/v1/webhooks")
    assert listed.status_code == 200
    assert "signing_secret" not in listed.json()[0]

    treasury = await make_account(client, kind="SYSTEM")
    alice = await make_account(client)
    assert (await transfer(client, treasury, alice, 500)).status_code == 201

    received: list[tuple[dict[str, str], bytes]] = []

    async def ok_sender(url: str, headers: dict[str, str], body: bytes) -> int:
        received.append((headers, body))
        return 200

    async with SessionFactory() as session:
        summary = await dispatch_pending_events(session, sender=ok_sender)
    assert summary.claimed == 1
    assert summary.delivered == 1
    assert summary.retried == 0
    assert summary.dead_lettered == 0
    headers, raw_body = received[0]
    assert headers["X-Ledger-Event-Type"] == "transfer.posted"
    assert verify_webhook_signature(secret, headers["X-Ledger-Signature"], raw_body)

    # Failing deliveries retry with backoff, then dead-letter
    assert (await transfer(client, treasury, alice, 100)).status_code == 201

    async def fail_sender(url: str, headers: dict[str, str], body: bytes) -> int:
        return 500

    async with SessionFactory() as session:
        s1 = await dispatch_pending_events(session, max_attempts=2, sender=fail_sender)
    assert s1.retried == 1
    assert s1.dead_lettered == 0

    # Fast-forward next_attempt_at so retry fires immediately
    async with SessionFactory() as session, session.begin():
        await session.execute(
            text("UPDATE outbox_events SET next_attempt_at = now() - interval '1 minute'")
        )

    async with SessionFactory() as session:
        s2 = await dispatch_pending_events(session, max_attempts=2, sender=fail_sender)
    assert s2.dead_lettered == 1

    dl = await client.get("/api/v1/events", params={"status": "DEAD_LETTER"})
    assert dl.status_code == 200
    assert len(dl.json()["items"]) == 1
    assert dl.json()["items"][0]["attempts"] == 2

    # Soft-delete webhook
    deleted = await client.delete(f"/api/v1/webhooks/{wh_id}")
    assert deleted.status_code == 200
    assert deleted.json()["is_active"] is False


async def test_api_key_auth_scopes_and_revocation(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AUTH_ENABLED", "true")
    monkeypatch.setenv("BOOTSTRAP_ADMIN_KEY", "boot-admin-secret-key")
    get_settings.cache_clear()
    try:
        # Public probes stay open
        assert (await client.get("/health")).status_code == 200
        assert (await client.get("/metrics")).status_code == 200

        # Missing key -> 401
        missing = await client.get(f"/api/v1/accounts/{uuid.uuid4()}")
        assert missing.status_code == 401
        assert missing.json()["error"] == "unauthorized"

        admin_headers = {"X-API-Key": "boot-admin-secret-key"}
        rk_resp = await client.post(
            "/api/v1/api-keys",
            json={"name": "reader", "scopes": ["read"]},
            headers=admin_headers,
        )
        assert rk_resp.status_code == 201
        read_key = rk_resp.json()["raw_key"]
        read_key_id = rk_resp.json()["id"]

        wk_resp = await client.post(
            "/api/v1/api-keys",
            json={"name": "writer", "scopes": ["write"]},
            headers=admin_headers,
        )
        assert wk_resp.status_code == 201
        write_key = wk_resp.json()["raw_key"]

        # List hides raw_key and key_hash
        listed = await client.get("/api/v1/api-keys", headers=admin_headers)
        assert listed.status_code == 200
        for item in listed.json():
            assert "raw_key" not in item
            assert "key_hash" not in item

        # read key: GET allowed, POST denied (403), admin denied (403)
        read_headers = {"X-API-Key": read_key}
        assert (
            await client.get("/api/v1/ledger/trial-balance", headers=read_headers)
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/accounts",
                json={"name": "nope", "currency": "USD"},
                headers=read_headers,
            )
        ).status_code == 403
        assert (await client.get("/api/v1/api-keys", headers=read_headers)).status_code == 403

        # write key via Authorization: Bearer: POST allowed, admin denied (403)
        write_headers = {"Authorization": f"Bearer {write_key}"}
        assert (
            await client.post(
                "/api/v1/accounts",
                json={"name": "ok", "currency": "USD"},
                headers=write_headers,
            )
        ).status_code == 201
        assert (
            await client.post(
                "/api/v1/api-keys",
                json={"name": "escalate", "scopes": ["admin"]},
                headers=write_headers,
            )
        ).status_code == 403

        # Revoke read key -> 401
        rev = await client.delete(f"/api/v1/api-keys/{read_key_id}", headers=admin_headers)
        assert rev.status_code == 200
        assert rev.json()["is_active"] is False
        assert (
            await client.get("/api/v1/ledger/trial-balance", headers=read_headers)
        ).status_code == 401
    finally:
        monkeypatch.delenv("AUTH_ENABLED", raising=False)
        monkeypatch.delenv("BOOTSTRAP_ADMIN_KEY", raising=False)
        get_settings.cache_clear()


async def test_token_bucket_rate_limiting(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.setenv("RATE_LIMIT_BURST", "3")
    monkeypatch.setenv("RATE_LIMIT_RPM", "60")
    get_settings.cache_clear()
    rate_limiter.reset()
    try:
        remaining: list[int] = []
        for _ in range(3):
            r = await client.get("/api/v1/ledger/trial-balance")
            assert r.status_code == 200
            assert r.headers["x-ratelimit-limit"] == "3"
            assert "x-ratelimit-reset" in r.headers
            remaining.append(int(r.headers["x-ratelimit-remaining"]))
        assert remaining == [2, 1, 0]

        blocked = await client.get("/api/v1/ledger/trial-balance")
        assert blocked.status_code == 429
        assert blocked.json()["error"] == "rate_limit_exceeded"
        assert blocked.headers["x-ratelimit-remaining"] == "0"
        assert int(blocked.headers["retry-after"]) >= 1
        # Observability middleware still attaches X-Request-ID on 429
        assert "x-request-id" in blocked.headers

        # Health and metrics stay exempt
        assert (await client.get("/health")).status_code == 200
        assert (await client.get("/metrics")).status_code == 200
    finally:
        monkeypatch.delenv("RATE_LIMIT_ENABLED", raising=False)
        monkeypatch.delenv("RATE_LIMIT_BURST", raising=False)
        monkeypatch.delenv("RATE_LIMIT_RPM", raising=False)
        get_settings.cache_clear()
        rate_limiter.reset()
