import asyncio
import uuid

import httpx
import pytest

from src.core.config import get_settings
from src.core.database import SessionFactory
from src.services.outbox_service import verify_webhook_signature
from src.services.reconciliation import run_reconciliation
from src.worker import run_worker
from tests.conftest import fund, make_account, transfer


async def test_security_headers_and_csp_scoping(client: httpx.AsyncClient) -> None:
    api_r = await client.get("/api/v1/ledger/trial-balance")
    assert api_r.status_code == 200
    assert api_r.headers["x-content-type-options"] == "nosniff"
    assert api_r.headers["x-frame-options"] == "DENY"
    assert api_r.headers["referrer-policy"] == "no-referrer"
    assert api_r.headers["cache-control"] == "no-store"
    assert api_r.headers["content-security-policy"] == "default-src 'none'; frame-ancestors 'none'"

    ui_r = await client.get("/ui")
    assert ui_r.status_code == 200
    assert "default-src 'self'" in ui_r.headers["content-security-policy"]

    docs_r = await client.get("/docs")
    assert docs_r.status_code == 200
    assert "content-security-policy" not in docs_r.headers


async def test_request_body_size_limit_returns_413(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAX_REQUEST_BODY_BYTES", "128")
    get_settings.cache_clear()
    try:
        oversized = {"name": "x" * 300, "currency": "USD"}
        r = await client.post("/api/v1/accounts", json=oversized)
        assert r.status_code == 413
        assert r.json()["error"] == "payload_too_large"
        assert r.headers["x-content-type-options"] == "nosniff"
        assert "x-request-id" in r.headers
    finally:
        monkeypatch.delenv("MAX_REQUEST_BODY_BYTES", raising=False)
        get_settings.cache_clear()


async def test_outbox_background_worker_drains_backlog_and_stops(
    client: httpx.AsyncClient,
) -> None:
    treasury = await make_account(client, kind="SYSTEM", name="treasury")
    alice = await make_account(client, name="alice")
    for _ in range(3):
        assert (await transfer(client, treasury, alice, 100)).status_code == 201

    wh_r = await client.post(
        "/api/v1/webhooks",
        json={"url": "https://example.com/worker-hook", "event_types": ["transfer.posted"]},
    )
    assert wh_r.status_code == 201
    secret = wh_r.json()["signing_secret"]

    seen: list[str] = []

    async def mock_sender(url: str, headers: dict[str, str], body: bytes) -> int:
        assert verify_webhook_signature(secret, headers["X-Ledger-Signature"], body)
        seen.append(headers["X-Ledger-Event-Id"])
        return 200

    stop = asyncio.Event()
    delivered = await run_worker(
        stop,
        poll_interval=0.05,
        batch_size=2,
        session_factory=SessionFactory,
        sender=mock_sender,
        max_cycles=3,
    )
    assert delivered == 3
    assert len(set(seen)) == 3

    pending = await client.get("/api/v1/events", params={"status": "PENDING"})
    assert pending.status_code == 200
    assert pending.json()["items"] == []


async def test_reconciliation_audit_endpoint_and_service(client: httpx.AsyncClient) -> None:
    alice_usd = await make_account(client, currency="USD", name="alice-usd")
    bob_usd = await make_account(client, currency="USD", name="bob-usd")
    alice_eur = await make_account(client, currency="EUR", name="alice-eur")
    await fund(client, alice_usd, 1_000, currency="USD")

    t1 = await transfer(client, alice_usd, bob_usd, 300, currency="USD")
    assert t1.status_code == 201
    rev = await client.post(
        f"/api/v1/journal-entries/{t1.json()['entry_id']}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev.status_code == 201

    hold_r = await client.post(
        "/api/v1/holds",
        json={"account_id": alice_usd, "amount": 200, "currency": "USD"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert hold_r.status_code == 201

    fx_r = await client.post(
        "/api/v1/fx/conversions",
        json={
            "from_account_id": alice_usd,
            "to_account_id": alice_eur,
            "source_amount": 500,
            "rate_numerator": 92,
            "rate_denominator": 100,
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert fx_r.status_code == 201

    cp_r = await client.post(f"/api/v1/accounts/{alice_usd}/checkpoints")
    assert cp_r.status_code == 201

    api_r = await client.get("/api/v1/ledger/reconcile")
    assert api_r.status_code == 200
    report = api_r.json()
    assert report["ok"] is True
    assert report["entry_balance_violations"] == 0
    assert report["negative_wallet_balances"] == 0
    assert report["negative_available_balances"] == 0
    assert report["checkpoint_drift_count"] == 0
    assert report["double_reversal_count"] == 0

    async with SessionFactory() as session:
        direct = await run_reconciliation(session)
    assert direct.ok is True
