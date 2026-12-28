"""Enterprise scale, security, observability, and multi-tenancy RLS test suite."""

import asyncio
import csv
import io
import json
import logging
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from src.core.config import get_settings
from src.core.crypto import ENC_PREFIX, decrypt_secret, encrypt_secret
from src.core.database import SessionFactory
from src.core.observability import metrics
from src.core.rate_limit import rate_limiter
from src.core.tenancy import tenant_id_var
from src.core.tracing import set_span_exporter
from src.main import app
from src.schemas.ledger import WebhookCreate
from src.sdk import LedgerClient
from src.services.outbox_service import (
    create_webhook,
    dispatch_pending_events,
    verify_webhook_signature,
)
from tests.conftest import make_account, transfer


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://127.0.0.1/hook",
        "http://localhost/hook",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.5/hook",
        "http://[::1]/hook",
        "http://[::ffff:127.0.0.1]/hook",
        "https://user:pass@example.com/hook",
    ],
)
async def test_webhook_ssrf_blocks_private_and_credentialed_urls(
    client: httpx.AsyncClient,
    bad_url: str,
) -> None:
    resp = await client.post("/api/v1/webhooks", json={"url": bad_url})
    assert resp.status_code == 422, (
        f"expected 422 for {bad_url}, got {resp.status_code}: {resp.text}"
    )
    assert resp.json()["error"] == "invalid_webhook_url"


async def test_webhook_ssrf_blocks_dns_rebinding_at_dispatch(client: httpx.AsyncClient) -> None:
    async def public_resolver(host: str, port: int) -> list[str]:
        return ["93.184.216.34"]

    async def rebind_resolver(host: str, port: int) -> list[str]:
        return ["169.254.169.254"]

    async with SessionFactory() as session:
        created = await create_webhook(
            session,
            WebhookCreate(url="https://rebind.example.test/hook", event_types=["transfer.posted"]),
            resolver=public_resolver,
        )
    assert created.url == "https://rebind.example.test/hook"

    treasury = await make_account(client, kind="SYSTEM")
    alice = await make_account(client)
    assert (await transfer(client, treasury, alice, 250)).status_code == 201

    called = False

    async def forbidden_sender(url: str, headers: dict[str, str], body: bytes) -> int:
        nonlocal called
        called = True
        return 200

    async with SessionFactory() as session:
        summary = await dispatch_pending_events(
            session,
            sender=forbidden_sender,
            resolver=rebind_resolver,
        )
    assert not called
    assert summary.claimed == 1
    assert summary.delivered == 0
    assert summary.retried == 1

    ev = await client.get("/api/v1/events")
    assert ev.status_code == 200
    assert "SSRF blocked" in (ev.json()["items"][0]["last_error"] or "")


async def test_webhook_signing_secret_encrypted_at_rest_and_tamper_checked(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enc_key = "super-secret-master-encryption-key-v2"
    # Direct crypto unit check including tamper detection and legacy plaintext passthrough
    sample = "whsec_unit_test_secret_123456"
    encrypted = encrypt_secret(sample, key=enc_key)
    assert encrypted.startswith(ENC_PREFIX)
    assert sample not in encrypted
    assert decrypt_secret(encrypted, key=enc_key) == sample
    assert decrypt_secret("whsec_legacy_plaintext", key=enc_key) == "whsec_legacy_plaintext"
    tampered = encrypted[:-2] + ("AA" if not encrypted.endswith("AA") else "BB")
    with pytest.raises(ValueError, match="authentication"):
        decrypt_secret(tampered, key=enc_key)

    monkeypatch.setenv("WEBHOOK_SECRET_ENCRYPTION_KEY", enc_key)
    get_settings.cache_clear()
    try:
        wh_resp = await client.post(
            "/api/v1/webhooks",
            json={"url": "https://example.com/encrypted-hook", "event_types": ["transfer.posted"]},
        )
        assert wh_resp.status_code == 201, wh_resp.text
        plain_secret = wh_resp.json()["signing_secret"]
        wh_id = uuid.UUID(wh_resp.json()["id"])

        async with SessionFactory() as session:
            raw_stored = (
                await session.execute(
                    text("SELECT signing_secret FROM webhook_endpoints WHERE id = :id"),
                    {"id": wh_id},
                )
            ).scalar_one()
        assert str(raw_stored).startswith(ENC_PREFIX)
        assert plain_secret not in str(raw_stored)

        treasury = await make_account(client, kind="SYSTEM")
        alice = await make_account(client)
        assert (await transfer(client, treasury, alice, 777)).status_code == 201

        seen_headers: list[dict[str, str]] = []
        seen_bodies: list[bytes] = []

        async def mock_sender(url: str, headers: dict[str, str], body: bytes) -> int:
            seen_headers.append(headers)
            seen_bodies.append(body)
            return 200

        async with SessionFactory() as session:
            summary = await dispatch_pending_events(session, sender=mock_sender)
        assert summary.delivered == 1
        assert verify_webhook_signature(
            plain_secret,
            seen_headers[0]["X-Ledger-Signature"],
            seen_bodies[0],
        )
        assert "traceparent" in seen_headers[0]
        assert seen_headers[0]["X-Ledger-Tenant-ID"] == "default"
    finally:
        monkeypatch.delenv("WEBHOOK_SECRET_ENCRYPTION_KEY", raising=False)
        get_settings.cache_clear()


async def test_point_in_time_as_of_balance_and_csv_statement_export(
    client: httpx.AsyncClient,
) -> None:
    treasury = await make_account(client, kind="SYSTEM", name="treasury")
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")

    t0 = datetime.now(UTC)
    await asyncio.sleep(0.05)

    r1 = await client.post(
        "/api/v1/transfers",
        json={
            "from_account_id": treasury,
            "to_account_id": alice,
            "amount": 1000,
            "currency": "USD",
            "description": "initial deposit",
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r1.status_code == 201
    await asyncio.sleep(0.05)
    t1 = datetime.now(UTC)
    await asyncio.sleep(0.05)

    hold_r = await client.post(
        "/api/v1/holds",
        json={
            "account_id": alice,
            "amount": 300,
            "currency": "USD",
            "description": "hotel auth",
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert hold_r.status_code == 201
    hold_id = hold_r.json()["id"]
    await asyncio.sleep(0.05)
    t2 = datetime.now(UTC)
    await asyncio.sleep(0.05)

    cap_r = await client.post(
        f"/api/v1/holds/{hold_id}/capture",
        json={"to_account_id": bob, "amount": 200, "description": "=CMD|'/C calc'!A0"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert cap_r.status_code == 201
    await asyncio.sleep(0.05)
    t3 = datetime.now(UTC)

    # Historical snapshots
    snap0 = (await client.get(f"/api/v1/accounts/{alice}", params={"as_of": t0.isoformat()})).json()
    assert (snap0["balance"], snap0["held_amount"], snap0["available_balance"]) == (0, 0, 0)

    snap1 = (await client.get(f"/api/v1/accounts/{alice}", params={"as_of": t1.isoformat()})).json()
    assert (snap1["balance"], snap1["held_amount"], snap1["available_balance"]) == (1000, 0, 1000)

    snap2 = (await client.get(f"/api/v1/accounts/{alice}", params={"as_of": t2.isoformat()})).json()
    assert (snap2["balance"], snap2["held_amount"], snap2["available_balance"]) == (1000, 300, 700)

    snap3 = (await client.get(f"/api/v1/accounts/{alice}", params={"as_of": t3.isoformat()})).json()
    assert (snap3["balance"], snap3["held_amount"], snap3["available_balance"]) == (800, 0, 800)

    # Full CSV export + formula injection neutralization
    csv_resp = await client.get(f"/api/v1/accounts/{alice}/statement.csv")
    assert csv_resp.status_code == 200
    assert "text/csv" in csv_resp.headers["content-type"]
    assert f"statement-{alice}.csv" in csv_resp.headers["content-disposition"]

    rows = list(csv.DictReader(io.StringIO(csv_resp.text)))
    assert len(rows) == 2
    assert int(rows[0]["running_balance"]) == 1000
    assert rows[0]["description"] == "initial deposit"
    assert int(rows[1]["running_balance"]) == 800
    assert rows[1]["description"] == "'=CMD|'/C calc'!A0"

    # Filtered CSV preserves exact opening balance
    filtered_csv = await client.get(
        f"/api/v1/accounts/{alice}/statement.csv",
        params={"from": t2.isoformat(), "to": t3.isoformat()},
    )
    assert filtered_csv.status_code == 200
    f_rows = list(csv.DictReader(io.StringIO(filtered_csv.text)))
    assert len(f_rows) == 1
    assert int(f_rows[0]["signed_amount"]) == -200
    assert int(f_rows[0]["running_balance"]) == 800

    # SDK coverage for as_of and export_statement_csv
    async with LedgerClient(
        base_url="http://test",
        tenant_id="default",
        transport=httpx.ASGITransport(app=app),
    ) as sdk:
        hist = await sdk.get_account(alice, as_of=t2)
        assert hist.held_amount == 300
        assert hist.available_balance == 700
        exported = await sdk.export_statement_csv(alice, from_ts=t2, to_ts=t3)
        assert "'=CMD|'/C calc'!A0" in exported


async def test_redis_rate_limiter_resp_stub_and_memory_fallback(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    buckets: dict[str, tuple[float, float]] = {}

    async def read_resp(reader: asyncio.StreamReader) -> list[str]:
        header = await reader.readline()
        assert header.startswith(b"*")
        count = int(header[1:].strip())
        parts: list[str] = []
        for _ in range(count):
            bulk = await reader.readline()
            length = int(bulk[1:].strip())
            data = await reader.readexactly(length + 2)
            parts.append(data[:-2].decode("utf-8"))
        return parts

    async def handle_redis(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while not reader.at_eof():
                cmd = await read_resp(reader)
                if not cmd:
                    break
                op = cmd[0].upper()
                if op == "EVAL":
                    key = cmd[3]
                    cap = float(cmd[4])
                    rate = float(cmd[5])
                    now = float(cmd[6])
                    tokens, ts = buckets.get(key, (cap, now))
                    tokens = min(cap, tokens + max(0.0, now - ts) * rate)
                    if tokens >= 1.0:
                        tokens -= 1.0
                        allowed = 1
                        remaining = int(tokens)
                        reset = int(now + 1)
                    else:
                        allowed = 0
                        remaining = 0
                        reset = int(now + 2)
                    buckets[key] = (tokens, now)
                    writer.write(
                        f"*3\r\n:{allowed}\r\n:{remaining}\r\n:{reset}\r\n".encode("ascii")
                    )
                    await writer.drain()
                else:
                    writer.write(b"+OK\r\n")
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle_redis, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.setenv("RATE_LIMIT_BACKEND", "redis")
    monkeypatch.setenv("REDIS_URL", f"redis://127.0.0.1:{port}/0")
    monkeypatch.setenv("RATE_LIMIT_BURST", "2")
    monkeypatch.setenv("RATE_LIMIT_RPM", "60")
    get_settings.cache_clear()
    rate_limiter.reset()
    try:
        r1 = await client.get("/api/v1/ledger/trial-balance")
        r2 = await client.get("/api/v1/ledger/trial-balance")
        r3 = await client.get("/api/v1/ledger/trial-balance")
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 429
        assert r1.headers["x-ratelimit-remaining"] == "1"
        assert r2.headers["x-ratelimit-remaining"] == "0"
    finally:
        server.close()
        await server.wait_closed()

    # Now point at closed port -> graceful fallback to in-memory limiter
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:1/0")
    get_settings.cache_clear()
    rate_limiter.reset()
    try:
        fb = await client.get("/api/v1/ledger/trial-balance")
        assert fb.status_code == 200
        assert 'ledger_operations_total{operation="rate_limit",status="redis_fallback"}' in (
            metrics.render()
        )
    finally:
        monkeypatch.delenv("RATE_LIMIT_ENABLED", raising=False)
        monkeypatch.delenv("RATE_LIMIT_BACKEND", raising=False)
        monkeypatch.delenv("REDIS_URL", raising=False)
        monkeypatch.delenv("RATE_LIMIT_BURST", raising=False)
        monkeypatch.delenv("RATE_LIMIT_RPM", raising=False)
        get_settings.cache_clear()
        rate_limiter.reset()


async def test_w3c_traceparent_propagation_and_otlp_export(
    client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    exported: list[dict[str, Any]] = []

    async def capture_exporter(payload: dict[str, Any]) -> None:
        exported.append(payload)

    incoming_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    incoming_parent_id = "00f067aa0ba902b7"
    incoming_tp = f"00-{incoming_trace_id}-{incoming_parent_id}-01"

    set_span_exporter(capture_exporter)
    access_logger = logging.getLogger("ledger.access")
    records: list[str] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.getMessage())

    handler = _ListHandler()
    access_logger.addHandler(handler)
    try:
        resp = await client.get(
            "/api/v1/ledger/trial-balance",
            headers={"traceparent": incoming_tp, "X-Tenant-ID": "trace-tenant"},
        )
        assert resp.status_code == 200
        resp_tp = resp.headers["traceparent"]
        parts = resp_tp.split("-")
        assert parts[0] == "00"
        assert parts[1] == incoming_trace_id
        assert parts[2] != incoming_parent_id
        assert len(parts[2]) == 16

        await asyncio.sleep(0.05)
        assert len(exported) >= 1
        span = exported[-1]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        assert span["traceId"] == incoming_trace_id
        assert span["parentSpanId"] == incoming_parent_id
        assert span["spanId"] == parts[2]

        log_obj = json.loads(records[-1])
        assert log_obj["trace_id"] == incoming_trace_id
        assert log_obj["span_id"] == parts[2]
        assert log_obj["tenant_id"] == "trace-tenant"
    finally:
        set_span_exporter(None)
        access_logger.removeHandler(handler)


async def test_multi_tenant_api_auth_idempotency_and_postgresql_rls(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Invalid tenant rejected
    bad = await client.get("/api/v1/accounts", headers={"X-Tenant-ID": "../bad!"})
    assert bad.status_code == 400
    assert bad.json()["error"] == "invalid_tenant"

    ta = {"X-Tenant-ID": "tenant_a"}
    tb = {"X-Tenant-ID": "tenant_b"}

    a_treasury = (
        await client.post(
            "/api/v1/accounts",
            json={"name": "treasury-a", "currency": "USD", "kind": "SYSTEM"},
            headers=ta,
        )
    ).json()["id"]
    a_alice = (
        await client.post(
            "/api/v1/accounts",
            json={"name": "alice-a", "currency": "USD"},
            headers=ta,
        )
    ).json()["id"]
    b_treasury = (
        await client.post(
            "/api/v1/accounts",
            json={"name": "treasury-b", "currency": "USD", "kind": "SYSTEM"},
            headers=tb,
        )
    ).json()["id"]
    b_bob = (
        await client.post(
            "/api/v1/accounts",
            json={"name": "bob-b", "currency": "USD"},
            headers=tb,
        )
    ).json()["id"]

    # Same Idempotency-Key succeeds independently across tenants
    shared_key = "shared-idem-key-001"
    ta_tx = await client.post(
        "/api/v1/transfers",
        json={
            "from_account_id": a_treasury,
            "to_account_id": a_alice,
            "amount": 500,
            "currency": "USD",
        },
        headers={**ta, "Idempotency-Key": shared_key},
    )
    tb_tx = await client.post(
        "/api/v1/transfers",
        json={
            "from_account_id": b_treasury,
            "to_account_id": b_bob,
            "amount": 900,
            "currency": "USD",
        },
        headers={**tb, "Idempotency-Key": shared_key},
    )
    assert ta_tx.status_code == 201
    assert tb_tx.status_code == 201
    assert ta_tx.json()["entry_id"] != tb_tx.json()["entry_id"]

    # Cross-tenant isolation checks
    assert (await client.get(f"/api/v1/accounts/{a_alice}", headers=tb)).status_code == 404
    assert (
        await client.post(
            "/api/v1/transfers",
            json={
                "from_account_id": b_treasury,
                "to_account_id": a_alice,
                "amount": 100,
                "currency": "USD",
            },
            headers={**tb, "Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 404

    tb_trial = (await client.get("/api/v1/ledger/trial-balance", headers=tb)).json()
    assert tb_trial["currencies"][0]["total_credits"] == 900

    # Tenant-scoped reconciliation reports clean and zero cross-tenant violations
    rec = (await client.get("/api/v1/ledger/reconcile", headers=ta)).json()
    assert rec["ok"] is True
    assert rec["cross_tenant_violations"] == 0

    # Database-layer PostgreSQL RLS enforcement proof via non-superuser role
    async with SessionFactory() as session, session.begin():
        await session.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_rls_tester') THEN
                        CREATE ROLE ledger_rls_tester NOLOGIN NOSUPERUSER NOBYPASSRLS;
                    END IF;
                END $$;
                """
            )
        )
        await session.execute(text("GRANT SELECT, INSERT ON accounts TO ledger_rls_tester"))
        await session.execute(text("SET LOCAL ROLE ledger_rls_tester"))
        await session.execute(text("SELECT set_config('app.tenant_id', 'tenant_a', true)"))

        visible = (await session.execute(text("SELECT id::text FROM accounts"))).scalars().all()
        assert set(visible) == {a_treasury, a_alice}
        assert b_bob not in visible

        with pytest.raises(ProgrammingError):
            await session.execute(
                text(
                    "INSERT INTO accounts (id, tenant_id, name, currency, kind, status)"
                    " VALUES (:id, 'tenant_b', 'evil', 'USD', 'WALLET', 'ACTIVE')"
                ),
                {"id": uuid.uuid4()},
            )

    # Tenant-bound API key auth enforcement
    monkeypatch.setenv("AUTH_ENABLED", "true")
    monkeypatch.setenv("BOOTSTRAP_ADMIN_KEY", "boot-rls-admin")
    get_settings.cache_clear()
    try:
        admin_h = {"X-API-Key": "boot-rls-admin"}
        key_a_resp = await client.post(
            "/api/v1/api-keys",
            json={"name": "tenant-a-key", "scopes": ["read", "write"], "tenant_id": "tenant_a"},
            headers=admin_h,
        )
        assert key_a_resp.status_code == 201
        key_a = key_a_resp.json()["raw_key"]

        # Valid implicit tenant (bound to tenant_a)
        ok_a = await client.get(f"/api/v1/accounts/{a_alice}", headers={"X-API-Key": key_a})
        assert ok_a.status_code == 200

        # Explicit spoofed X-Tenant-ID rejected with 403
        spoof = await client.get(
            f"/api/v1/accounts/{b_bob}",
            headers={"X-API-Key": key_a, "X-Tenant-ID": "tenant_b"},
        )
        assert spoof.status_code == 403
        assert spoof.json()["error"] == "forbidden"
    finally:
        monkeypatch.delenv("AUTH_ENABLED", raising=False)
        monkeypatch.delenv("BOOTSTRAP_ADMIN_KEY", raising=False)
        get_settings.cache_clear()
        tenant_id_var.set("default")
