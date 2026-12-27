import uuid

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.core.database import SessionFactory
from src.services.ledger_service import get_full_scan_balance
from tests.conftest import balance, fund, make_account, transfer


async def _create_hold(
    client: httpx.AsyncClient,
    account_id: str,
    amount: int,
    *,
    currency: str = "USD",
    description: str = "auth hold",
    expires_in_seconds: int | None = None,
    key: str | None = None,
) -> httpx.Response:
    payload: dict[str, object] = {
        "account_id": account_id,
        "amount": amount,
        "currency": currency,
        "description": description,
    }
    if expires_in_seconds is not None:
        payload["expires_in_seconds"] = expires_in_seconds
    return await client.post(
        "/api/v1/holds",
        json=payload,
        headers={"Idempotency-Key": key or str(uuid.uuid4())},
    )


async def test_hold_reserves_available_balance_and_partial_capture(
    client: httpx.AsyncClient,
) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    await fund(client, alice, 1_000)

    h_key = str(uuid.uuid4())
    hr = await _create_hold(client, alice, 500, key=h_key, description="hotel auth")
    assert hr.status_code == 201, hr.text
    hold = hr.json()
    assert hold["status"] == "ACTIVE"
    assert hold["captured_amount"] == 0

    # Replay returns cached hold
    h_replay = await _create_hold(client, alice, 500, key=h_key, description="hotel auth")
    assert h_replay.status_code == 200
    assert h_replay.headers["Idempotent-Replayed"] == "true"
    assert h_replay.json() == hold

    # Posted balance unchanged; available balance reduced by hold
    acct = (await client.get(f"/api/v1/accounts/{alice}")).json()
    assert acct["balance"] == 1_000
    assert acct["held_amount"] == 500
    assert acct["available_balance"] == 500

    # Spending above available_balance fails; spending within it succeeds
    over = await transfer(client, alice, bob, 501)
    assert over.status_code == 422
    assert over.json()["error"] == "insufficient_funds"

    ok_spend = await transfer(client, alice, bob, 200)
    assert ok_spend.status_code == 201

    # Partial capture (300 of 500) settles into an immutable journal entry
    c_key = str(uuid.uuid4())
    cr = await client.post(
        f"/api/v1/holds/{hold['id']}/capture",
        json={"to_account_id": bob, "amount": 300, "description": "final bill"},
        headers={"Idempotency-Key": c_key},
    )
    assert cr.status_code == 201, cr.text
    captured = cr.json()
    assert captured["status"] == "CAPTURED"
    assert captured["captured_amount"] == 300
    assert captured["capture_entry_id"] is not None

    # Replay capture
    c_replay = await client.post(
        f"/api/v1/holds/{hold['id']}/capture",
        json={"to_account_id": bob, "amount": 300, "description": "final bill"},
        headers={"Idempotency-Key": c_key},
    )
    assert c_replay.status_code == 200
    assert c_replay.headers["Idempotent-Replayed"] == "true"
    assert c_replay.json() == captured

    # Alice started 1000, spent 200, captured 300 -> balance=500, held=0, available=500
    acct_after = (await client.get(f"/api/v1/accounts/{alice}")).json()
    assert acct_after["balance"] == 500
    assert acct_after["held_amount"] == 0
    assert acct_after["available_balance"] == 500
    assert await balance(client, bob) == 500

    entry = await client.get(f"/api/v1/journal-entries/{captured['capture_entry_id']}")
    assert entry.status_code == 200
    assert len(entry.json()["lines"]) == 2


async def test_hold_void_and_error_cases(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    await fund(client, alice, 1_000)

    # Void releases funds without writing any ledger lines
    hr = await _create_hold(client, alice, 400)
    assert hr.status_code == 201
    hold_id = hr.json()["id"]

    v_key = str(uuid.uuid4())
    vr = await client.post(
        f"/api/v1/holds/{hold_id}/void",
        headers={"Idempotency-Key": v_key},
    )
    assert vr.status_code == 200
    assert vr.json()["status"] == "VOIDED"

    # Void replay
    v_replay = await client.post(
        f"/api/v1/holds/{hold_id}/void",
        headers={"Idempotency-Key": v_key},
    )
    assert v_replay.status_code == 200
    assert v_replay.headers["Idempotent-Replayed"] == "true"

    acct = (await client.get(f"/api/v1/accounts/{alice}")).json()
    assert acct["balance"] == 1_000
    assert acct["held_amount"] == 0
    assert acct["available_balance"] == 1_000

    # Capture or void after void -> 409
    assert (
        await client.post(
            f"/api/v1/holds/{hold_id}/capture",
            json={"to_account_id": bob},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 409
    assert (
        await client.post(
            f"/api/v1/holds/{hold_id}/void",
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 409

    # Capture > hold amount -> 422
    hr2 = await _create_hold(client, alice, 200)
    assert hr2.status_code == 201
    hold2_id = hr2.json()["id"]
    over = await client.post(
        f"/api/v1/holds/{hold2_id}/capture",
        json={"to_account_id": bob, "amount": 201},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert over.status_code == 422

    # Cross-endpoint idempotency key reuse -> 422
    tx_key = str(uuid.uuid4())
    assert (await transfer(client, alice, bob, 10, key=tx_key)).status_code == 201
    reuse = await _create_hold(client, alice, 10, key=tx_key)
    assert reuse.status_code == 422
    assert reuse.json()["error"] == "idempotency_key_reuse"

    # Expired hold does not reduce available_balance and cannot be captured
    hr3 = await _create_hold(client, alice, 300, expires_in_seconds=60)
    assert hr3.status_code == 201
    hold3_id = hr3.json()["id"]
    async with SessionFactory() as session, session.begin():
        await session.execute(
            text("UPDATE holds SET expires_at = now() - interval '5 minutes' WHERE id = :id"),
            {"id": uuid.UUID(hold3_id)},
        )
    acct_exp = (await client.get(f"/api/v1/accounts/{alice}")).json()
    # hr2 (200) is still active; expired hr3 (300) is excluded from held_amount
    assert acct_exp["held_amount"] == 200
    assert acct_exp["available_balance"] == 790

    cap_exp = await client.post(
        f"/api/v1/holds/{hold3_id}/capture",
        json={"to_account_id": bob},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert cap_exp.status_code == 409
    assert cap_exp.json()["error"] == "hold_expired"

    # Unknown hold -> 404
    assert (await client.get(f"/api/v1/holds/{uuid.uuid4()}")).status_code == 404
    assert (
        await client.post(
            f"/api/v1/holds/{uuid.uuid4()}/void",
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 404


async def test_balance_checkpoints_and_immutability(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")

    # Empty account cannot be checkpointed
    empty_cp = await client.post(f"/api/v1/accounts/{alice}/checkpoints")
    assert empty_cp.status_code == 422

    await fund(client, alice, 1_000)
    t1 = await transfer(client, alice, bob, 250)
    assert t1.status_code == 201

    cp1_r = await client.post(f"/api/v1/accounts/{alice}/checkpoints")
    assert cp1_r.status_code == 201, cp1_r.text
    cp1 = cp1_r.json()
    assert cp1["balance"] == 750

    # Calling again at the same through_line_id returns existing (200)
    cp1_dup = await client.post(f"/api/v1/accounts/{alice}/checkpoints")
    assert cp1_dup.status_code == 200
    assert cp1_dup.json()["id"] == cp1["id"]

    # Append more activity including reversal after checkpoint
    t2 = await transfer(client, alice, bob, 100)
    assert t2.status_code == 201
    rev = await client.post(
        f"/api/v1/journal-entries/{t1.json()['entry_id']}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev.status_code == 201

    # Checkpoint + delta balance MUST match full-scan derivation
    derived = await balance(client, alice)
    async with SessionFactory() as session:
        full_scan = await get_full_scan_balance(session, uuid.UUID(alice))
    assert derived == full_scan == 900

    cp2_r = await client.post(f"/api/v1/accounts/{alice}/checkpoints")
    assert cp2_r.status_code == 201
    cp2 = cp2_r.json()
    assert cp2["balance"] == 900
    assert cp2["through_line_id"] > cp1["through_line_id"]

    listed = await client.get(f"/api/v1/accounts/{alice}/checkpoints")
    assert listed.status_code == 200
    ids = [item["id"] for item in listed.json()]
    assert ids == [cp2["id"], cp1["id"]]

    # Append-only trigger forbids UPDATE/DELETE on balance_checkpoints
    for stmt in (
        "UPDATE balance_checkpoints SET balance = 0",
        "DELETE FROM balance_checkpoints",
    ):
        async with SessionFactory() as session:
            with pytest.raises(DBAPIError, match="append-only"):
                await session.execute(text(stmt))
                await session.commit()


async def test_trial_balance_and_observability(client: httpx.AsyncClient) -> None:
    usd_a = await make_account(client, currency="USD", name="usd_a")
    usd_b = await make_account(client, currency="USD", name="usd_b")
    eur_a = await make_account(client, currency="EUR", name="eur_a")
    await fund(client, usd_a, 1_000, currency="USD")
    await fund(client, eur_a, 500, currency="EUR")
    assert (await transfer(client, usd_a, usd_b, 200, currency="USD")).status_code == 201
    assert (await _create_hold(client, usd_a, 150, currency="USD")).status_code == 201

    tb_r = await client.get("/api/v1/ledger/trial-balance")
    assert tb_r.status_code == 200
    tb = tb_r.json()
    assert tb["balanced"] is True
    by_ccy = {c["currency"]: c for c in tb["currencies"]}
    assert set(by_ccy.keys()) == {"EUR", "USD"}
    assert by_ccy["USD"]["total_debits"] == by_ccy["USD"]["total_credits"] == 1_200
    assert by_ccy["USD"]["imbalance"] == 0
    assert by_ccy["USD"]["entry_count"] == 2
    assert by_ccy["USD"]["line_count"] == 4
    assert by_ccy["USD"]["active_holds_total"] == 150
    assert by_ccy["EUR"]["total_debits"] == by_ccy["EUR"]["total_credits"] == 500
    assert by_ccy["EUR"]["active_holds_total"] == 0

    # Request ID generated when absent and echoed when provided
    auto_r = await client.get("/health")
    assert "x-request-id" in auto_r.headers and auto_r.headers["x-request-id"]
    echo_r = await client.get("/health", headers={"X-Request-ID": "trace-abc-123"})
    assert echo_r.headers["x-request-id"] == "trace-abc-123"

    # Prometheus /metrics endpoint uses low-cardinality route templates
    m_r = await client.get("/metrics")
    assert m_r.status_code == 200
    assert m_r.headers["content-type"].startswith("text/plain; version=0.0.4")
    body = m_r.text
    assert "ledger_http_requests_total{" in body
    assert "ledger_http_request_duration_seconds_bucket{" in body
    assert 'ledger_operations_total{operation="transfer",status="ok"}' in body
    assert 'ledger_operations_total{operation="hold_create",status="ok"}' in body
    assert usd_a not in body
