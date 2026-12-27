import uuid

import httpx
import pytest
from sqlalchemy import text

from src.core.database import SessionFactory
from src.main import app
from src.sdk import LedgerAPIError, LedgerClient
from tests.conftest import balance, fund, make_account, transfer


async def test_account_listing_and_lifecycle_guards(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, currency="USD", name="alice")
    bob = await make_account(client, currency="USD", name="bob")
    eur = await make_account(client, currency="EUR", name="eur-wallet")
    await fund(client, alice, 500, currency="USD")

    # Listing with filters
    usd_wallets = (
        await client.get("/api/v1/accounts", params={"currency": "USD", "kind": "WALLET"})
    ).json()
    assert len(usd_wallets) == 2
    assert {a["id"] for a in usd_wallets} == {alice, bob}
    assert next(a for a in usd_wallets if a["id"] == alice)["balance"] == 500

    # Freeze Alice: debits and holds blocked, credits still allowed
    fr = await client.patch(f"/api/v1/accounts/{alice}/status", json={"status": "FROZEN"})
    assert fr.status_code == 200
    assert fr.json()["status"] == "FROZEN"

    out_tx = await transfer(client, alice, bob, 100)
    assert out_tx.status_code == 409
    assert out_tx.json()["error"] == "account_frozen"

    hold_r = await client.post(
        "/api/v1/holds",
        json={"account_id": alice, "amount": 50, "currency": "USD"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert hold_r.status_code == 409
    assert hold_r.json()["error"] == "account_frozen"

    # Incoming credit still succeeds while frozen
    await fund(client, alice, 100, currency="USD")
    assert await balance(client, alice) == 600

    # Unfreeze restores outgoing transfers
    unfr = await client.patch(f"/api/v1/accounts/{alice}/status", json={"status": "ACTIVE"})
    assert unfr.status_code == 200
    assert (await transfer(client, alice, bob, 600)).status_code == 201
    assert await balance(client, alice) == 0

    # Cannot close Bob while balance > 0
    close_bob = await client.patch(f"/api/v1/accounts/{bob}/status", json={"status": "CLOSED"})
    assert close_bob.status_code == 422

    # Close Alice at zero balance -> blocks debits, credits, and reopening
    close_alice = await client.patch(f"/api/v1/accounts/{alice}/status", json={"status": "CLOSED"})
    assert close_alice.status_code == 200
    assert close_alice.json()["status"] == "CLOSED"

    to_closed = await transfer(client, bob, alice, 10)
    assert to_closed.status_code == 409
    assert to_closed.json()["error"] == "account_closed"

    reopen = await client.patch(f"/api/v1/accounts/{alice}/status", json={"status": "ACTIVE"})
    assert reopen.status_code == 409
    assert reopen.json()["error"] == "account_closed"

    # Outbox emitted status changes
    evs = await client.get("/api/v1/events", params={"event_type": "account.status_changed"})
    assert evs.status_code == 200
    assert len(evs.json()["items"]) == 3

    # Unused EUR wallet still active
    eur_list = (await client.get("/api/v1/accounts", params={"status": "ACTIVE"})).json()
    assert eur in {a["id"] for a in eur_list}


async def test_fx_conversion_and_reversal_keep_both_currencies_balanced(
    client: httpx.AsyncClient,
) -> None:
    alice_usd = await make_account(client, currency="USD", name="alice-usd")
    alice_eur = await make_account(client, currency="EUR", name="alice-eur")
    other_usd = await make_account(client, currency="USD", name="other-usd")
    await fund(client, alice_usd, 10_000, currency="USD")

    fx_key = str(uuid.uuid4())
    fx_r = await client.post(
        "/api/v1/fx/conversions",
        json={
            "from_account_id": alice_usd,
            "to_account_id": alice_eur,
            "source_amount": 10_000,
            "rate_numerator": 92,
            "rate_denominator": 100,
            "description": "USD to EUR",
        },
        headers={"Idempotency-Key": fx_key},
    )
    assert fx_r.status_code == 201, fx_r.text
    fx = fx_r.json()
    assert fx["source_amount"] == 10_000
    assert fx["source_currency"] == "USD"
    assert fx["target_amount"] == 9_200
    assert fx["target_currency"] == "EUR"

    # Replay returns cached response
    fx_replay = await client.post(
        "/api/v1/fx/conversions",
        json={
            "from_account_id": alice_usd,
            "to_account_id": alice_eur,
            "source_amount": 10_000,
            "rate_numerator": 92,
            "rate_denominator": 100,
            "description": "USD to EUR",
        },
        headers={"Idempotency-Key": fx_key},
    )
    assert fx_replay.status_code == 200
    assert fx_replay.headers["Idempotent-Replayed"] == "true"

    assert await balance(client, alice_usd) == 0
    assert await balance(client, alice_eur) == 9_200

    # Per-currency trial balance stays strictly balanced
    tb = (await client.get("/api/v1/ledger/trial-balance")).json()
    assert tb["balanced"] is True
    by_ccy = {c["currency"]: c for c in tb["currencies"]}
    assert by_ccy["USD"]["imbalance"] == 0
    assert by_ccy["EUR"]["imbalance"] == 0

    # Validation errors: same currency, non-positive result, insufficient funds, non-SYSTEM clearing
    assert (
        await client.post(
            "/api/v1/fx/conversions",
            json={
                "from_account_id": alice_usd,
                "to_account_id": other_usd,
                "source_amount": 10,
                "rate_numerator": 1,
                "rate_denominator": 1,
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 422
    assert (
        await client.post(
            "/api/v1/fx/conversions",
            json={
                "from_account_id": alice_usd,
                "to_account_id": alice_eur,
                "source_amount": 1,
                "rate_numerator": 1,
                "rate_denominator": 100,
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 422
    assert (
        await client.post(
            "/api/v1/fx/conversions",
            json={
                "from_account_id": alice_usd,
                "to_account_id": alice_eur,
                "source_amount": 100,
                "rate_numerator": 92,
                "rate_denominator": 100,
                "source_clearing_account_id": other_usd,
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
    ).status_code == 422

    # Reversing the 4-leg FX entry restores both USD and EUR balances
    rev = await client.post(
        f"/api/v1/journal-entries/{fx['entry_id']}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev.status_code == 201, rev.text
    assert await balance(client, alice_usd) == 10_000
    assert await balance(client, alice_eur) == 0

    tb_after = (await client.get("/api/v1/ledger/trial-balance")).json()
    assert tb_after["balanced"] is True


async def test_idempotency_key_pruning(client: httpx.AsyncClient) -> None:
    treasury = await make_account(client, kind="SYSTEM")
    alice = await make_account(client)
    old_key = "old-key-1"
    fresh_key = "fresh-key-2"
    assert (await transfer(client, treasury, alice, 100, key=old_key)).status_code == 201
    assert (await transfer(client, treasury, alice, 200, key=fresh_key)).status_code == 201

    async with SessionFactory() as session, session.begin():
        await session.execute(
            text(
                "UPDATE idempotency_keys SET created_at = now() - interval '48 hours'"
                " WHERE key = :k"
            ),
            {"k": old_key},
        )

    pruned = await client.post(
        "/api/v1/ledger/maintenance/prune-idempotency-keys",
        params={"older_than_hours": 24},
    )
    assert pruned.status_code == 200
    assert pruned.json()["deleted"] == 1
    assert await balance(client, alice) == 300


async def test_python_sdk_end_to_end_and_ui_route(client: httpx.AsyncClient) -> None:
    transport = httpx.ASGITransport(app=app)
    async with LedgerClient(base_url="http://sdk", transport=transport) as sdk:
        assert await sdk.health() == {"status": "ok"}
        treasury = await sdk.create_account("sdk-treasury", "USD", kind="SYSTEM")
        alice_usd = await sdk.create_account("sdk-alice-usd", "USD")
        alice_eur = await sdk.create_account("sdk-alice-eur", "EUR")

        await sdk.create_transfer(treasury.id, alice_usd.id, 1_000, "USD")
        hold = await sdk.create_hold(alice_usd.id, 200, "USD")
        captured = await sdk.capture_hold(hold.id, treasury.id, amount=150)
        assert captured.status == "CAPTURED"

        fx = await sdk.convert_fx(alice_usd.id, alice_eur.id, 500, 90, 100)
        assert fx.target_amount == 450

        cp = await sdk.create_checkpoint(alice_usd.id)
        assert cp.balance == 350

        acct = await sdk.get_account(alice_usd.id)
        assert acct.available_balance == 350

        tb = await sdk.get_trial_balance()
        assert tb.balanced is True

        events = await sdk.list_events(limit=10)
        assert len(events.items) >= 4

        with pytest.raises(LedgerAPIError) as exc_info:
            await sdk.create_transfer(alice_usd.id, treasury.id, 99_999, "USD")
        assert exc_info.value.status_code == 422
        assert exc_info.value.error == "insufficient_funds"

    ui_r = await client.get("/ui")
    assert ui_r.status_code == 200
    assert "text/html" in ui_r.headers["content-type"]
    assert "Double-Entry Ledger Console" in ui_r.text
    assert "/api/v1/fx/conversions" in ui_r.text
