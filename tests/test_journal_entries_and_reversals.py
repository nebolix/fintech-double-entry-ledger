import uuid

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.core.database import SessionFactory
from src.services.ledger_service import ledger_totals
from tests.conftest import balance, fund, make_account, transfer


async def _post_entry(
    client: httpx.AsyncClient,
    lines: list[dict[str, object]],
    *,
    currency: str = "USD",
    description: str = "multi-leg",
    key: str | None = None,
) -> httpx.Response:
    return await client.post(
        "/api/v1/journal-entries",
        json={"currency": currency, "description": description, "lines": lines},
        headers={"Idempotency-Key": key or str(uuid.uuid4())},
    )


async def test_multi_leg_entry_with_fee_split(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    fees = await make_account(client, kind="SYSTEM", name="fees")
    await fund(client, alice, 1_000)

    r = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 1_000},
            {"account_id": bob, "direction": "CREDIT", "amount": 970},
            {"account_id": fees, "direction": "CREDIT", "amount": 30},
        ],
        description="payment with 3% fee",
    )
    assert r.status_code == 201, r.text
    body = r.json()
    assert len(body["lines"]) == 3
    assert body["reverses_entry_id"] is None
    assert body["reversed_by_entry_id"] is None

    assert await balance(client, alice) == 0
    assert await balance(client, bob) == 970
    assert await balance(client, fees) == 30

    fetched = await client.get(f"/api/v1/journal-entries/{body['id']}")
    assert fetched.status_code == 200
    assert fetched.json() == body

    async with SessionFactory() as session:
        debits, credits = await ledger_totals(session)
    assert debits == credits


async def test_multi_debit_same_wallet_checks_aggregate_balance(
    client: httpx.AsyncClient,
) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    await fund(client, alice, 1_000)

    r = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 600},
            {"account_id": alice, "direction": "DEBIT", "amount": 500},
            {"account_id": bob, "direction": "CREDIT", "amount": 1_100},
        ],
    )
    assert r.status_code == 422
    assert r.json()["error"] == "insufficient_funds"
    assert await balance(client, alice) == 1_000
    assert await balance(client, bob) == 0


async def test_multi_leg_validation_errors(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, currency="USD")
    bob = await make_account(client, currency="USD")
    eur = await make_account(client, currency="EUR")
    await fund(client, alice, 1_000)

    # Unbalanced
    r = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 100},
            {"account_id": bob, "direction": "CREDIT", "amount": 90},
        ],
    )
    assert r.status_code == 422
    assert r.json()["error"] == "invalid_transfer"

    # Single line
    r = await _post_entry(
        client,
        [{"account_id": alice, "direction": "DEBIT", "amount": 100}],
    )
    assert r.status_code == 422

    # Currency mismatch
    r = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 100},
            {"account_id": eur, "direction": "CREDIT", "amount": 100},
        ],
    )
    assert r.status_code == 422
    assert r.json()["error"] == "invalid_transfer"

    # Unknown account
    r = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 100},
            {"account_id": str(uuid.uuid4()), "direction": "CREDIT", "amount": 100},
        ],
    )
    assert r.status_code == 404
    assert r.json()["error"] == "account_not_found"


async def test_database_rejects_cross_currency_unbalanced_entry() -> None:
    async with SessionFactory() as session:
        usd_acc, eur_acc, entry = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        with pytest.raises(DBAPIError, match="unbalanced"):
            async with session.begin():
                await session.execute(
                    text(
                        "INSERT INTO accounts (id, name, currency, kind)"
                        " VALUES (:i, 'u', 'USD', 'SYSTEM')"
                    ),
                    {"i": usd_acc},
                )
                await session.execute(
                    text(
                        "INSERT INTO accounts (id, name, currency, kind)"
                        " VALUES (:i, 'e', 'EUR', 'SYSTEM')"
                    ),
                    {"i": eur_acc},
                )
                await session.execute(
                    text("INSERT INTO journal_entries (id, description) VALUES (:e, '')"),
                    {"e": entry},
                )
                await session.execute(
                    text(
                        "INSERT INTO ledger_lines"
                        " (entry_id, account_id, direction, amount, currency)"
                        " VALUES (:e, :a, 'DEBIT', 100, 'USD')"
                    ),
                    {"e": entry, "a": usd_acc},
                )
                await session.execute(
                    text(
                        "INSERT INTO ledger_lines"
                        " (entry_id, account_id, direction, amount, currency)"
                        " VALUES (:e, :a, 'CREDIT', 100, 'EUR')"
                    ),
                    {"e": entry, "a": eur_acc},
                )


async def test_journal_entry_idempotency_and_cross_endpoint_isolation(
    client: httpx.AsyncClient,
) -> None:
    alice = await make_account(client)
    bob = await make_account(client)
    await fund(client, alice, 1_000)

    lines = [
        {"account_id": alice, "direction": "DEBIT", "amount": 200},
        {"account_id": bob, "direction": "CREDIT", "amount": 200},
    ]
    key = str(uuid.uuid4())
    first = await _post_entry(client, lines, key=key)
    replay = await _post_entry(client, lines, key=key)
    assert first.status_code == 201
    assert replay.status_code == 200
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == first.json()
    assert await balance(client, alice) == 800

    # Same key, different payload
    diff = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 300},
            {"account_id": bob, "direction": "CREDIT", "amount": 300},
        ],
        key=key,
    )
    assert diff.status_code == 422
    assert diff.json()["error"] == "idempotency_key_reuse"

    # Cross-endpoint key reuse: /transfers key reused on /journal-entries
    tx_key = str(uuid.uuid4())
    tx = await transfer(client, alice, bob, 100, key=tx_key)
    assert tx.status_code == 201
    cross = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 100},
            {"account_id": bob, "direction": "CREDIT", "amount": 100},
        ],
        key=tx_key,
    )
    assert cross.status_code == 422
    assert cross.json()["error"] == "idempotency_key_reuse"


async def test_reverse_transfer_and_multi_leg_entry(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    fees = await make_account(client, kind="SYSTEM", name="fees")
    await fund(client, alice, 1_000)

    # Multi-leg payment with fee
    orig_resp = await _post_entry(
        client,
        [
            {"account_id": alice, "direction": "DEBIT", "amount": 500},
            {"account_id": bob, "direction": "CREDIT", "amount": 480},
            {"account_id": fees, "direction": "CREDIT", "amount": 20},
        ],
        description="order #1",
    )
    assert orig_resp.status_code == 201
    orig_id = orig_resp.json()["id"]

    # Reverse it
    rev_key = str(uuid.uuid4())
    rev_resp = await client.post(
        f"/api/v1/journal-entries/{orig_id}/reverse",
        json={"description": "refund order #1"},
        headers={"Idempotency-Key": rev_key},
    )
    assert rev_resp.status_code == 201, rev_resp.text
    rev_body = rev_resp.json()
    assert rev_body["reverses_entry_id"] == orig_id
    assert rev_body["description"] == "refund order #1"

    assert await balance(client, alice) == 1_000
    assert await balance(client, bob) == 0
    assert await balance(client, fees) == 0

    # Original entry links to reversal and preserves its immutable lines
    orig_after = (await client.get(f"/api/v1/journal-entries/{orig_id}")).json()
    assert orig_after["reversed_by_entry_id"] == rev_body["id"]
    assert orig_after["lines"] == orig_resp.json()["lines"]

    # Replay with same key returns 200 + header
    replay = await client.post(
        f"/api/v1/journal-entries/{orig_id}/reverse",
        json={"description": "refund order #1"},
        headers={"Idempotency-Key": rev_key},
    )
    assert replay.status_code == 200
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == rev_body

    # Same key with different body returns 422
    reuse = await client.post(
        f"/api/v1/journal-entries/{orig_id}/reverse",
        json={"description": "other reason"},
        headers={"Idempotency-Key": rev_key},
    )
    assert reuse.status_code == 422
    assert reuse.json()["error"] == "idempotency_key_reuse"

    # Double reversal with new key returns 409
    dup = await client.post(
        f"/api/v1/journal-entries/{orig_id}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert dup.status_code == 409
    assert dup.json()["error"] == "entry_already_reversed"

    # Reversing a reversal returns 422
    rev_of_rev = await client.post(
        f"/api/v1/journal-entries/{rev_body['id']}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev_of_rev.status_code == 422
    assert rev_of_rev.json()["error"] == "invalid_transfer"


async def test_reversal_errors_insufficient_funds_and_not_found(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    charlie = await make_account(client, name="charlie")
    await fund(client, alice, 500)

    tx = await transfer(client, alice, bob, 500)
    assert tx.status_code == 201
    entry_id = tx.json()["entry_id"]

    # Bob spends the funds
    assert (await transfer(client, bob, charlie, 200)).status_code == 201

    # Reversing the transfer would push Bob negative -> 422
    rev = await client.post(
        f"/api/v1/journal-entries/{entry_id}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev.status_code == 422
    assert rev.json()["error"] == "insufficient_funds"
    assert await balance(client, bob) == 300

    # Unknown entry -> 404
    missing = await client.post(
        f"/api/v1/journal-entries/{uuid.uuid4()}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert missing.status_code == 404
    assert missing.json()["error"] == "entry_not_found"
    assert (await client.get(f"/api/v1/journal-entries/{uuid.uuid4()}")).status_code == 404


async def test_account_entries_cursor_pagination(client: httpx.AsyncClient) -> None:
    alice = await make_account(client, name="alice")
    bob = await make_account(client, name="bob")
    await fund(client, alice, 1_000)

    t1 = await transfer(client, alice, bob, 100)
    t2 = await transfer(client, alice, bob, 200)
    t3 = await transfer(client, bob, alice, 50)
    assert all(r.status_code == 201 for r in (t1, t2, t3))

    rev = await client.post(
        f"/api/v1/journal-entries/{t2.json()['entry_id']}/reverse",
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert rev.status_code == 201

    # Alice has 5 lines total: fund(+1000), t1(-100), t2(-200), t3(+50), rev(+200)
    collected: list[dict[str, object]] = []
    cursor: int | None = None
    pages = 0
    while True:
        params: dict[str, int] = {"limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        r = await client.get(f"/api/v1/accounts/{alice}/entries", params=params)
        assert r.status_code == 200, r.text
        page = r.json()
        assert page["account_id"] == alice
        assert page["currency"] == "USD"
        collected.extend(page["items"])
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert pages == 3
    assert len(collected) == 5
    line_ids = [item["line_id"] for item in collected]
    assert line_ids == sorted(line_ids, reverse=True)
    assert len(set(line_ids)) == 5

    signed_amounts = [item["signed_amount"] for item in collected]
    assert signed_amounts == [200, 50, -200, -100, 1_000]
    assert collected[0]["reverses_entry_id"] == t2.json()["entry_id"]
    assert collected[1]["reverses_entry_id"] is None

    # Unknown account -> 404
    missing = await client.get(f"/api/v1/accounts/{uuid.uuid4()}/entries")
    assert missing.status_code == 404
    assert missing.json()["error"] == "account_not_found"
