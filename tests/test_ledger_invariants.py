import uuid

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.core.database import SessionFactory
from src.services.ledger_service import ledger_totals
from tests.conftest import balance, fund, make_account, transfer


async def test_health_endpoint(client: httpx.AsyncClient) -> None:
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


async def test_transfer_moves_money_and_balances_are_derived(client: httpx.AsyncClient) -> None:
    alice = await make_account(client)
    bob = await make_account(client)
    await fund(client, alice, 10_000)

    r = await transfer(client, alice, bob, 2_500)
    assert r.status_code == 201
    assert r.json()["amount"] == 2_500

    assert await balance(client, alice) == 7_500
    assert await balance(client, bob) == 2_500


async def test_global_debits_equal_credits(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    await fund(client, a, 1_000)
    await transfer(client, a, b, 300)
    await transfer(client, b, a, 100)
    async with SessionFactory() as session:
        debits, credits = await ledger_totals(session)
    assert debits == credits > 0


async def test_insufficient_funds_rejected_and_nothing_written(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    await fund(client, a, 100)
    r = await transfer(client, a, b, 101)
    assert r.status_code == 422
    assert r.json()["error"] == "insufficient_funds"
    assert await balance(client, a) == 100
    assert await balance(client, b) == 0


async def test_idempotent_replay_returns_cached_response(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    await fund(client, a, 1_000)
    key = str(uuid.uuid4())
    first = await transfer(client, a, b, 400, key=key)
    second = await transfer(client, a, b, 400, key=key)
    assert first.status_code == 201
    assert second.status_code == 200
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.json() == first.json()
    assert await balance(client, a) == 600  # executed exactly once
    assert await balance(client, b) == 400


async def test_same_key_different_payload_is_rejected(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    await fund(client, a, 1_000)
    key = str(uuid.uuid4())
    assert (await transfer(client, a, b, 100, key=key)).status_code == 201
    r = await transfer(client, a, b, 200, key=key)
    assert r.status_code == 422
    assert r.json()["error"] == "idempotency_key_reuse"
    assert await balance(client, b) == 100


async def test_idempotency_key_header_is_required(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    r = await client.post(
        "/api/v1/transfers",
        json={"from_account_id": a, "to_account_id": b, "amount": 1, "currency": "USD"},
    )
    assert r.status_code == 422


@pytest.mark.parametrize("amount", [0, -5])
async def test_non_positive_amounts_rejected(client: httpx.AsyncClient, amount: int) -> None:
    a, b = await make_account(client), await make_account(client)
    assert (await transfer(client, a, b, amount)).status_code == 422


async def test_float_amounts_rejected(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    r = await client.post(
        "/api/v1/transfers",
        json={"from_account_id": a, "to_account_id": b, "amount": 10.5, "currency": "USD"},
        headers={"Idempotency-Key": "k-float"},
    )
    assert r.status_code == 422


async def test_currency_mismatch_and_self_transfer_rejected(client: httpx.AsyncClient) -> None:
    usd = await make_account(client, currency="USD")
    eur = await make_account(client, currency="EUR")
    await fund(client, usd, 100)
    assert (await transfer(client, usd, eur, 10)).status_code == 422
    assert (await transfer(client, usd, usd, 10)).status_code == 422


async def test_unknown_account_returns_404(client: httpx.AsyncClient) -> None:
    a = await make_account(client)
    assert (await transfer(client, a, str(uuid.uuid4()), 10)).status_code == 404


async def test_ledger_lines_are_immutable() -> None:
    async with SessionFactory() as session:
        # Build one valid entry via raw SQL so we can try to mutate it.
        acc1, acc2, entry = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        async with session.begin():
            for acc in (acc1, acc2):
                await session.execute(
                    text(
                        "INSERT INTO accounts (id, name, currency, kind)"
                        " VALUES (:i, 'x', 'USD', 'SYSTEM')"
                    ),
                    {"i": acc},
                )
            await session.execute(
                text("INSERT INTO journal_entries (id, description) VALUES (:e, '')"), {"e": entry}
            )
            for acc, direction in ((acc1, "DEBIT"), (acc2, "CREDIT")):
                await session.execute(
                    text(
                        "INSERT INTO ledger_lines"
                        " (entry_id, account_id, direction, amount, currency)"
                        " VALUES (:e, :a, :d, 50, 'USD')"
                    ),
                    {"e": entry, "a": acc, "d": direction},
                )
    for stmt in (
        "UPDATE ledger_lines SET amount = 1",
        "DELETE FROM ledger_lines",
        "UPDATE journal_entries SET description = 'tampered'",
        "DELETE FROM journal_entries",
    ):
        async with SessionFactory() as session:
            with pytest.raises(DBAPIError, match="append-only"):
                await session.execute(text(stmt))
                await session.commit()


async def test_database_rejects_unbalanced_entry() -> None:
    async with SessionFactory() as session:
        acc, entry = uuid.uuid4(), uuid.uuid4()
        with pytest.raises(DBAPIError, match="unbalanced"):
            async with session.begin():
                await session.execute(
                    text(
                        "INSERT INTO accounts (id, name, currency, kind)"
                        " VALUES (:i, 'x', 'USD', 'WALLET')"
                    ),
                    {"i": acc},
                )
                await session.execute(
                    text("INSERT INTO journal_entries (id, description) VALUES (:e, '')"),
                    {"e": entry},
                )
                await session.execute(
                    text(
                        "INSERT INTO ledger_lines"
                        " (entry_id, account_id, direction, amount, currency)"
                        " VALUES (:e, :a, 'CREDIT', 100, 'USD')"
                    ),
                    {"e": entry, "a": acc},
                )


async def test_accounts_table_has_no_balance_column() -> None:
    async with SessionFactory() as session:
        cols = (
            (
                await session.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns"
                        " WHERE table_name='accounts'"
                    )
                )
            )
            .scalars()
            .all()
        )
    assert "balance" not in cols
