import asyncio
import random
import uuid

import httpx

from src.core.database import SessionFactory
from src.services.ledger_service import ledger_totals
from src.services.outbox_service import dispatch_pending_events
from tests.conftest import balance, fund, make_account, transfer


async def test_concurrent_overdraft_attempts_never_go_negative(client: httpx.AsyncClient) -> None:
    """30 concurrent debits of 100 against a balance of 1000: exactly 10 may succeed."""
    source = await make_account(client)
    sink = await make_account(client)
    await fund(client, source, 1_000)

    responses = await asyncio.gather(*(transfer(client, source, sink, 100) for _ in range(30)))

    ok = [r for r in responses if r.status_code == 201]
    rejected = [r for r in responses if r.status_code == 422]
    assert len(ok) == 10
    assert len(rejected) == 20
    assert await balance(client, source) == 0
    assert await balance(client, sink) == 1_000


async def test_concurrent_same_idempotency_key_executes_once(client: httpx.AsyncClient) -> None:
    a, b = await make_account(client), await make_account(client)
    await fund(client, a, 1_000)
    key = str(uuid.uuid4())

    responses = await asyncio.gather(*(transfer(client, a, b, 100, key=key) for _ in range(20)))

    assert {r.status_code for r in responses} <= {200, 201}
    assert sum(r.status_code == 201 for r in responses) == 1
    assert len({r.json()["entry_id"] for r in responses}) == 1
    assert await balance(client, a) == 900
    assert await balance(client, b) == 100


async def test_opposing_transfers_do_not_deadlock_and_conserve_money(
    client: httpx.AsyncClient,
) -> None:
    a, b = await make_account(client), await make_account(client)
    await fund(client, a, 5_000)
    await fund(client, b, 5_000)
    rng = random.Random(42)

    jobs = [
        transfer(client, *((a, b) if rng.random() < 0.5 else (b, a)), rng.randint(1, 400))
        for _ in range(60)
    ]
    responses = await asyncio.gather(*jobs)

    assert all(r.status_code in (201, 422) for r in responses), [r.text for r in responses]
    final_a, final_b = await balance(client, a), await balance(client, b)
    assert final_a >= 0 and final_b >= 0
    assert final_a + final_b == 10_000
    async with SessionFactory() as session:
        debits, credits = await ledger_totals(session)
    assert debits == credits


async def test_concurrent_reversals_succeed_only_once(client: httpx.AsyncClient) -> None:
    """20 concurrent reversals with distinct keys: exactly 1 succeeds, 19 return 409."""
    alice = await make_account(client)
    bob = await make_account(client)
    await fund(client, alice, 1_000)
    tx = await transfer(client, alice, bob, 400)
    assert tx.status_code == 201
    entry_id = tx.json()["entry_id"]

    responses = await asyncio.gather(
        *(
            client.post(
                f"/api/v1/journal-entries/{entry_id}/reverse",
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            for _ in range(20)
        )
    )

    ok = [r for r in responses if r.status_code == 201]
    conflicts = [r for r in responses if r.status_code == 409]
    assert len(ok) == 1, [r.status_code for r in responses]
    assert len(conflicts) == 19
    assert await balance(client, alice) == 1_000
    assert await balance(client, bob) == 0
    async with SessionFactory() as session:
        debits, credits = await ledger_totals(session)
    assert debits == credits


async def test_concurrent_reversal_and_spend_never_overdrafts(client: httpx.AsyncClient) -> None:
    """10 reversals racing 10 full-balance spends: exactly 1 succeeds, Bob never goes negative."""
    alice = await make_account(client)
    bob = await make_account(client)
    charlie = await make_account(client)
    await fund(client, alice, 1_000)
    tx = await transfer(client, alice, bob, 1_000)
    assert tx.status_code == 201
    entry_id = tx.json()["entry_id"]

    reversals = [
        client.post(
            f"/api/v1/journal-entries/{entry_id}/reverse",
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        for _ in range(10)
    ]
    spends = [transfer(client, bob, charlie, 1_000) for _ in range(10)]
    responses = await asyncio.gather(*reversals, *spends)

    statuses = [r.status_code for r in responses]
    assert statuses.count(201) == 1, statuses
    assert all(code in (201, 409, 422) for code in statuses), statuses

    bal_a = await balance(client, alice)
    bal_b = await balance(client, bob)
    bal_c = await balance(client, charlie)
    assert bal_a >= 0 and bal_b >= 0 and bal_c >= 0
    assert bal_a + bal_b + bal_c == 1_000
    async with SessionFactory() as session:
        debits, credits = await ledger_totals(session)
    assert debits == credits


async def test_concurrent_holds_never_exceed_available_balance(client: httpx.AsyncClient) -> None:
    """25 concurrent holds of 100 against a 1000 wallet: exactly 10 succeed, 15 fail."""
    alice = await make_account(client)
    await fund(client, alice, 1_000)

    responses = await asyncio.gather(
        *(
            client.post(
                "/api/v1/holds",
                json={"account_id": alice, "amount": 100, "currency": "USD"},
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            for _ in range(25)
        )
    )

    ok = [r for r in responses if r.status_code == 201]
    rejected = [r for r in responses if r.status_code == 422]
    assert len(ok) == 10, [r.status_code for r in responses]
    assert len(rejected) == 15
    acct = (await client.get(f"/api/v1/accounts/{alice}")).json()
    assert acct["balance"] == 1_000
    assert acct["held_amount"] == 1_000
    assert acct["available_balance"] == 0


async def test_concurrent_capture_and_void_settle_hold_only_once(
    client: httpx.AsyncClient,
) -> None:
    """10 captures racing 10 voids on one hold: exactly 1 settles, 19 return 409."""
    alice = await make_account(client)
    bob = await make_account(client)
    await fund(client, alice, 1_000)

    hold_r = await client.post(
        "/api/v1/holds",
        json={"account_id": alice, "amount": 600, "currency": "USD"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert hold_r.status_code == 201
    hold_id = hold_r.json()["id"]

    captures = [
        client.post(
            f"/api/v1/holds/{hold_id}/capture",
            json={"to_account_id": bob},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        for _ in range(10)
    ]
    voids = [
        client.post(
            f"/api/v1/holds/{hold_id}/void",
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        for _ in range(10)
    ]
    responses = await asyncio.gather(*captures, *voids)

    statuses = [r.status_code for r in responses]
    settled = [s for s in statuses if s in (200, 201)]
    assert len(settled) == 1, statuses
    assert statuses.count(409) == 19, statuses

    acct_a = (await client.get(f"/api/v1/accounts/{alice}")).json()
    bal_b = await balance(client, bob)
    assert acct_a["held_amount"] == 0
    assert acct_a["balance"] + bal_b == 1_000
    async with SessionFactory() as session:
        debits, credits = await ledger_totals(session)
    assert debits == credits


async def test_concurrent_outbox_dispatch_never_double_delivers(
    client: httpx.AsyncClient,
) -> None:
    """5 concurrent dispatch workers over 10 pending events: each event delivered exactly once."""
    treasury = await make_account(client, kind="SYSTEM")
    alice = await make_account(client)
    for _ in range(10):
        assert (await transfer(client, treasury, alice, 50)).status_code == 201

    wh = await client.post(
        "/api/v1/webhooks",
        json={"url": "https://example.com/events", "event_types": ["transfer.posted"]},
    )
    assert wh.status_code == 201

    delivered_ids: list[str] = []
    lock = asyncio.Lock()

    async def record_sender(url: str, headers: dict[str, str], body: bytes) -> int:
        async with lock:
            delivered_ids.append(headers["X-Ledger-Event-Id"])
        await asyncio.sleep(0.01)
        return 200

    async def run_worker() -> int:
        async with SessionFactory() as session:
            summary = await dispatch_pending_events(session, batch_size=5, sender=record_sender)
            return summary.delivered

    counts = await asyncio.gather(*(run_worker() for _ in range(5)))
    assert sum(counts) == 10
    assert len(delivered_ids) == 10
    assert len(set(delivered_ids)) == 10

    pending = await client.get("/api/v1/events", params={"status": "PENDING"})
    assert pending.status_code == 200
    assert pending.json()["items"] == []
