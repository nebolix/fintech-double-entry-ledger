import asyncio
import random
import uuid

import httpx

from src.core.database import SessionFactory
from src.services.ledger_service import ledger_totals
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
