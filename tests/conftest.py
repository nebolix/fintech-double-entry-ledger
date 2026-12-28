import os
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text

# Must be set before any `src` import so the app engine points at the test database.
os.environ["DATABASE_URL"] = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://ledger:ledger@localhost:5432/ledger_test"
)

from src.core import ssrf  # noqa: E402
from src.core.database import SessionFactory, engine  # noqa: E402
from src.main import app  # noqa: E402
from src.models.ledger import Base  # noqa: E402


@pytest.fixture(autouse=True)
def _stub_example_com_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve example.com deterministically in tests (avoids local VPN/DNS sinkholes)."""
    original_resolve = ssrf._default_resolve

    async def _resolve(hostname: str, port: int) -> list[str]:
        if hostname == "example.com":
            return ["93.184.216.34"]
        return await original_resolve(hostname, port)

    monkeypatch.setattr(ssrf, "_default_resolve", _resolve)


@pytest_asyncio.fixture(scope="session", autouse=True)
async def _schema() -> AsyncIterator[None]:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


@pytest_asyncio.fixture(autouse=True)
async def _clean() -> AsyncIterator[None]:
    yield
    async with engine.begin() as conn:
        # TRUNCATE bypasses the row-level append-only triggers (test housekeeping only).
        await conn.execute(
            text(
                "TRUNCATE outbox_events, webhook_endpoints, api_keys,"
                " balance_checkpoints, holds, ledger_lines, journal_entries,"
                " idempotency_keys, accounts CASCADE"
            )
        )


@pytest_asyncio.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest.fixture
def session_factory():  # type: ignore[no-untyped-def]
    return SessionFactory


async def make_account(
    client: httpx.AsyncClient, kind: str = "WALLET", currency: str = "USD", name: str = "acc"
) -> str:
    r = await client.post(
        "/api/v1/accounts", json={"name": name, "currency": currency, "kind": kind}
    )
    assert r.status_code == 201, r.text
    return str(r.json()["id"])


async def transfer(
    client: httpx.AsyncClient,
    src: str,
    dst: str,
    amount: int,
    key: str | None = None,
    currency: str = "USD",
) -> httpx.Response:
    return await client.post(
        "/api/v1/transfers",
        json={"from_account_id": src, "to_account_id": dst, "amount": amount, "currency": currency},
        headers={"Idempotency-Key": key or str(uuid.uuid4())},
    )


async def fund(client: httpx.AsyncClient, dst: str, amount: int, currency: str = "USD") -> None:
    treasury = await make_account(client, kind="SYSTEM", currency=currency, name="treasury")
    r = await transfer(client, treasury, dst, amount, currency=currency)
    assert r.status_code == 201, r.text


async def balance(client: httpx.AsyncClient, account_id: str) -> int:
    r = await client.get(f"/api/v1/accounts/{account_id}")
    assert r.status_code == 200
    return int(r.json()["balance"])
