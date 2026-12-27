"""Concurrent throughput benchmark for the Double-Entry Ledger API.

Runs in-process via ASGI by default (using DATABASE_URL), or against a live HTTP
server with ``--url http://localhost:8000``. Always verifies trial balance after run.
"""

import argparse
import asyncio
import random
import time
import uuid

import httpx


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


async def _run(args: argparse.Namespace) -> None:
    if args.url:
        client = httpx.AsyncClient(base_url=args.url, timeout=30.0)
    else:
        from src.main import app

        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://bench")

    async with client:
        treasury_r = await client.post(
            "/api/v1/accounts",
            json={"name": "bench-treasury", "currency": "USD", "kind": "SYSTEM"},
        )
        treasury_r.raise_for_status()
        treasury_id = str(treasury_r.json()["id"])

        account_ids: list[str] = []
        for idx in range(args.accounts):
            r = await client.post(
                "/api/v1/accounts",
                json={"name": f"bench-{idx}", "currency": "USD", "kind": "WALLET"},
            )
            r.raise_for_status()
            acc_id = str(r.json()["id"])
            account_ids.append(acc_id)
            fund_r = await client.post(
                "/api/v1/transfers",
                json={
                    "from_account_id": treasury_id,
                    "to_account_id": acc_id,
                    "amount": 1_000_000,
                    "currency": "USD",
                    "description": "benchmark seed",
                },
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            fund_r.raise_for_status()

        rng = random.Random(42)
        sem = asyncio.Semaphore(args.concurrency)
        latencies_ms: list[float] = []
        succeeded = 0
        rejected = 0

        async def do_transfer() -> None:
            nonlocal succeeded, rejected
            src, dst = rng.sample(account_ids, 2)
            amount = rng.randint(1, 500)
            async with sem:
                start = time.perf_counter()
                resp = await client.post(
                    "/api/v1/transfers",
                    json={
                        "from_account_id": src,
                        "to_account_id": dst,
                        "amount": amount,
                        "currency": "USD",
                    },
                    headers={"Idempotency-Key": str(uuid.uuid4())},
                )
                latencies_ms.append((time.perf_counter() - start) * 1000.0)
            if resp.status_code == 201:
                succeeded += 1
            elif resp.status_code == 422:
                rejected += 1
            else:
                raise RuntimeError(f"unexpected status {resp.status_code}: {resp.text}")

        t0 = time.perf_counter()
        await asyncio.gather(*(do_transfer() for _ in range(args.transfers)))
        elapsed = time.perf_counter() - t0

        tb_r = await client.get("/api/v1/ledger/trial-balance")
        tb_r.raise_for_status()
        tb = tb_r.json()
        assert tb["balanced"] is True, f"trial balance mismatch: {tb}"

    tps = args.transfers / elapsed if elapsed > 0 else 0.0
    print(f"Transfers:   {args.transfers} (ok={succeeded}, rejected={rejected})")
    print(f"Concurrency: {args.concurrency}, Accounts: {args.accounts}")
    print(f"Elapsed:     {elapsed:.3f}s | Throughput: {tps:.1f} TPS")
    print(
        f"Latency ms:  p50={_percentile(latencies_ms, 50):.2f} "
        f"p95={_percentile(latencies_ms, 95):.2f} "
        f"p99={_percentile(latencies_ms, 99):.2f}"
    )
    print(f"Trial balance balanced={tb['balanced']}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark the Double-Entry Ledger API")
    parser.add_argument("--accounts", type=int, default=10)
    parser.add_argument("--transfers", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--url", type=str, default=None)
    args = parser.parse_args()
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
