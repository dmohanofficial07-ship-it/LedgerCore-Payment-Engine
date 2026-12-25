"""Concurrent journal posting harness for a running local API."""

import argparse
import asyncio
import statistics
import time
from uuid import uuid4

import httpx


async def benchmark(
    url: str,
    account_debit: str,
    account_credit: str,
    count: int,
    concurrency: int,
) -> None:
    semaphore = asyncio.Semaphore(concurrency)
    latencies: list[float] = []
    failures = 0

    async def post_one(client: httpx.AsyncClient, index: int) -> None:
        nonlocal failures
        payload = {
            "description": f"benchmark transaction {index}",
            "entries": [
                {
                    "account_code": account_debit,
                    "direction": "DR",
                    "amount_minor": 100,
                    "currency": "USD",
                },
                {
                    "account_code": account_credit,
                    "direction": "CR",
                    "amount_minor": 100,
                    "currency": "USD",
                },
            ],
        }
        async with semaphore:
            started = time.perf_counter()
            try:
                response = await client.post(
                    f"{url.rstrip('/')}/v1/journals",
                    headers={"Idempotency-Key": str(uuid4())},
                    json=payload,
                )
                response.raise_for_status()
                latencies.append((time.perf_counter() - started) * 1000)
            except httpx.HTTPError:
                failures += 1

    started = time.perf_counter()
    async with httpx.AsyncClient(timeout=30) as client:
        await asyncio.gather(*(post_one(client, index) for index in range(count)))
    elapsed = time.perf_counter() - started
    print(f"requests={count} successes={len(latencies)} failures={failures}")
    print(f"elapsed_seconds={elapsed:.2f} throughput_rps={len(latencies) / elapsed:.2f}")
    if latencies:
        print(f"latency_ms_p50={statistics.median(latencies):.2f}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--debit-account", default="cash:clearing:usd")
    parser.add_argument("--credit-account", default="customer:payable:usd")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=25)
    args = parser.parse_args()
    if args.count < 1 or args.concurrency < 1:
        parser.error("--count and --concurrency must be positive")
    asyncio.run(
        benchmark(args.url, args.debit_account, args.credit_account, args.count, args.concurrency)
    )


if __name__ == "__main__":
    main()

