"""Run transfer burst, duplicate retry, and opposing-transfer API benchmarks."""

import argparse
import asyncio
import math
import time
from dataclasses import dataclass, field
from typing import Literal
from uuid import UUID, uuid4

import httpx

Scenario = Literal["transfer-burst", "retry-storm", "opposing", "all"]


@dataclass(slots=True)
class Metrics:
    requests: int = 0
    created_transfers: int = 0
    deduplicated_retries: int = 0
    failures: int = 0
    latencies_ms: list[float] = field(default_factory=list)

    def record(
        self,
        *,
        latency_ms: float,
        status_code: int | None,
        replayed: bool,
    ) -> None:
        self.requests += 1
        self.latencies_ms.append(latency_ms)
        if status_code != 201:
            self.failures += 1
        elif replayed:
            self.deduplicated_retries += 1
        else:
            self.created_transfers += 1

    def merge(self, other: "Metrics") -> None:
        self.requests += other.requests
        self.created_transfers += other.created_transfers
        self.deduplicated_retries += other.deduplicated_retries
        self.failures += other.failures
        self.latencies_ms.extend(other.latencies_ms)


def nearest_rank_percentile(samples: list[float], percentile: float) -> float:
    """Return a nearest-rank percentile in milliseconds."""
    if not samples:
        return 0.0
    if not 0 < percentile <= 100:
        raise ValueError("percentile must be greater than zero and at most 100")
    ordered = sorted(samples)
    rank = math.ceil(percentile / 100 * len(ordered))
    return ordered[rank - 1]


async def read_balance(
    client: httpx.AsyncClient,
    url: str,
    account_id: UUID,
    expected_code: str,
) -> int:
    response = await client.get(f"{url.rstrip('/')}/v1/accounts/{account_id}/balance")
    response.raise_for_status()
    body = response.json()
    if body.get("account_code") != expected_code:
        raise ValueError(
            f"Account ID {account_id} resolved to {body.get('account_code')!r}, "
            f"expected {expected_code!r}."
        )
    return int(body["balance_minor"])


async def post_transfer(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    metrics: Metrics,
    *,
    url: str,
    key: str,
    source: str,
    destination: str,
    amount_minor: int,
    currency: str,
) -> None:
    payload = {
        "source_account_code": source,
        "destination_account_code": destination,
        "amount_minor": amount_minor,
        "currency": currency,
        "description": "LedgerCore benchmark transfer",
    }
    async with semaphore:
        started = time.perf_counter()
        status_code: int | None = None
        replayed = False
        try:
            response = await client.post(
                f"{url.rstrip('/')}/v1/transfers",
                headers={"Idempotency-Key": key},
                json=payload,
            )
            status_code = response.status_code
            replayed = response.headers.get("Idempotency-Replayed", "false").lower() == "true"
        except httpx.HTTPError:
            pass
        metrics.record(
            latency_ms=(time.perf_counter() - started) * 1000,
            status_code=status_code,
            replayed=replayed,
        )


def print_metrics(name: str, metrics: Metrics, elapsed: float) -> None:
    print(
        f"scenario={name} requests={metrics.requests} "
        f"created_transfers={metrics.created_transfers} failures={metrics.failures} "
        f"deduplicated_retry_count={metrics.deduplicated_retries}"
    )
    print(
        f"scenario={name} elapsed_seconds={elapsed:.3f} "
        f"tps={metrics.created_transfers / elapsed if elapsed else 0:.2f} "
        f"request_rps={metrics.requests / elapsed if elapsed else 0:.2f} "
        f"p50_ms={nearest_rank_percentile(metrics.latencies_ms, 50):.2f} "
        f"p95_ms={nearest_rank_percentile(metrics.latencies_ms, 95):.2f} "
        f"p99_ms={nearest_rank_percentile(metrics.latencies_ms, 99):.2f}"
    )


async def benchmark(
    *,
    url: str,
    account_a_code: str,
    account_b_code: str,
    account_a_id: UUID,
    account_b_id: UUID,
    count: int,
    concurrency: int,
    amount_minor: int,
    currency: str,
    retry_count: int,
    scenario: Scenario,
) -> None:
    if account_a_id == account_b_id:
        raise ValueError("Account A and account B IDs must be different.")
    limits = httpx.Limits(
        max_connections=concurrency,
        max_keepalive_connections=concurrency,
    )
    semaphore = asyncio.Semaphore(concurrency)
    total = Metrics()
    scenario_names = (
        ["transfer-burst", "retry-storm", "opposing"] if scenario == "all" else [scenario]
    )

    async with httpx.AsyncClient(timeout=30, limits=limits) as client:
        balance_a_before = await read_balance(client, url, account_a_id, account_a_code)
        balance_b_before = await read_balance(client, url, account_b_id, account_b_code)
        total_started = time.perf_counter()

        for name in scenario_names:
            metrics = Metrics()
            started = time.perf_counter()
            if name == "transfer-burst":
                await asyncio.gather(
                    *(
                        post_transfer(
                            client,
                            semaphore,
                            metrics,
                            url=url,
                            key=f"bench-burst:{uuid4()}",
                            source=account_a_code,
                            destination=account_b_code,
                            amount_minor=amount_minor,
                            currency=currency,
                        )
                        for _ in range(count)
                    )
                )
            elif name == "retry-storm":
                keys = [f"bench-retry:{uuid4()}" for _ in range(count)]
                await asyncio.gather(
                    *(
                        post_transfer(
                            client,
                            semaphore,
                            metrics,
                            url=url,
                            key=key,
                            source=account_a_code,
                            destination=account_b_code,
                            amount_minor=amount_minor,
                            currency=currency,
                        )
                        for key in keys
                    )
                )
                await asyncio.gather(
                    *(
                        post_transfer(
                            client,
                            semaphore,
                            metrics,
                            url=url,
                            key=key,
                            source=account_a_code,
                            destination=account_b_code,
                            amount_minor=amount_minor,
                            currency=currency,
                        )
                        for key in keys
                        for _ in range(retry_count)
                    )
                )
            else:
                await asyncio.gather(
                    *(
                        post_transfer(
                            client,
                            semaphore,
                            metrics,
                            url=url,
                            key=f"bench-opposing:{uuid4()}",
                            source=account_a_code if index % 2 == 0 else account_b_code,
                            destination=account_b_code if index % 2 == 0 else account_a_code,
                            amount_minor=amount_minor,
                            currency=currency,
                        )
                        for index in range(count)
                    )
                )
            elapsed = time.perf_counter() - started
            print_metrics(name, metrics, elapsed)
            total.merge(metrics)

        total_elapsed = time.perf_counter() - total_started
        balance_a_after = await read_balance(client, url, account_a_id, account_a_code)
        balance_b_after = await read_balance(client, url, account_b_id, account_b_code)

    before_total = balance_a_before + balance_b_before
    after_total = balance_a_after + balance_b_after
    drift = after_total - before_total
    print_metrics("all" if len(scenario_names) > 1 else scenario_names[0], total, total_elapsed)
    print(
        f"balance_a_before={balance_a_before} balance_b_before={balance_b_before} "
        f"balance_a_after={balance_a_after} balance_b_after={balance_b_after} "
        f"balance_drift_minor={drift}"
    )
    if drift != 0:
        raise RuntimeError(f"Transfer benchmark detected {drift} minor units of balance drift.")
    if total.failures:
        raise RuntimeError(f"Transfer benchmark observed {total.failures} failed HTTP requests.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--account-a-code", default="cash:clearing:usd")
    parser.add_argument("--account-b-code", default="cash:reserve:usd")
    parser.add_argument("--account-a-id", required=True, type=UUID)
    parser.add_argument("--account-b-id", required=True, type=UUID)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=25)
    parser.add_argument("--amount-minor", type=int, default=100)
    parser.add_argument("--currency", default="USD")
    parser.add_argument("--retry-count", type=int, default=5)
    parser.add_argument(
        "--scenario",
        choices=("transfer-burst", "retry-storm", "opposing", "all"),
        default="all",
    )
    args = parser.parse_args()
    if args.count < 1 or args.concurrency < 1 or args.amount_minor < 1:
        parser.error("--count, --concurrency, and --amount-minor must be positive")
    if args.retry_count < 1:
        parser.error("--retry-count must be positive")
    if len(args.currency) != 3 or not args.currency.isalpha() or not args.currency.isupper():
        parser.error("--currency must be a three-letter uppercase code")
    asyncio.run(
        benchmark(
            url=args.url,
            account_a_code=args.account_a_code,
            account_b_code=args.account_b_code,
            account_a_id=args.account_a_id,
            account_b_id=args.account_b_id,
            count=args.count,
            concurrency=args.concurrency,
            amount_minor=args.amount_minor,
            currency=args.currency,
            retry_count=args.retry_count,
            scenario=args.scenario,
        )
    )


if __name__ == "__main__":
    main()
