"""Replay a journal request from a JSON file using a chosen idempotency key."""

import argparse
import asyncio
import json
from pathlib import Path

import httpx


async def replay(url: str, key: str, payload_path: Path) -> None:
    payload = json.loads(payload_path.read_text(encoding="utf-8"))
    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.post(
            f"{url.rstrip('/')}/v1/journals",
            headers={"Idempotency-Key": key},
            json=payload,
        )
    print(f"HTTP {response.status_code}")
    print(json.dumps(response.json(), indent=2))
    response.raise_for_status()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("payload", type=Path, help="JSON file with description and entries")
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--idempotency-key", required=True)
    args = parser.parse_args()
    asyncio.run(replay(args.url, args.idempotency_key, args.payload))


if __name__ == "__main__":
    main()

