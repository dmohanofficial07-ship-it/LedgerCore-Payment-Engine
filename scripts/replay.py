"""Replay journal requests or deterministically rebuild daily settlement batches."""

import argparse
import asyncio
import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

from redis.asyncio import Redis
from sqlalchemy import select

from ledgercore.config import Settings
from ledgercore.db.models import OutboxEvent
from ledgercore.db.session import create_database
from ledgercore.messaging.cache import settlement_velocity_key
from ledgercore.messaging.reconciliation import (
    TRANSFER_EVENT_TYPE,
    rebuild_settlement_batch,
    reconcile_transfer_event,
)


async def replay_journal(url: str, key: str, payload_path: Path) -> None:
    import httpx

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


async def replay_reconciliation(
    settings: Settings,
    *,
    batch_date: date,
    currency: str | None,
) -> list[dict[str, object]]:
    """Replay transfer outbox events in stable order, then rebuild selected batches."""
    engine, session_factory = create_database(settings)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    start = datetime.combine(batch_date, time.min, tzinfo=UTC)
    end = start + timedelta(days=1)
    try:
        async with session_factory() as session:
            events = (
                await session.scalars(
                    select(OutboxEvent)
                    .where(
                        OutboxEvent.event_type == TRANSFER_EVENT_TYPE,
                        OutboxEvent.created_at >= start,
                        OutboxEvent.created_at < end,
                    )
                    .order_by(OutboxEvent.created_at, OutboxEvent.id)
                )
            ).all()

        selected = [
            event
            for event in events
            if currency is None or event.payload.get("currency") == currency
        ]
        currencies = sorted({str(event.payload["currency"]) for event in selected})
        for event in selected:
            await reconcile_transfer_event(
                session_factory,
                {
                    "event_id": str(event.id),
                    "event_type": event.event_type,
                    "created_at": event.created_at.isoformat(),
                    "payload": event.payload,
                },
                redis=redis,
                settings=settings,
            )

        results: list[dict[str, object]] = []
        for event_currency in currencies:
            batch = await rebuild_settlement_batch(
                session_factory,
                batch_date=batch_date,
                currency=event_currency,
            )
            try:
                await redis.set(
                    settlement_velocity_key(batch_date, event_currency),
                    json.dumps(
                        {
                            "transfer_count": batch.transfer_count,
                            "gross_minor": batch.gross_minor,
                        }
                    ),
                    ex=settings.settlement_cache_ttl_seconds,
                )
            except Exception:
                # Cache failures never change the durable reconciliation result.
                pass
            results.append(
                {
                    "date": batch.batch_date.isoformat(),
                    "currency": batch.currency,
                    "transfer_count": batch.transfer_count,
                    "gross_minor": batch.gross_minor,
                    "status": batch.status,
                    "reconciled_at": (
                        batch.reconciled_at.isoformat() if batch.reconciled_at else None
                    ),
                }
            )
        return results
    finally:
        await redis.aclose()
        await engine.dispose()


def _parse_batch(value: str) -> tuple[date, str]:
    try:
        date_text, currency = value.split(":", maxsplit=1)
        batch_date = date.fromisoformat(date_text)
    except (ValueError, TypeError) as exc:
        raise argparse.ArgumentTypeError("batch must be YYYY-MM-DD:CCC") from exc
    if len(currency) != 3 or not currency.isupper() or not currency.isalpha():
        raise argparse.ArgumentTypeError("batch currency must be a three-letter uppercase code")
    return batch_date, currency


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("payload", nargs="?", type=Path, help="journal JSON file to replay")
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--idempotency-key", help="stable key for journal replay")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--date", type=date.fromisoformat, help="replay and rebuild a UTC day")
    mode.add_argument("--batch", type=_parse_batch, help="replay and rebuild YYYY-MM-DD:CCC")
    args = parser.parse_args()

    if args.payload is not None:
        if args.idempotency_key is None or args.date is not None or args.batch is not None:
            parser.error("journal replay requires --idempotency-key and cannot use --date/--batch")
        asyncio.run(replay_journal(args.url, args.idempotency_key, args.payload))
        return
    if args.idempotency_key is not None:
        parser.error("--idempotency-key is only valid with a journal payload")
    if args.batch is not None:
        batch_date, currency = args.batch
    elif args.date is not None:
        batch_date, currency = args.date, None
    else:
        parser.error("provide a journal payload, --date, or --batch")
    results = asyncio.run(
        replay_reconciliation(Settings(), batch_date=batch_date, currency=currency)
    )
    print(json.dumps({"batches": results}, indent=2))


if __name__ == "__main__":
    main()
