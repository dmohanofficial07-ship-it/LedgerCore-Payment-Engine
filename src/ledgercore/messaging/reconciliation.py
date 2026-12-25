"""Idempotent settlement reconciliation against immutable journal entries."""

import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ledgercore.config import Settings
from ledgercore.db.models import (
    Account,
    JournalEntry,
    JournalTransaction,
    ProcessedEvent,
    SettlementBatch,
)
from ledgercore.domain.errors import ReconciliationError
from ledgercore.domain.journal import MAX_AMOUNT_MINOR
from ledgercore.messaging.cache import (
    account_balance_key,
    settlement_velocity_key,
)

logger = logging.getLogger(__name__)
TRANSFER_EVENT_TYPE = "ledger.transfer.committed.v1"


@dataclass(frozen=True, slots=True)
class TransferEvent:
    event_id: UUID
    transaction_id: UUID
    amount_minor: int
    currency: str
    source_account_code: str
    destination_account_code: str


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    processed: bool
    batch_date: date
    currency: str
    transfer_count: int
    gross_minor: int
    account_ids: tuple[UUID, ...]


def parse_transfer_event(message: bytes | dict[str, Any]) -> TransferEvent:
    """Decode and validate the stable transfer event envelope."""
    try:
        envelope = json.loads(message) if isinstance(message, bytes) else message
        if not isinstance(envelope, dict) or envelope.get("event_type") != TRANSFER_EVENT_TYPE:
            raise ReconciliationError("Unsupported event type for transfer reconciliation.")
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise ReconciliationError("Transfer event payload must be an object.")
        event_id = UUID(str(envelope["event_id"]))
        transaction_id = UUID(str(payload["transaction_id"]))
        amount_minor = payload["amount_minor"]
        currency = payload["currency"]
        source = payload["source_account_code"]
        destination = payload["destination_account_code"]
    except ReconciliationError:
        raise
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ReconciliationError("Malformed transfer event envelope.") from exc

    if (
        type(amount_minor) is not int
        or amount_minor <= 0
        or amount_minor > MAX_AMOUNT_MINOR
    ):
        raise ReconciliationError("Transfer event amount_minor must be a positive integer.")
    if (
        not isinstance(currency, str)
        or len(currency) != 3
        or not currency.isupper()
        or not currency.isalpha()
    ):
        raise ReconciliationError("Transfer event currency must be a three-letter code.")
    if not isinstance(source, str) or not isinstance(destination, str) or source == destination:
        raise ReconciliationError("Transfer event must identify two distinct account codes.")
    return TransferEvent(
        event_id=event_id,
        transaction_id=transaction_id,
        amount_minor=amount_minor,
        currency=currency,
        source_account_code=source,
        destination_account_code=destination,
    )


async def _refresh_caches(
    redis: Redis | None,
    *,
    account_ids: tuple[UUID, ...],
    batch_date: date,
    currency: str,
    transfer_count: int,
    gross_minor: int,
    settings: Settings,
) -> None:
    if redis is None:
        return
    try:
        if account_ids:
            await redis.delete(*(account_balance_key(account_id) for account_id in account_ids))
        await redis.set(
            settlement_velocity_key(batch_date, currency),
            json.dumps({"transfer_count": transfer_count, "gross_minor": gross_minor}),
            ex=settings.settlement_cache_ttl_seconds,
        )
    except Exception:
        logger.warning("reconciliation_cache_refresh_failed", exc_info=True)


async def reconcile_transfer_event(
    session_factory: async_sessionmaker[AsyncSession],
    message: bytes | dict[str, Any],
    *,
    redis: Redis | None = None,
    settings: Settings | None = None,
) -> ReconciliationResult:
    """Verify a transfer journal and apply one durable daily aggregate contribution."""
    event = parse_transfer_event(message)
    runtime_settings = settings or Settings()
    was_processed = False

    async with session_factory() as session, session.begin():
        transaction = await session.scalar(
            select(JournalTransaction).where(JournalTransaction.id == event.transaction_id)
        )
        if transaction is None:
            raise ReconciliationError("Transfer event references an unknown journal transaction.")

        rows = (
            await session.execute(
                select(JournalEntry, Account)
                .join(Account, Account.id == JournalEntry.account_id)
                .where(JournalEntry.journal_id == event.transaction_id)
                .order_by(JournalEntry.line_number)
            )
        ).all()
        if len(rows) < 2:
            raise ReconciliationError("Transfer journal must have at least two entries.")

        totals: dict[str, dict[str, int]] = defaultdict(lambda: {"DR": 0, "CR": 0})
        for entry, _account in rows:
            if entry.direction not in {"DR", "CR"} or entry.amount_minor <= 0:
                raise ReconciliationError("Transfer journal contains an invalid entry.")
            totals[entry.currency][entry.direction] += entry.amount_minor
        if any(values["DR"] != values["CR"] for values in totals.values()):
            raise ReconciliationError("Journal transaction debits and credits do not balance.")

        source_rows = [
            (entry, account)
            for entry, account in rows
            if account.code == event.source_account_code
        ]
        destination_rows = [
            (entry, account)
            for entry, account in rows
            if account.code == event.destination_account_code
        ]
        if len(rows) != 2 or len(source_rows) != 1 or len(destination_rows) != 1:
            raise ReconciliationError("Transfer event does not match its two journal entries.")
        source_entry = source_rows[0][0]
        destination_entry = destination_rows[0][0]
        if (
            source_entry.currency != event.currency
            or destination_entry.currency != event.currency
            or source_entry.amount_minor != event.amount_minor
            or destination_entry.amount_minor != event.amount_minor
            or source_entry.direction == destination_entry.direction
        ):
            raise ReconciliationError("Transfer event amount or currency differs from its journal.")

        batch_date = transaction.created_at.astimezone(UTC).date()
        batch_insert = (
            pg_insert(SettlementBatch)
            .values(
                batch_date=batch_date,
                currency=event.currency,
                transfer_count=0,
                gross_minor=0,
                status="reconciled",
                reconciled_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(index_elements=["batch_date", "currency"])
        )
        await session.execute(batch_insert)
        batch = await session.scalar(
            select(SettlementBatch)
            .where(
                SettlementBatch.batch_date == batch_date,
                SettlementBatch.currency == event.currency,
            )
            .with_for_update()
        )
        if batch is None:
            raise RuntimeError("Settlement batch disappeared during reconciliation.")

        claim = (
            pg_insert(ProcessedEvent)
            .values(
                event_id=event.event_id,
                event_type=TRANSFER_EVENT_TYPE,
                transaction_id=event.transaction_id,
                batch_date=batch_date,
                currency=event.currency,
                gross_minor=event.amount_minor,
            )
            .on_conflict_do_nothing(index_elements=[ProcessedEvent.event_id])
            .returning(ProcessedEvent.event_id)
        )
        was_processed = (await session.scalar(claim)) is not None
        if not was_processed:
            prior_event = await session.get(ProcessedEvent, event.event_id)
            if prior_event is None or (
                prior_event.transaction_id != event.transaction_id
                or prior_event.batch_date != batch_date
                or prior_event.currency != event.currency
                or prior_event.gross_minor != event.amount_minor
            ):
                raise ReconciliationError("Event ID was reused for a different transfer payload.")
        if was_processed:
            batch.transfer_count += 1
            batch.gross_minor += event.amount_minor
            batch.status = "reconciled"
            batch.reconciled_at = datetime.now(UTC)
        transfer_count = batch.transfer_count
        gross_minor = batch.gross_minor
        account_ids = tuple(account.id for _entry, account in rows)

    await _refresh_caches(
        redis,
        account_ids=account_ids,
        batch_date=batch_date,
        currency=event.currency,
        transfer_count=transfer_count,
        gross_minor=gross_minor,
        settings=runtime_settings,
    )
    return ReconciliationResult(
        processed=was_processed,
        batch_date=batch_date,
        currency=event.currency,
        transfer_count=transfer_count,
        gross_minor=gross_minor,
        account_ids=account_ids,
    )


async def rebuild_settlement_batch(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    batch_date: date,
    currency: str,
) -> SettlementBatch:
    """Recompute one batch from its durable, deduplicated event contributions."""
    async with session_factory() as session, session.begin():
        await session.execute(
            pg_insert(SettlementBatch)
            .values(
                batch_date=batch_date,
                currency=currency,
                transfer_count=0,
                gross_minor=0,
                status="reconciled",
                reconciled_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(index_elements=["batch_date", "currency"])
        )
        batch = await session.scalar(
            select(SettlementBatch)
            .where(
                SettlementBatch.batch_date == batch_date,
                SettlementBatch.currency == currency,
            )
            .with_for_update()
        )
        if batch is None:
            raise RuntimeError("Settlement batch disappeared during rebuild.")
        totals = await session.execute(
            select(
                func.count(ProcessedEvent.event_id),
                func.coalesce(func.sum(ProcessedEvent.gross_minor), 0),
            ).where(
                ProcessedEvent.batch_date == batch_date,
                ProcessedEvent.currency == currency,
                ProcessedEvent.event_type == TRANSFER_EVENT_TYPE,
            )
        )
        count, gross = totals.one()
        batch.transfer_count = int(count)
        batch.gross_minor = int(gross)
        batch.status = "reconciled"
        batch.reconciled_at = datetime.now(UTC)
        return batch
