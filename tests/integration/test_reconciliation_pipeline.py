"""PostgreSQL integration coverage for relay retries and daily reconciliation."""

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ledgercore.api.routes import router
from ledgercore.config import Settings
from ledgercore.db.models import Account, OutboxEvent, SettlementBatch
from ledgercore.domain.journal import Direction, JournalLine
from ledgercore.domain.journal_service import create_journal, create_transfer
from ledgercore.messaging.cache import settlement_velocity_key
from ledgercore.messaging.reconciliation import reconcile_transfer_event
from ledgercore.messaging.worker import publish_pending

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


class FakeProducer:
    def __init__(self, fail_topics: set[str] | None = None) -> None:
        self.fail_topics = fail_topics or set()
        self.messages: list[tuple[str, bytes | None, bytes]] = []

    async def send_and_wait(
        self,
        topic: str,
        value: bytes,
        *,
        key: bytes | None = None,
    ) -> None:
        if topic in self.fail_topics:
            raise RuntimeError(f"simulated failure for {topic}")
        self.messages.append((topic, key, value))


class FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self.values.get(key)

    async def set(self, key: str, value: str, *, ex: int) -> bool:
        self.values[key] = value
        return True

    async def delete(self, *keys: str) -> int:
        removed = 0
        for key in keys:
            if key in self.values:
                del self.values[key]
                removed += 1
        return removed


@pytest.fixture
async def db_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    database_url = os.getenv("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("Set TEST_DATABASE_URL to a migrated PostgreSQL database.")
    engine = create_async_engine(database_url, pool_pre_ping=True)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()


async def test_outbox_relay_publishes_and_records_attempt(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    event_id = uuid4()
    async with db_factory() as session, session.begin():
        session.add(
            OutboxEvent(
                id=event_id,
                event_type="ledger.transfer.committed.v1",
                payload={"transaction_id": str(uuid4()), "currency": "USD"},
                created_at=datetime(2000, 1, 1, tzinfo=UTC),
            )
        )

    producer = FakeProducer()
    settings = Settings(kafka_topic="ledger.transfers.v1", outbox_batch_size=1)
    advanced = await publish_pending(producer, db_factory, settings)

    assert advanced == 1
    assert len(producer.messages) == 1
    assert producer.messages[0][0] == "ledger.transfers.v1"
    assert producer.messages[0][1] == str(event_id).encode()
    async with db_factory() as session:
        event = await session.get(OutboxEvent, event_id)
        assert event is not None
        assert event.attempts == 1
        assert event.published_at is not None
        assert event.last_error is None
        assert event.next_attempt_at is None


async def test_outbox_retries_with_backoff_then_routes_exhausted_event_to_dlq(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    event_id = uuid4()
    async with db_factory() as session, session.begin():
        session.add(
            OutboxEvent(
                id=event_id,
                event_type="ledger.transfer.committed.v1",
                payload={"transaction_id": str(uuid4()), "currency": "USD"},
                created_at=datetime(2001, 1, 1, tzinfo=UTC),
            )
        )

    producer = FakeProducer(fail_topics={"ledger.transfers.v1"})
    settings = Settings(
        kafka_topic="ledger.transfers.v1",
        kafka_dlq_topic="ledger.transfers.dlq.v1",
        outbox_max_attempts=2,
        outbox_batch_size=1,
        outbox_retry_base_seconds=0.01,
        outbox_retry_max_seconds=1,
    )
    first = await publish_pending(producer, db_factory, settings)
    assert first == 0
    async with db_factory() as session:
        event = await session.get(OutboxEvent, event_id)
        assert event is not None
        assert event.attempts == 1
        assert event.last_error is not None
        assert event.next_attempt_at is not None
        # Make the due retry deterministic without sleeping.
        event.next_attempt_at = datetime.now(UTC)
        await session.commit()

    second = await publish_pending(producer, db_factory, settings)
    assert second == 1
    assert [message[0] for message in producer.messages] == ["ledger.transfers.dlq.v1"]
    async with db_factory() as session:
        event = await session.get(OutboxEvent, event_id)
        assert event is not None
        assert event.attempts == 2
        assert event.published_at is None
        assert event.dead_lettered_at is not None
        assert event.next_attempt_at is None


async def test_consumer_deduplicates_daily_totals_and_balance_endpoint_derives_ledger(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    suffix = uuid4().hex
    source_code = f"test:reconcile-source:{suffix}"
    destination_code = f"test:reconcile-destination:{suffix}"
    equity_code = f"test:reconcile-equity:{suffix}"
    async with db_factory() as session, session.begin():
        session.add_all(
            [
                Account(
                    code=source_code,
                    name="Reconciliation source",
                    currency="USD",
                    normal_balance="DR",
                ),
                Account(
                    code=destination_code,
                    name="Reconciliation destination",
                    currency="USD",
                    normal_balance="DR",
                ),
                Account(
                    code=equity_code,
                    name="Reconciliation equity",
                    currency="USD",
                    normal_balance="CR",
                ),
            ]
        )
    async with db_factory() as session:
        await create_journal(
            session,
            idempotency_key=f"reconcile-opening:{suffix}",
            description="reconciliation opening balance",
            correlation_id=suffix,
            lines=[
                JournalLine(source_code, Direction.DEBIT, 10_000, "USD"),
                JournalLine(equity_code, Direction.CREDIT, 10_000, "USD"),
            ],
        )

    for amount, key in ((500, "one"), (1_000, "two")):
        outcome = await create_transfer(
            db_factory,
            idempotency_key=f"reconcile-{key}:{suffix}",
            source_account_code=source_code,
            destination_account_code=destination_code,
            amount_minor=amount,
            currency="USD",
            description="reconciliation integration transfer",
            correlation_id=suffix,
        )
        assert outcome.status_code == 201

    async with db_factory() as session:
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.event_type == "ledger.transfer.committed.v1")
                .order_by(OutboxEvent.created_at, OutboxEvent.id)
            )
        ).all()
        matching_events = [
            event
            for event in events
            if event.payload.get("source_account_code") == source_code
        ]
        source = await session.scalar(select(Account).where(Account.code == source_code))
        assert source is not None
        batch_date = matching_events[0].created_at.astimezone(UTC).date()
        previous_batch = await session.scalar(
            select(SettlementBatch).where(
                SettlementBatch.batch_date == batch_date,
                SettlementBatch.currency == "USD",
            )
        )
        previous_count = previous_batch.transfer_count if previous_batch is not None else 0
        previous_gross = previous_batch.gross_minor if previous_batch is not None else 0

    redis = FakeRedis()
    results = []
    for event in matching_events:
        envelope = {
            "event_id": str(event.id),
            "event_type": event.event_type,
            "created_at": event.created_at.isoformat(),
            "payload": event.payload,
        }
        results.append(await reconcile_transfer_event(db_factory, envelope, redis=redis))
    duplicate = await reconcile_transfer_event(
        db_factory,
        {
            "event_id": str(matching_events[0].id),
            "event_type": matching_events[0].event_type,
            "created_at": matching_events[0].created_at.isoformat(),
            "payload": matching_events[0].payload,
        },
        redis=redis,
    )

    assert [result.processed for result in results] == [True, True]
    assert duplicate.processed is False
    assert duplicate.transfer_count == previous_count + 2
    assert duplicate.gross_minor == previous_gross + 1_500
    assert results[0].batch_date == batch_date
    async with db_factory() as session:
        batch = await session.scalar(
            select(SettlementBatch).where(
                SettlementBatch.batch_date == batch_date,
                SettlementBatch.currency == "USD",
            )
        )
        assert batch is not None
        assert batch.transfer_count == previous_count + 2
        assert batch.gross_minor == previous_gross + 1_500

    app = FastAPI()
    app.state.session_factory = db_factory
    app.state.redis_client = redis
    app.state.settings = Settings()
    app.include_router(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://ledgercore"
    ) as client:
        daily = await client.get(
            "/v1/reconciliation/daily", params={"date": batch_date.isoformat()}
        )
        balance = await client.get(f"/v1/accounts/{source.id}/balance")
    assert daily.status_code == 200
    assert daily.json()["batches"][0]["transfer_count"] == previous_count + 2
    assert daily.json()["batches"][0]["gross_minor"] == previous_gross + 1_500
    assert balance.status_code == 200
    assert balance.json()["balance_minor"] == 8_500
    assert settlement_velocity_key(batch_date, "USD") in redis.values

