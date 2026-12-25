"""PostgreSQL integration coverage for idempotent journal persistence."""

import os
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ledgercore.db.models import Account, JournalEntry, JournalTransaction, OutboxEvent
from ledgercore.domain.errors import IdempotencyConflict
from ledgercore.domain.journal import Direction, JournalLine
from ledgercore.domain.journal_service import create_journal

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_posting_is_idempotent_and_writes_outbox_event() -> None:
    database_url = os.getenv("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("Set TEST_DATABASE_URL to a migrated PostgreSQL database.")

    engine = create_async_engine(database_url, pool_pre_ping=True)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    suffix = uuid4().hex
    debit_code = f"test:debit:{suffix}"
    credit_code = f"test:credit:{suffix}"
    key = f"integration:{suffix}"

    try:
        async with factory() as session, session.begin():
            session.add_all(
                [
                    Account(code=debit_code, name="Integration debit", currency="USD"),
                    Account(code=credit_code, name="Integration credit", currency="USD"),
                ]
            )

        lines = [
            JournalLine(debit_code, Direction.DEBIT, 2500, "USD"),
            JournalLine(credit_code, Direction.CREDIT, 2500, "USD"),
        ]
        async with factory() as session:
            first = await create_journal(
                session,
                idempotency_key=key,
                description="integration payment",
                correlation_id=suffix,
                lines=lines,
            )
        async with factory() as session:
            replay = await create_journal(
                session,
                idempotency_key=key,
                description="integration payment",
                correlation_id="replay-correlation",
                lines=lines,
            )
        assert not first.replayed
        assert replay.replayed
        assert replay.transaction_id == first.transaction_id

        async with factory() as session:
            entries = (
                await session.scalars(
                    select(JournalEntry).where(JournalEntry.journal_id == first.transaction_id)
                )
            ).all()
            journal = await session.get(JournalTransaction, first.transaction_id)
            outbox = (await session.scalars(select(OutboxEvent))).all()
            matching_outbox = [
                event
                for event in outbox
                if event.payload["transaction_id"] == str(first.transaction_id)
            ]
            assert len(entries) == 2
            assert journal is not None
            assert len(matching_outbox) == 1

        async with factory() as session:
            with pytest.raises(IdempotencyConflict):
                await create_journal(
                    session,
                    idempotency_key=key,
                    description="different payment",
                    correlation_id=suffix,
                    lines=lines,
                )
    finally:
        await engine.dispose()

