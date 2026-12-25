"""PostgreSQL transfer locking, funds, and idempotency integration tests."""

import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi import FastAPI, Request
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ledgercore.api.routes import router
from ledgercore.db.models import Account, IdempotencyRecord
from ledgercore.domain.journal import Direction, JournalLine
from ledgercore.domain.journal_service import (
    _claim_idempotency_key,
    _post_claimed_transfer,
    create_journal,
    create_transfer,
    transfer_request_payload,
)
from ledgercore.idempotency.fingerprint import request_fingerprint

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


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


async def create_transfer_accounts(
    db_factory: async_sessionmaker[AsyncSession],
    *,
    with_funds: bool,
) -> tuple[str, str]:
    suffix = uuid4().hex
    source_code = f"test:transfer-source:{suffix}"
    destination_code = f"test:transfer-destination:{suffix}"
    equity_code = f"test:transfer-equity:{suffix}"
    async with db_factory() as session, session.begin():
        session.add_all(
            [
                Account(
                    code=source_code,
                    name="Transfer source",
                    currency="USD",
                    normal_balance="DR",
                ),
                Account(
                    code=destination_code,
                    name="Transfer destination",
                    currency="USD",
                    normal_balance="DR",
                ),
            ]
        )
        if with_funds:
            session.add(
                Account(
                    code=equity_code,
                    name="Opening equity",
                    currency="USD",
                    normal_balance="CR",
                )
            )

    if with_funds:
        async with db_factory() as session:
            await create_journal(
                session,
                idempotency_key=f"integration-opening:{suffix}",
                description="integration opening balances",
                correlation_id=suffix,
                lines=[
                    JournalLine(source_code, Direction.DEBIT, 100_000, "USD"),
                    JournalLine(destination_code, Direction.DEBIT, 100_000, "USD"),
                    JournalLine(equity_code, Direction.CREDIT, 200_000, "USD"),
                ],
            )
    return source_code, destination_code


async def post_transfer(
    db_factory: async_sessionmaker[AsyncSession],
    *,
    key: str,
    source: str,
    destination: str,
    amount: int = 1_000,
):
    return await create_transfer(
        db_factory,
        idempotency_key=key,
        source_account_code=source,
        destination_account_code=destination,
        amount_minor=amount,
        currency="USD",
        description="integration transfer",
        correlation_id=uuid4().hex,
    )


def create_test_api(db_factory: async_sessionmaker[AsyncSession]) -> FastAPI:
    app = FastAPI()
    app.state.session_factory = db_factory

    @app.middleware("http")
    async def set_correlation_id(request: Request, call_next):  # type: ignore[no-untyped-def]
        request.state.correlation_id = "integration-request"
        return await call_next(request)

    app.include_router(router)
    return app


async def test_concurrent_opposing_transfers_complete_without_deadlock(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_a, account_b = await create_transfer_accounts(db_factory, with_funds=True)
    outcomes = await asyncio.wait_for(
        asyncio.gather(
            post_transfer(
                db_factory,
                key=f"opposing-a:{uuid4().hex}",
                source=account_a,
                destination=account_b,
            ),
            post_transfer(
                db_factory,
                key=f"opposing-b:{uuid4().hex}",
                source=account_b,
                destination=account_a,
            ),
        ),
        timeout=10,
    )
    assert [outcome.status_code for outcome in outcomes] == [201, 201]


async def test_duplicate_retry_replays_status_and_exact_body(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    source, destination = await create_transfer_accounts(db_factory, with_funds=True)
    key = f"retry:{uuid4().hex}"
    first = await post_transfer(db_factory, key=key, source=source, destination=destination)
    retry = await post_transfer(db_factory, key=key, source=source, destination=destination)
    assert first.status_code == retry.status_code == 201
    assert first.response_body == retry.response_body
    assert not first.replayed
    assert retry.replayed


async def test_payload_mismatch_returns_409_without_second_posting(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    source, destination = await create_transfer_accounts(db_factory, with_funds=True)
    key = f"mismatch:{uuid4().hex}"
    app = create_test_api(db_factory)
    payload = {
        "source_account_code": source,
        "destination_account_code": destination,
        "amount_minor": 1_000,
        "currency": "USD",
        "description": "integration transfer",
    }
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://ledgercore") as client:
        first = await client.post(
            "/v1/transfers",
            headers={"Idempotency-Key": key},
            json=payload,
        )
        mismatch = await client.post(
            "/v1/transfers",
            headers={"Idempotency-Key": key},
            json={**payload, "amount_minor": 1_001},
        )
    assert first.status_code == 201
    assert mismatch.status_code == 409
    assert "different request" in mismatch.json()["detail"]


async def test_insufficient_funds_rejection_is_stored_and_replayed(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    source, destination = await create_transfer_accounts(db_factory, with_funds=False)
    key = f"insufficient:{uuid4().hex}"
    first = await post_transfer(db_factory, key=key, source=source, destination=destination)
    retry = await post_transfer(db_factory, key=key, source=source, destination=destination)
    assert first.status_code == retry.status_code == 422
    assert "insufficient available funds" in first.response_body["detail"]
    assert first.response_body == retry.response_body
    assert retry.replayed


async def test_live_lease_returns_409_and_expired_lease_is_recovered(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    source, destination = await create_transfer_accounts(db_factory, with_funds=True)
    now = datetime.now(UTC)
    live_key = f"live-lease:{uuid4().hex}"
    stale_key = f"stale-lease:{uuid4().hex}"

    for key, locked_until in (
        (live_key, now + timedelta(minutes=1)),
        (stale_key, now - timedelta(minutes=1)),
    ):
        payload = transfer_request_payload(
            source_account_code=source,
            destination_account_code=destination,
            amount_minor=1_000,
            currency="USD",
            description="integration transfer",
        )
        async with db_factory() as session, session.begin():
            session.add(
                IdempotencyRecord(
                    idempotency_key=key,
                    request_hash=request_fingerprint(payload),
                    state="processing",
                    locked_until=locked_until,
                    lease_token=uuid4(),
                )
            )

    live = await post_transfer(db_factory, key=live_key, source=source, destination=destination)
    recovered = await post_transfer(
        db_factory,
        key=stale_key,
        source=source,
        destination=destination,
    )
    assert live.status_code == 409
    assert recovered.status_code == 201


async def test_reclaimed_lease_fences_original_worker(
    db_factory: async_sessionmaker[AsyncSession],
) -> None:
    source, destination = await create_transfer_accounts(db_factory, with_funds=True)
    key = f"fenced-lease:{uuid4().hex}"
    request_payload = transfer_request_payload(
        source_account_code=source,
        destination_account_code=destination,
        amount_minor=1_000,
        currency="USD",
        description="integration transfer",
    )
    request_hash = request_fingerprint(request_payload)
    original_token = uuid4()

    async with db_factory() as session, session.begin():
        session.add(
            IdempotencyRecord(
                idempotency_key=key,
                request_hash=request_hash,
                state="processing",
                locked_until=datetime.now(UTC) - timedelta(minutes=1),
                lease_token=original_token,
            )
        )

    reclaimed = await _claim_idempotency_key(
        db_factory,
        idempotency_key=key,
        request_hash=request_hash,
    )
    assert reclaimed.lease_token is not None
    assert reclaimed.lease_token != original_token

    stale_outcome = await _post_claimed_transfer(
        db_factory,
        idempotency_key=key,
        lease_token=original_token,
        request_hash=request_hash,
        source_account_code=source,
        destination_account_code=destination,
        amount_minor=1_000,
        currency="USD",
        description="integration transfer",
        correlation_id="fenced-original-worker",
    )
    current_outcome = await _post_claimed_transfer(
        db_factory,
        idempotency_key=key,
        lease_token=reclaimed.lease_token,
        request_hash=request_hash,
        source_account_code=source,
        destination_account_code=destination,
        amount_minor=1_000,
        currency="USD",
        description="integration transfer",
        correlation_id="fenced-retry-worker",
    )

    assert stale_outcome.status_code == 409
    assert current_outcome.status_code == 201
    assert current_outcome.response_body["amount_minor"] == 1_000

