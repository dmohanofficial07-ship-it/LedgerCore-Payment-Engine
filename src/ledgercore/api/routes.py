"""HTTP endpoints for health and journal posting."""

import json
import logging
from datetime import UTC, date, datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import case, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ledgercore.api.dependencies import get_session
from ledgercore.api.schemas import (
    AccountBalanceResponse,
    CreateJournalRequest,
    CreateJournalResponse,
    CreateTransferRequest,
    CreateTransferResponse,
    DailyReconciliationResponse,
    HealthResponse,
    SettlementBatchResponse,
)
from ledgercore.config import Settings
from ledgercore.db.models import Account, JournalEntry, JournalTransaction, SettlementBatch
from ledgercore.domain.errors import DomainError, IdempotencyConflict, UnknownAccount
from ledgercore.domain.journal import Direction, JournalLine
from ledgercore.domain.journal_service import create_journal, create_transfer
from ledgercore.messaging.cache import (
    account_balance_key,
    invalidate_account_balances,
    settlement_velocity_key,
)

router = APIRouter()
logger = logging.getLogger(__name__)


async def _invalidate_codes(
    request: Request,
    account_codes: set[str],
    currency: str | None = None,
    transaction_id: UUID | None = None,
) -> None:
    redis = getattr(request.app.state, "redis_client", None)
    if redis is None:
        return
    try:
        async with request.app.state.session_factory() as session:
            account_ids = (
                await session.scalars(select(Account.id).where(Account.code.in_(account_codes)))
            ).all()
            transaction = (
                await session.get(JournalTransaction, transaction_id)
                if transaction_id is not None
                else None
            )
        await invalidate_account_balances(redis, account_ids)
        if currency is not None:
            batch_date = (
                transaction.created_at.astimezone(UTC).date()
                if transaction is not None
                else datetime.now(UTC).date()
            )
            await redis.delete(settlement_velocity_key(batch_date, currency))
    except Exception:
        logger.warning("transfer_cache_invalidation_failed", exc_info=True)


@router.get("/healthz", response_model=HealthResponse, tags=["health"])
async def healthz() -> HealthResponse:
    return HealthResponse(status="ok", dependencies={}, checked_at=datetime.now(UTC))


@router.get("/readyz", response_model=HealthResponse, tags=["health"])
async def readyz(request: Request) -> HealthResponse:
    dependencies = {"postgres": False, "redis": False, "kafka": False}
    try:
        async with request.app.state.session_factory() as session:
            await session.execute(text("SELECT 1"))
        dependencies["postgres"] = True
    except Exception:
        pass
    try:
        await request.app.state.redis_client.ping()
        dependencies["redis"] = True
    except Exception:
        pass
    dependencies["kafka"] = bool(request.app.state.kafka_started)
    ready = all(dependencies.values())
    response = HealthResponse(
        status="ok" if ready else "not_ready",
        dependencies=dependencies,
        checked_at=datetime.now(UTC),
    )
    if not ready:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=response.model_dump(),
        )
    return response


@router.post(
    "/v1/journals",
    response_model=CreateJournalResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["journals"],
)
async def post_journal(
    payload: CreateJournalRequest,
    request: Request,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=200),
    session: AsyncSession = Depends(get_session),  # noqa: B008
) -> CreateJournalResponse:
    correlation_id = request.state.correlation_id
    lines = [
        JournalLine(
            account_code=line.account_code,
            direction=Direction(line.direction),
            amount_minor=line.amount_minor,
            currency=line.currency,
        )
        for line in payload.entries
    ]
    try:
        result = await create_journal(
            session,
            idempotency_key=idempotency_key,
            description=payload.description,
            correlation_id=correlation_id,
            lines=lines,
        )
    except IdempotencyConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except UnknownAccount as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except DomainError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not result.replayed:
        await _invalidate_codes(
            request,
            {line.account_code for line in payload.entries},
            payload.entries[0].currency,
        )
    return CreateJournalResponse(transaction_id=result.transaction_id, replayed=result.replayed)


@router.post(
    "/v1/transfers",
    response_model=CreateTransferResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["transfers"],
    responses={409: {"description": "Idempotency conflict or request still in progress"}},
)
async def post_transfer(
    payload: CreateTransferRequest,
    request: Request,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=200),
) -> JSONResponse:
    outcome = await create_transfer(
        request.app.state.session_factory,
        idempotency_key=idempotency_key,
        source_account_code=payload.source_account_code,
        destination_account_code=payload.destination_account_code,
        amount_minor=payload.amount_minor,
        currency=payload.currency,
        description=payload.description,
        correlation_id=request.state.correlation_id,
    )
    if outcome.status_code == 201 and not outcome.replayed:
        await _invalidate_codes(
            request,
            {payload.source_account_code, payload.destination_account_code},
            payload.currency,
            UUID(str(outcome.response_body["transaction_id"])),
        )
    headers = {"Idempotency-Replayed": str(outcome.replayed).lower()}
    if outcome.retry_after_seconds is not None:
        headers["Retry-After"] = str(outcome.retry_after_seconds)
    return JSONResponse(
        status_code=outcome.status_code,
        content=outcome.response_body,
        headers=headers,
    )


@router.get(
    "/v1/accounts/{account_id}/balance",
    response_model=AccountBalanceResponse,
    tags=["accounts"],
)
async def get_account_balance(
    account_id: UUID,
    request: Request,
    session: AsyncSession = Depends(get_session),  # noqa: B008
) -> AccountBalanceResponse:
    account = await session.scalar(select(Account).where(Account.id == account_id))
    if account is None:
        raise HTTPException(status_code=404, detail="Account not found.")

    redis = getattr(request.app.state, "redis_client", None)
    cache_key = account_balance_key(account.id)
    if redis is not None:
        try:
            cached = await redis.get(cache_key)
            if cached is not None:
                return AccountBalanceResponse(
                    account_id=account.id,
                    account_code=account.code,
                    currency=account.currency,
                    balance_minor=int(cached),
                )
        except Exception:
            logger.warning("balance_cache_read_failed", exc_info=True)

    signed_amount = case(
        (JournalEntry.direction == account.normal_balance, JournalEntry.amount_minor),
        else_=-JournalEntry.amount_minor,
    )
    balance = await session.scalar(
        select(func.coalesce(func.sum(signed_amount), 0)).where(
            JournalEntry.account_id == account.id,
            JournalEntry.currency == account.currency,
        )
    )
    balance_minor = int(balance or 0)
    if redis is not None:
        try:
            settings = getattr(request.app.state, "settings", Settings())
            await redis.set(cache_key, str(balance_minor), ex=settings.balance_cache_ttl_seconds)
        except Exception:
            logger.warning("balance_cache_write_failed", exc_info=True)
    return AccountBalanceResponse(
        account_id=account.id,
        account_code=account.code,
        currency=account.currency,
        balance_minor=balance_minor,
    )


@router.get(
    "/v1/reconciliation/daily",
    response_model=DailyReconciliationResponse,
    tags=["reconciliation"],
)
async def get_daily_reconciliation(
    requested_date: Annotated[date, Query(alias="date")],
    request: Request,
    session: AsyncSession = Depends(get_session),  # noqa: B008
) -> DailyReconciliationResponse:
    batches = (
        await session.scalars(
            select(SettlementBatch)
            .where(SettlementBatch.batch_date == requested_date)
            .order_by(SettlementBatch.currency)
        )
    ).all()
    redis = getattr(request.app.state, "redis_client", None)
    settings = getattr(request.app.state, "settings", Settings())
    response_batches: list[SettlementBatchResponse] = []
    for batch in batches:
        transfer_count = batch.transfer_count
        gross_minor = batch.gross_minor
        if redis is not None:
            cache_key = settlement_velocity_key(batch.batch_date, batch.currency)
            try:
                cached = await redis.get(cache_key)
                if cached is not None:
                    cache_value = json.loads(cached)
                    cached_count = cache_value.get("transfer_count")
                    cached_gross = cache_value.get("gross_minor")
                    if (
                        type(cached_count) is int
                        and cached_count >= 0
                        and type(cached_gross) is int
                        and cached_gross >= 0
                    ):
                        transfer_count = cached_count
                        gross_minor = cached_gross
                else:
                    await redis.set(
                        cache_key,
                        json.dumps(
                            {"transfer_count": transfer_count, "gross_minor": gross_minor}
                        ),
                        ex=settings.settlement_cache_ttl_seconds,
                    )
            except Exception:
                logger.warning("settlement_cache_read_failed", exc_info=True)
        response_batches.append(
            SettlementBatchResponse(
                batch_date=batch.batch_date,
                currency=batch.currency,
                transfer_count=transfer_count,
                gross_minor=gross_minor,
                status="reconciled",
                reconciled_at=batch.reconciled_at,
            )
        )
    return DailyReconciliationResponse(
        date=requested_date,
        batches=response_batches,
    )

