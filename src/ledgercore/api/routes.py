"""HTTP endpoints for health and journal posting."""

from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ledgercore.api.dependencies import get_session
from ledgercore.api.schemas import (
    CreateJournalRequest,
    CreateJournalResponse,
    CreateTransferRequest,
    CreateTransferResponse,
    HealthResponse,
)
from ledgercore.domain.errors import DomainError, IdempotencyConflict, UnknownAccount
from ledgercore.domain.journal import Direction, JournalLine
from ledgercore.domain.journal_service import create_journal, create_transfer

router = APIRouter()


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
    headers = {"Idempotency-Replayed": str(outcome.replayed).lower()}
    if outcome.retry_after_seconds is not None:
        headers["Retry-After"] = str(outcome.retry_after_seconds)
    return JSONResponse(
        status_code=outcome.status_code,
        content=outcome.response_body,
        headers=headers,
    )

