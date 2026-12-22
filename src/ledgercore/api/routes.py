"""HTTP endpoints for health and journal posting."""

from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ledgercore.api.dependencies import get_session
from ledgercore.api.schemas import (
    CreateJournalRequest,
    CreateJournalResponse,
    HealthResponse,
)
from ledgercore.domain.errors import DomainError, IdempotencyConflict, UnknownAccount
from ledgercore.domain.journal import Direction, JournalLine
from ledgercore.domain.journal_service import create_journal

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
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=response.model_dump())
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
    session: AsyncSession = Depends(get_session),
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

