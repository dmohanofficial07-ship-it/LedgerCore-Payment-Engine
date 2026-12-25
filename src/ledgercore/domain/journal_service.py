"""Concurrency-safe journal and transfer posting services."""

from collections.abc import Sequence
from dataclasses import dataclass
from hashlib import sha256
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import case, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ledgercore.db.models import (
    Account,
    IdempotencyRecord,
    JournalEntry,
    JournalTransaction,
    OutboxEvent,
)
from ledgercore.domain.errors import (
    IdempotencyConflict,
    InsufficientFunds,
    InvalidTransfer,
    UnknownAccount,
)
from ledgercore.domain.journal import Direction, JournalLine, validate_balanced
from ledgercore.domain.transfer import TransferAccount, validate_transfer_accounts
from ledgercore.idempotency.fingerprint import request_fingerprint

IDEMPOTENCY_LEASE_SECONDS = 30


def _lease_deadline() -> Any:
    return func.clock_timestamp() + text(f"INTERVAL '{IDEMPOTENCY_LEASE_SECONDS} seconds'")


@dataclass(frozen=True, slots=True)
class JournalResult:
    transaction_id: UUID
    replayed: bool


@dataclass(frozen=True, slots=True)
class TransferOutcome:
    status_code: int
    response_body: dict[str, Any]
    replayed: bool = False
    retry_after_seconds: int | None = None


@dataclass(frozen=True, slots=True)
class IdempotencyClaim:
    lease_token: UUID | None = None
    outcome: TransferOutcome | None = None


async def _lock_accounts_by_code(
    session: AsyncSession,
    account_codes: set[str],
) -> dict[str, Account]:
    """Lock all found accounts one at a time in stable UUID order."""
    account_ids = (
        await session.scalars(select(Account.id).where(Account.code.in_(account_codes)))
    ).all()
    locked: list[Account] = []
    for account_id in sorted(account_ids, key=str):
        account = await session.scalar(
            select(Account).where(Account.id == account_id).with_for_update()
        )
        if account is not None:
            locked.append(account)
    return {account.code: account for account in locked}


async def create_journal(
    session: AsyncSession,
    *,
    idempotency_key: str,
    description: str,
    correlation_id: str,
    lines: Sequence[JournalLine],
) -> JournalResult:
    """Persist a balanced journal once, locking account rows in deterministic order."""
    normalized_lines = list(lines)
    validate_balanced(normalized_lines)
    fingerprint = request_fingerprint(
        {
            "description": description,
            "entries": [
                {
                    "account_code": line.account_code,
                    "direction": line.direction.value,
                    "amount_minor": line.amount_minor,
                    "currency": line.currency,
                }
                for line in normalized_lines
            ],
        }
    )

    async with session.begin():
        statement = (
            pg_insert(JournalTransaction)
            .values(
                idempotency_key=idempotency_key,
                request_hash=fingerprint,
                description=description,
                correlation_id=correlation_id,
            )
            .on_conflict_do_nothing(index_elements=[JournalTransaction.idempotency_key])
            .returning(JournalTransaction.id)
        )
        transaction_id = (await session.execute(statement)).scalar_one_or_none()
        if transaction_id is None:
            existing = await session.scalar(
                select(JournalTransaction).where(
                    JournalTransaction.idempotency_key == idempotency_key
                )
            )
            if existing is None:
                raise RuntimeError("Conflicting journal disappeared during idempotency lookup.")
            if existing.request_hash != fingerprint:
                raise IdempotencyConflict(
                    "Idempotency key was already used for a different request."
                )
            return JournalResult(transaction_id=existing.id, replayed=True)

        account_codes = {line.account_code for line in normalized_lines}
        account_by_code = await _lock_accounts_by_code(session, account_codes)
        for line in normalized_lines:
            account = account_by_code.get(line.account_code)
            if account is None or not account.is_active or account.currency != line.currency:
                raise UnknownAccount(
                    f"Account '{line.account_code}' is unavailable for currency {line.currency}."
                )

        session.add_all(
            [
                JournalEntry(
                    journal_id=transaction_id,
                    line_number=line_number,
                    account_id=account_by_code[line.account_code].id,
                    direction=line.direction.value,
                    amount_minor=line.amount_minor,
                    currency=line.currency,
                )
                for line_number, line in enumerate(normalized_lines, start=1)
            ]
        )
        session.add(
            OutboxEvent(
                event_type="ledger.journal.committed.v1",
                payload={
                    "transaction_id": str(transaction_id),
                    "idempotency_key": idempotency_key,
                    "correlation_id": correlation_id,
                    "description": description,
                    "entries": [
                        {
                            "account_code": line.account_code,
                            "direction": line.direction.value,
                            "amount_minor": line.amount_minor,
                            "currency": line.currency,
                        }
                        for line in normalized_lines
                    ],
                },
            )
        )

    return JournalResult(transaction_id=transaction_id, replayed=False)


def transfer_request_payload(
    *,
    source_account_code: str,
    destination_account_code: str,
    amount_minor: int,
    currency: str,
    description: str,
) -> dict[str, Any]:
    return {
        "source_account_code": source_account_code,
        "destination_account_code": destination_account_code,
        "amount_minor": amount_minor,
        "currency": currency,
        "description": description,
    }


def _in_progress_outcome() -> TransferOutcome:
    return TransferOutcome(
        status_code=409,
        response_body={
            "detail": "A request with this idempotency key is still in progress.",
            "retry_after_seconds": 1,
        },
        retry_after_seconds=1,
    )


def _conflict_outcome() -> TransferOutcome:
    return TransferOutcome(
        status_code=409,
        response_body={"detail": "Idempotency key was already used for a different request."},
    )


def _stored_outcome(record: IdempotencyRecord) -> TransferOutcome:
    if record.response_status is None or record.response_body is None:
        raise RuntimeError("Completed idempotency record has no stored response.")
    return TransferOutcome(
        status_code=record.response_status,
        response_body=record.response_body,
        replayed=True,
    )


async def _claim_idempotency_key(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    idempotency_key: str,
    request_hash: str,
) -> IdempotencyClaim:
    """Claim a key, replay a completed result, or steal an expired lease atomically."""
    token = uuid4()
    async with session_factory() as session:
        async with session.begin():
            insert = (
                pg_insert(IdempotencyRecord)
                .values(
                    idempotency_key=idempotency_key,
                    request_hash=request_hash,
                    state="processing",
                    lease_token=token,
                    locked_until=_lease_deadline(),
                )
                .on_conflict_do_nothing(index_elements=[IdempotencyRecord.idempotency_key])
                .returning(IdempotencyRecord.idempotency_key)
            )
            inserted_key = (await session.execute(insert)).scalar_one_or_none()
            if inserted_key is not None:
                return IdempotencyClaim(lease_token=token)

            record = await session.scalar(
                select(IdempotencyRecord).where(
                    IdempotencyRecord.idempotency_key == idempotency_key
                )
            )
            if record is None:
                raise RuntimeError("Idempotency row disappeared after a unique-key conflict.")
            if record.request_hash != request_hash:
                return IdempotencyClaim(outcome=_conflict_outcome())
            if record.state == "completed":
                return IdempotencyClaim(outcome=_stored_outcome(record))

            recovered = await session.scalar(
                update(IdempotencyRecord)
                .where(
                    IdempotencyRecord.idempotency_key == idempotency_key,
                    IdempotencyRecord.request_hash == request_hash,
                    IdempotencyRecord.state == "processing",
                    IdempotencyRecord.locked_until <= func.clock_timestamp(),
                )
                .values(
                    lease_token=token,
                    locked_until=_lease_deadline(),
                    updated_at=func.clock_timestamp(),
                )
                .returning(IdempotencyRecord.idempotency_key)
            )
            if recovered is not None:
                return IdempotencyClaim(lease_token=token)
            refreshed = await session.scalar(
                select(IdempotencyRecord)
                .where(IdempotencyRecord.idempotency_key == idempotency_key)
                .execution_options(populate_existing=True)
            )
            if refreshed is not None and refreshed.request_hash != request_hash:
                return IdempotencyClaim(outcome=_conflict_outcome())
            if refreshed is not None and refreshed.state == "completed":
                return IdempotencyClaim(outcome=_stored_outcome(refreshed))
            return IdempotencyClaim(outcome=_in_progress_outcome())


async def _complete_record(
    session: AsyncSession,
    *,
    idempotency_key: str,
    lease_token: UUID,
    status_code: int,
    response_body: dict[str, Any],
) -> None:
    completed_key = await session.scalar(
        update(IdempotencyRecord)
        .where(
            IdempotencyRecord.idempotency_key == idempotency_key,
            IdempotencyRecord.state == "processing",
            IdempotencyRecord.lease_token == lease_token,
        )
        .values(
            state="completed",
            locked_until=None,
            lease_token=None,
            response_status=status_code,
            response_body=response_body,
            updated_at=func.clock_timestamp(),
        )
        .returning(IdempotencyRecord.idempotency_key)
    )
    if completed_key is None:
        raise RuntimeError("Idempotency lease was lost before transfer completion.")


async def _store_rejected_transfer(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    idempotency_key: str,
    lease_token: UUID,
    detail: str,
) -> TransferOutcome:
    async with session_factory() as session:
        async with session.begin():
            record = await session.scalar(
                select(IdempotencyRecord)
                .where(IdempotencyRecord.idempotency_key == idempotency_key)
                .with_for_update()
            )
            if record is None:
                raise RuntimeError(
                    "Idempotency record disappeared while saving transfer rejection."
                )
            if record.state == "completed":
                return _stored_outcome(record)
            if record.lease_token != lease_token:
                return _in_progress_outcome()
            response_body = {"detail": detail}
            await _complete_record(
                session,
                idempotency_key=idempotency_key,
                lease_token=lease_token,
                status_code=422,
                response_body=response_body,
            )
            return TransferOutcome(status_code=422, response_body=response_body)


async def _locked_account_map(
    session: AsyncSession,
    account_codes: set[str],
) -> dict[str, Account]:
    return await _lock_accounts_by_code(session, account_codes)


async def _post_claimed_transfer(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    idempotency_key: str,
    lease_token: UUID,
    request_hash: str,
    source_account_code: str,
    destination_account_code: str,
    amount_minor: int,
    currency: str,
    description: str,
    correlation_id: str,
) -> TransferOutcome:
    async with session_factory() as session:
        async with session.begin():
            record = await session.scalar(
                select(IdempotencyRecord)
                .where(IdempotencyRecord.idempotency_key == idempotency_key)
                .with_for_update()
            )
            if record is None:
                raise RuntimeError("Idempotency record disappeared before transfer posting.")
            if record.state == "completed":
                return _stored_outcome(record)
            if record.lease_token != lease_token:
                return _in_progress_outcome()

            account_by_code = await _locked_account_map(
                session,
                {source_account_code, destination_account_code},
            )
            source = account_by_code.get(source_account_code)
            destination = account_by_code.get(destination_account_code)
            if source is None or destination is None:
                raise InvalidTransfer("Both transfer accounts must exist.")

            amount = validate_transfer_accounts(
                TransferAccount(
                    id=source.id,
                    currency=source.currency,
                    normal_balance=Direction(source.normal_balance),
                    is_active=source.is_active,
                ),
                TransferAccount(
                    id=destination.id,
                    currency=destination.currency,
                    normal_balance=Direction(destination.normal_balance),
                    is_active=destination.is_active,
                ),
                currency=currency,
                amount_minor=amount_minor,
            )
            signed_balance = case(
                (JournalEntry.direction == source.normal_balance, JournalEntry.amount_minor),
                else_=-JournalEntry.amount_minor,
            )
            current_balance = await session.scalar(
                select(func.coalesce(func.sum(signed_balance), 0)).where(
                    JournalEntry.account_id == source.id,
                    JournalEntry.currency == source.currency,
                )
            )
            if int(current_balance or 0) < amount:
                raise InsufficientFunds("Source account has insufficient available funds.")

            transaction_id = uuid4()
            session.add(
                JournalTransaction(
                    id=transaction_id,
                    idempotency_key=(
                        f"transfer:{sha256(idempotency_key.encode()).hexdigest()}:{transaction_id.hex}"
                    ),
                    request_hash=request_hash,
                    description=description,
                    correlation_id=correlation_id,
                )
            )
            if source.normal_balance == Direction.DEBIT.value:
                source_direction, destination_direction = Direction.CREDIT, Direction.DEBIT
            else:
                source_direction, destination_direction = Direction.DEBIT, Direction.CREDIT
            transfer_lines = [
                JournalLine(source.code, source_direction, amount, currency),
                JournalLine(destination.code, destination_direction, amount, currency),
            ]
            validate_balanced(transfer_lines)
            session.add_all(
                [
                    JournalEntry(
                        journal_id=transaction_id,
                        line_number=line_number,
                        account_id=account.id,
                        direction=line.direction.value,
                        amount_minor=line.amount_minor,
                        currency=line.currency,
                    )
                    for line_number, (account, line) in enumerate(
                        zip((source, destination), transfer_lines, strict=True),
                        start=1,
                    )
                ]
            )
            session.add(
                OutboxEvent(
                    event_type="ledger.transfer.committed.v1",
                    payload={
                        "transaction_id": str(transaction_id),
                        "idempotency_key": idempotency_key,
                        "correlation_id": correlation_id,
                        "source_account_code": source.code,
                        "destination_account_code": destination.code,
                        "amount_minor": amount,
                        "currency": currency,
                    },
                )
            )
            response_body = {
                "transaction_id": str(transaction_id),
                "source_account_code": source.code,
                "destination_account_code": destination.code,
                "amount_minor": amount,
                "currency": currency,
            }
            await _complete_record(
                session,
                idempotency_key=idempotency_key,
                lease_token=lease_token,
                status_code=201,
                response_body=response_body,
            )

    return TransferOutcome(status_code=201, response_body=response_body)


async def create_transfer(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    idempotency_key: str,
    source_account_code: str,
    destination_account_code: str,
    amount_minor: int,
    currency: str,
    description: str,
    correlation_id: str,
) -> TransferOutcome:
    """Post a transfer once, replay completed HTTP results, and recover stale leases."""
    payload = transfer_request_payload(
        source_account_code=source_account_code,
        destination_account_code=destination_account_code,
        amount_minor=amount_minor,
        currency=currency,
        description=description,
    )
    request_hash = request_fingerprint(payload)
    claim = await _claim_idempotency_key(
        session_factory,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
    )
    if claim.outcome is not None:
        return claim.outcome
    if claim.lease_token is None:
        raise RuntimeError("Idempotency claim returned neither a lease nor a response.")

    try:
        return await _post_claimed_transfer(
            session_factory,
            idempotency_key=idempotency_key,
            lease_token=claim.lease_token,
            request_hash=request_hash,
            source_account_code=source_account_code,
            destination_account_code=destination_account_code,
            amount_minor=amount_minor,
            currency=currency,
            description=description,
            correlation_id=correlation_id,
        )
    except (InvalidTransfer, UnknownAccount, InsufficientFunds) as exc:
        return await _store_rejected_transfer(
            session_factory,
            idempotency_key=idempotency_key,
            lease_token=claim.lease_token,
            detail=str(exc),
        )

