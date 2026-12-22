"""Transactional journal creation and idempotent replay handling."""

from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ledgercore.db.models import Account, JournalEntry, JournalTransaction, OutboxEvent
from ledgercore.domain.errors import IdempotencyConflict, UnknownAccount
from ledgercore.domain.journal import JournalLine, validate_balanced
from ledgercore.idempotency.fingerprint import request_fingerprint


@dataclass(frozen=True, slots=True)
class JournalResult:
    transaction_id: UUID
    replayed: bool


async def create_journal(
    session: AsyncSession,
    *,
    idempotency_key: str,
    description: str,
    correlation_id: str,
    lines: Sequence[JournalLine],
) -> JournalResult:
    """Persist a balanced journal once, with its outbox event in the same commit."""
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
                raise IdempotencyConflict("Idempotency key was already used for a different request.")
            return JournalResult(transaction_id=existing.id, replayed=True)

        codes = {line.account_code for line in normalized_lines}
        accounts = (
            await session.scalars(select(Account).where(Account.code.in_(codes)))
        ).all()
        account_by_code = {account.code: account for account in accounts}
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

