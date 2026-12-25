"""API request and response contracts."""

from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from ledgercore.domain.transfer import MAX_AMOUNT_MINOR


class JournalLineRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_code: str = Field(min_length=1, max_length=64)
    direction: Literal["DR", "CR"]
    amount_minor: int = Field(strict=True, gt=0, le=MAX_AMOUNT_MINOR)
    currency: str = Field(min_length=3, max_length=3, pattern="^[A-Z]{3}$")


class CreateJournalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: str = Field(min_length=1, max_length=500)
    entries: list[JournalLineRequest] = Field(min_length=2, max_length=1000)


class CreateJournalResponse(BaseModel):
    transaction_id: UUID
    replayed: bool


class CreateTransferRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_account_code: str = Field(min_length=1, max_length=64)
    destination_account_code: str = Field(min_length=1, max_length=64)
    amount_minor: int = Field(strict=True, gt=0, le=MAX_AMOUNT_MINOR)
    currency: str = Field(min_length=3, max_length=3, pattern="^[A-Z]{3}$")
    description: str = Field(min_length=1, max_length=500)


class CreateTransferResponse(BaseModel):
    transaction_id: UUID
    source_account_code: str
    destination_account_code: str
    amount_minor: int
    currency: str


class HealthResponse(BaseModel):
    status: Literal["ok", "not_ready"]
    dependencies: dict[str, bool]
    checked_at: datetime


class AccountBalanceResponse(BaseModel):
    account_id: UUID
    account_code: str
    currency: str
    balance_minor: int


class SettlementBatchResponse(BaseModel):
    batch_date: date
    currency: str
    transfer_count: int
    gross_minor: int
    status: Literal["reconciled"]
    reconciled_at: datetime | None


class DailyReconciliationResponse(BaseModel):
    date: date
    batches: list[SettlementBatchResponse]

