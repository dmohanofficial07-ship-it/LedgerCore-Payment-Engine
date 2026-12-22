"""API request and response contracts."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class JournalLineRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_code: str = Field(min_length=1, max_length=64)
    direction: Literal["DR", "CR"]
    amount_minor: int = Field(gt=0, le=9_223_372_036_854_775_807)
    currency: str = Field(min_length=3, max_length=3, pattern="^[A-Z]{3}$")


class CreateJournalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: str = Field(min_length=1, max_length=500)
    entries: list[JournalLineRequest] = Field(min_length=2, max_length=1000)


class CreateJournalResponse(BaseModel):
    transaction_id: UUID
    replayed: bool


class HealthResponse(BaseModel):
    status: Literal["ok", "not_ready"]
    dependencies: dict[str, bool]
    checked_at: datetime

