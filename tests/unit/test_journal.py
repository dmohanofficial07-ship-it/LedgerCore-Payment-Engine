"""Pure journal domain tests."""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from ledgercore.api.schemas import CreateTransferRequest
from ledgercore.domain.errors import InvalidTransfer, UnbalancedJournal
from ledgercore.domain.journal import Direction, JournalLine, validate_balanced
from ledgercore.domain.transfer import (
    TransferAccount,
    validate_amount_minor,
    validate_transfer_accounts,
)


def test_balanced_journal_accepts_equal_minor_units() -> None:
    validate_balanced(
        [
            JournalLine("cash", Direction.DEBIT, 1250, "USD"),
            JournalLine("payable", Direction.CREDIT, 1250, "USD"),
        ]
    )


def test_journal_must_balance_each_currency() -> None:
    with pytest.raises(UnbalancedJournal):
        validate_balanced(
            [
                JournalLine("usd-cash", Direction.DEBIT, 100, "USD"),
                JournalLine("eur-payable", Direction.CREDIT, 100, "EUR"),
            ]
        )


def test_journal_requires_at_least_two_lines() -> None:
    with pytest.raises(UnbalancedJournal):
        validate_balanced([JournalLine("cash", Direction.DEBIT, 100, "USD")])


@pytest.mark.parametrize("amount", [0, -1])
def test_transfer_rejects_zero_or_negative_minor_units(amount: int) -> None:
    with pytest.raises(InvalidTransfer, match="greater than zero"):
        validate_amount_minor(amount)


@pytest.mark.parametrize("amount", [1.5, True])
def test_transfer_rejects_non_integer_minor_units(amount: object) -> None:
    with pytest.raises(InvalidTransfer, match="must be an integer"):
        validate_amount_minor(amount)


def test_transfer_rejects_currency_mismatch() -> None:
    source = TransferAccount(uuid4(), "USD", Direction.DEBIT)
    destination = TransferAccount(uuid4(), "EUR", Direction.DEBIT)
    with pytest.raises(InvalidTransfer, match="currency must match"):
        validate_transfer_accounts(
            source,
            destination,
            currency="USD",
            amount_minor=100,
        )


def test_transfer_request_rejects_float_minor_units() -> None:
    with pytest.raises(ValidationError):
        CreateTransferRequest.model_validate(
            {
                "source_account_code": "cash-a",
                "destination_account_code": "cash-b",
                "amount_minor": 1.0,
                "currency": "USD",
                "description": "transfer",
            }
        )
