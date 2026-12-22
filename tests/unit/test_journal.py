"""Pure journal domain tests."""

import pytest

from ledgercore.domain.errors import UnbalancedJournal
from ledgercore.domain.journal import Direction, JournalLine, validate_balanced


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

