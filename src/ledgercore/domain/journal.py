"""Pure journal validation, independent of persistence."""

from collections import defaultdict
from dataclasses import dataclass
from enum import StrEnum

from ledgercore.domain.errors import UnbalancedJournal

MAX_AMOUNT_MINOR = 9_223_372_036_854_775_807


class Direction(StrEnum):
    DEBIT = "DR"
    CREDIT = "CR"


@dataclass(frozen=True, slots=True)
class JournalLine:
    account_code: str
    direction: Direction
    amount_minor: int
    currency: str


def validate_balanced(lines: list[JournalLine]) -> None:
    """Require positive lines and equal debit/credit totals in each currency."""
    if len(lines) < 2:
        raise UnbalancedJournal("A journal must contain at least two lines.")

    totals: dict[str, dict[Direction, int]] = defaultdict(lambda: defaultdict(int))
    for line in lines:
        if type(line.amount_minor) is not int:
            raise UnbalancedJournal(
                "Journal line amounts must be integer minor units, never floats."
            )
        if line.amount_minor <= 0:
            raise UnbalancedJournal("Journal line amounts must be positive minor units.")
        if line.amount_minor > MAX_AMOUNT_MINOR:
            raise UnbalancedJournal("Journal line amount exceeds the supported integer range.")
        totals[line.currency][line.direction] += line.amount_minor

    if any(amounts[Direction.DEBIT] != amounts[Direction.CREDIT] for amounts in totals.values()):
        raise UnbalancedJournal("Journal debits and credits must balance for each currency.")

