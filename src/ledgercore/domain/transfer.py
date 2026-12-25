"""Transfer input rules and exact minor-unit amount validation."""

from dataclasses import dataclass
from uuid import UUID

from ledgercore.domain.errors import InvalidTransfer
from ledgercore.domain.journal import MAX_AMOUNT_MINOR, Direction


@dataclass(frozen=True, slots=True)
class TransferAccount:
    id: UUID
    currency: str
    normal_balance: Direction
    is_active: bool = True


def validate_amount_minor(amount_minor: object) -> int:
    """Accept only positive signed-64-bit integer minor units; never coerce money."""
    if type(amount_minor) is not int:
        raise InvalidTransfer(
            "amount_minor must be an integer; floating-point amounts are rejected."
        )
    if amount_minor <= 0:
        raise InvalidTransfer("amount_minor must be greater than zero.")
    if amount_minor > MAX_AMOUNT_MINOR:
        raise InvalidTransfer("amount_minor exceeds the supported integer range.")
    return amount_minor


def validate_transfer_accounts(
    source: TransferAccount,
    destination: TransferAccount,
    *,
    currency: str,
    amount_minor: object,
) -> int:
    """Validate account availability, compatible natural sides, and currency."""
    amount = validate_amount_minor(amount_minor)
    if source.id == destination.id:
        raise InvalidTransfer("Source and destination accounts must be different.")
    if not source.is_active or not destination.is_active:
        raise InvalidTransfer("Both transfer accounts must be active.")
    if source.currency != destination.currency or source.currency != currency:
        raise InvalidTransfer("Transfer currency must match both account currencies.")
    if source.normal_balance != destination.normal_balance:
        raise InvalidTransfer("Transfer accounts must have the same normal balance side.")
    return amount

