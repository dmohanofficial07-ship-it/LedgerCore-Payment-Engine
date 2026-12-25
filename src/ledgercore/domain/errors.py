"""Domain exceptions surfaced by the API layer."""


class DomainError(Exception):
    """Base class for expected domain rejections."""


class UnbalancedJournal(DomainError):
    """Journal debits and credits do not balance by currency."""


class UnknownAccount(DomainError):
    """A referenced ledger account does not exist or is unavailable."""


class IdempotencyConflict(DomainError):
    """An idempotency key was reused for a different request body."""


class IdempotencyInProgress(DomainError):
    """A matching request currently owns a live idempotency lease."""


class InvalidTransfer(DomainError):
    """Transfer accounts or amount violate a domain rule."""


class InsufficientFunds(InvalidTransfer):
    """The source account's derived ledger balance cannot fund the transfer."""


class ReconciliationError(Exception):
    """An event cannot be reconciled against its immutable journal transaction."""

