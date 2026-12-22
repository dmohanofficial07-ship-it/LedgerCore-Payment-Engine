"""Domain exceptions surfaced by the API layer."""


class DomainError(Exception):
    """Base class for expected domain rejections."""


class UnbalancedJournal(DomainError):
    """Journal debits and credits do not balance by currency."""


class UnknownAccount(DomainError):
    """A referenced ledger account does not exist or is unavailable."""


class IdempotencyConflict(DomainError):
    """An idempotency key was reused for a different request body."""

