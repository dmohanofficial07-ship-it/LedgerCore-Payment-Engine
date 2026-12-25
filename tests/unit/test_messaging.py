"""Unit tests for outbox retry timing and transfer event validation."""

from uuid import uuid4

import pytest

from ledgercore.domain.errors import ReconciliationError
from ledgercore.messaging.reconciliation import parse_transfer_event
from ledgercore.messaging.worker import retry_delay_seconds


def test_retry_delay_uses_capped_exponential_backoff() -> None:
    assert retry_delay_seconds(1, base=2, maximum=10) == 2
    assert retry_delay_seconds(2, base=2, maximum=10) == 4
    assert retry_delay_seconds(3, base=2, maximum=10) == 8
    assert retry_delay_seconds(4, base=2, maximum=10) == 10


def test_retry_delay_rejects_invalid_configuration() -> None:
    with pytest.raises(ValueError):
        retry_delay_seconds(0, base=1, maximum=10)
    with pytest.raises(ValueError):
        retry_delay_seconds(1, base=0, maximum=10)


def test_parse_transfer_event_returns_validated_ids_and_amount() -> None:
    event_id = uuid4()
    transaction_id = uuid4()
    event = parse_transfer_event(
        {
            "event_id": str(event_id),
            "event_type": "ledger.transfer.committed.v1",
            "payload": {
                "transaction_id": str(transaction_id),
                "amount_minor": 125,
                "currency": "USD",
                "source_account_code": "cash:source",
                "destination_account_code": "cash:destination",
            },
        }
    )
    assert event.event_id == event_id
    assert event.transaction_id == transaction_id
    assert event.amount_minor == 125


def test_parse_transfer_event_rejects_float_amounts_and_other_event_types() -> None:
    with pytest.raises(ReconciliationError, match="positive integer"):
        parse_transfer_event(
            {
                "event_id": str(uuid4()),
                "event_type": "ledger.transfer.committed.v1",
                "payload": {
                    "transaction_id": str(uuid4()),
                    "amount_minor": 1.5,
                    "currency": "USD",
                    "source_account_code": "cash:source",
                    "destination_account_code": "cash:destination",
                },
            }
        )
    with pytest.raises(ReconciliationError, match="Unsupported event type"):
        parse_transfer_event({"event_id": str(uuid4()), "event_type": "other", "payload": {}})
