"""Idempotency fingerprint tests."""

from ledgercore.idempotency.fingerprint import request_fingerprint


def test_fingerprint_is_independent_of_mapping_key_order() -> None:
    assert request_fingerprint({"a": 1, "b": 2}) == request_fingerprint({"b": 2, "a": 1})


def test_fingerprint_changes_when_payload_changes() -> None:
    assert request_fingerprint({"amount": 10}) != request_fingerprint({"amount": 11})

