"""Stable request fingerprints used to detect unsafe key reuse."""

import hashlib
import json
from collections.abc import Mapping
from decimal import Decimal
from typing import Any


def _decimal_text(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("Non-finite Decimal values cannot be fingerprinted.")
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError("Non-finite Decimal values cannot be fingerprinted.")
    significant = list(digits)
    while significant and significant[-1] == 0:
        significant.pop()
        exponent += 1
    if not significant:
        return "0"

    coefficient = "".join(str(digit) for digit in significant)
    point = len(coefficient) + exponent
    if point <= 0:
        result = f"0.{'0' * -point}{coefficient}"
    elif point >= len(coefficient):
        result = f"{coefficient}{'0' * (point - len(coefficient))}"
    else:
        result = f"{coefficient[:point]}.{coefficient[point:]}"
    return f"-{result}" if sign else result


def _canonical_value(value: Any) -> Any:
    if isinstance(value, float):
        raise TypeError("Float values are not allowed in canonical request bodies.")
    if isinstance(value, Decimal):
        return {"$decimal": _decimal_text(value)}
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("Canonical request object keys must be strings.")
        return {key: _canonical_value(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_canonical_value(item) for item in value]
    if value is None or isinstance(value, (bool, int, str)):
        return value
    raise TypeError(f"Unsupported canonical request value: {type(value).__name__}.")


def request_fingerprint(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(
        _canonical_value(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

