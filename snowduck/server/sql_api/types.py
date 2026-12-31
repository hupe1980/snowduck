"""Wire values for the SQL API and positional connector bindings."""

import json
import math
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation
from typing import Any


def bindings(data: Any) -> tuple[Any, ...] | None:
    if not isinstance(data, dict) or set(data) != {
        str(i + 1) for i in range(len(data))
    }:
        raise ValueError("Bindings must use contiguous positions starting at 1")
    return tuple(_convert(data[str(i + 1)]) for i in range(len(data))) or None


def _convert(item: Any) -> Any:
    if not isinstance(item, dict) or "value" not in item:
        raise ValueError("Each binding needs a type and value")
    kind = str(item.get("type", "")).upper()
    value = item["value"]
    if isinstance(value, (list, dict)):
        raise ValueError("Only scalar binds are supported")
    if value is None:
        return None
    if kind in {"FIXED", "INTEGER", "BIGINT"}:
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            raise ValueError("Invalid numeric binding") from None
        if (
            not number.is_finite()
            or number.adjusted() >= 38
            or int(number.as_tuple().exponent) < -38
        ):
            raise ValueError("Numeric binding is out of range")
        return int(number) if number == number.to_integral_value() else number
    if kind in {"REAL", "FLOAT", "DOUBLE"}:
        real = float(value)
        if math.isfinite(real):
            return real
    if kind == "BOOLEAN":
        flag = str(value).lower()
        if flag in {"true", "1", "false", "0"}:
            return flag in {"true", "1"}
    if kind in {"TEXT", "VARCHAR", "STRING"}:
        return str(value)
    if kind == "BINARY":
        return bytes.fromhex(str(value))
    raise ValueError("Unsupported binding type or invalid value")


def format_value(value: Any, nullable: bool = True) -> str | None:
    if value is None:
        return None if nullable else "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        offset = value.utcoffset()
        utc = (
            value.astimezone(timezone.utc).replace(tzinfo=None)
            if offset is not None
            else value
        )
        diff = utc - datetime(1970, 1, 1)
        stamp = str(
            Decimal(diff.days * 86400 + diff.seconds)
            + Decimal(diff.microseconds) / 1000000
        )
        return (
            stamp
            if offset is None
            else f"{stamp} {1440 + int(offset.total_seconds() // 60)}"
        )
    if isinstance(value, date):
        return str((value - date(1970, 1, 1)).days)
    if isinstance(value, time):
        return str(
            Decimal(value.hour * 3600 + value.minute * 60 + value.second)
            + Decimal(value.microsecond) / 1000000
        )
    if isinstance(value, bytes):
        return value.hex().upper()
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str)
    return str(value)
