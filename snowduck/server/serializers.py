"""Driver JSON rows keep native numbers and encode temporal values as epoch units."""

import math
from datetime import datetime, time
from typing import Any

from ..connector import ColumnInfo
from .sql_api.types import format_value


def _cell(value: Any, column: ColumnInfo) -> Any:
    if isinstance(value, (str, int)) or (
        isinstance(value, float) and math.isfinite(value)
    ):
        return value
    if isinstance(value, (datetime, time)):
        formatted = format_value(value)
        assert formatted is not None
        stamp, space, offset = formatted.partition(" ")
        # The driver interprets the fraction at the declared scale.
        if scale := column["scale"]:
            seconds, _, fraction = stamp.partition(".")
            stamp = seconds + "." + fraction.ljust(scale, "0")
        return stamp if column["type"] == "timestamp_ltz" else stamp + space + offset
    return format_value(value)


def serialize_rowset(
    rows: list[tuple[Any, ...]], rowtype: list[ColumnInfo]
) -> list[list[Any]]:
    return [
        [_cell(value, col) for value, col in zip(row, rowtype, strict=True)]
        for row in rows
    ]
