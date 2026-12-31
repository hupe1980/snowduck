from __future__ import annotations

from typing import Any, cast

import pyarrow as pa
import pyarrow.compute as pc

from ..connector import ColumnInfo
from .sql_api.types import format_value


def to_sf_schema(schema: pa.Schema, rowtype: list[ColumnInfo]) -> pa.Schema:
    """
    Convert a PyArrow schema to a Snowflake-compatible schema.

    Args:
        schema (pa.Schema): The PyArrow schema.
        rowtype (list[ColumnInfo]): Column metadata information.

    Returns:
        pa.Schema: A Snowflake-compatible schema.

    Raises:
        ValueError: If schema and rowtype lengths do not match.
    """
    if len(schema) != len(rowtype):
        raise ValueError(
            f"Schema and rowtype must have the same length: {len(schema)=}, {len(rowtype)=}"
        )

    def sf_field(field: pa.Field[Any], column: ColumnInfo) -> pa.Field[Any]:
        """
        Convert a PyArrow field to a Snowflake-compatible field.

        Args:
            field (pa.Field): The PyArrow field.
            column (ColumnInfo): Column metadata.

        Returns:
            pa.Field: A transformed Snowflake-compatible field.
        """
        if column["type"] in ("text", "array", "object", "variant"):
            field = field.with_type(pa.string())
        elif isinstance(field.type, pa.TimestampType):
            fields = [
                pa.field("epoch", pa.int64(), nullable=False),
                pa.field("fraction", pa.int32(), nullable=False),
            ]
            if field.type.tz and column["type"] != "timestamp_ltz":
                fields.append(pa.field("timezone", pa.int32(), nullable=False))
            field = field.with_type(pa.struct(fields))
        elif pa.types.is_time(field.type):
            field = field.with_type(pa.int64())
        elif pa.types.is_uint64(field.type):
            field = field.with_type(pa.int64())

        return field.with_metadata(
            {
                "logicalType": column["type"].upper(),
                "precision": str(column["precision"] or 38),
                "scale": str(column["scale"] or 0),
                "charLength": str(column["length"] or 0),
            }
        )

    return pa.schema([sf_field(schema.field(i), c) for i, c in enumerate(rowtype)])


def to_ipc(table: pa.Table) -> pa.Buffer:
    """Write one stream with a schema even for an empty result."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)

    return sink.getvalue()


def to_sf(table: pa.Table, rowtype: list[ColumnInfo]) -> pa.Table:
    """
    Convert a PyArrow table to a Snowflake-compatible format.

    Args:
        table (pa.Table): The input table.
        rowtype (list[ColumnInfo]): Column metadata information.

    Returns:
        pa.Table: A transformed Snowflake-compatible table.
    """

    def to_sf_col(
        col: pa.ChunkedArray[Any], column: ColumnInfo
    ) -> pa.Array[Any] | pa.ChunkedArray[Any]:
        """
        Transform a PyArrow column to Snowflake-compatible format.

        Args:
            col (pa.ChunkedArray): The input column.

        Returns:
            pa.Array | pa.ChunkedArray: The transformed column.
        """
        if column["type"] == "array" and pa.types.is_list(col.type):
            return pa.array(
                [format_value(x) for x in col.to_pylist()], type=pa.string()
            )
        if column["type"] == "text" and col.null_count == len(col):
            return pa.nulls(len(col), pa.string())
        if pa.types.is_timestamp(col.type):
            if column["type"] == "timestamp_ltz":
                col = col.cast(pa.timestamp(col.type.unit))
            return timestamp_to_sf_struct(col)
        if pa.types.is_time(col.type):
            # Convert to nanoseconds
            return cast(
                "pa.Array[Any] | pa.ChunkedArray[Any]",
                col.cast(pa.time64("ns")).cast(pa.int64()),
            )
        return col

    return pa.Table.from_arrays(
        [
            to_sf_col(col, info)
            for col, info in zip(table.columns, rowtype, strict=True)
        ],
        schema=to_sf_schema(table.schema, rowtype),
    )


def timestamp_to_sf_struct(ts: pa.Array[Any] | pa.ChunkedArray[Any]) -> pa.Array[Any]:
    """
    Convert a timestamp column into a Snowflake-compatible struct.

    Args:
        ts (pa.Array | pa.ChunkedArray): The timestamp column.

    Returns:
        pa.Array: The transformed timestamp column.

    Raises:
        ValueError: If the input column is not of type Timestamp.
    """
    if isinstance(ts, pa.ChunkedArray):
        ts = ts.combine_chunks()

    if not isinstance(ts.type, pa.TimestampType):
        raise ValueError(f"Expected TimestampArray, got {type(ts)}")

    # The isinstance check above establishes this, but the stubs can't narrow it.
    ts = cast("pa.TimestampArray", ts)

    units = {"s": 1, "ms": 1000, "us": 1000000, "ns": 1000000000}[ts.type.unit]
    ticks = ts.cast(pa.int64())
    unit = pa.scalar(units, pa.int64())
    seconds = pc.divide(ticks, unit)
    remainder = pc.subtract(ticks, pc.multiply(seconds, unit))
    # Arrow integer division truncates toward zero. The wire epoch is a floor.
    negative = pc.less(remainder, pa.scalar(0, pa.int64()))
    epoch = pc.if_else(
        negative, pc.subtract(seconds, pa.scalar(1, pa.int64())), seconds
    )
    fraction = pc.multiply(
        pc.if_else(negative, pc.add(remainder, unit), remainder),
        pa.scalar(1000000000 // units, pa.int64()),
    ).cast(pa.int32())
    fields = [
        pa.field("epoch", pa.int64(), nullable=False),
        pa.field("fraction", pa.int32(), nullable=False),
    ]
    arrays = [epoch, fraction]
    if ts.type.tz:
        fields.append(pa.field("timezone", pa.int32(), nullable=False))
        # Snowflake encodes UTC offset minutes plus 1440. One result can
        # contain both sides of a daylight-saving transition.
        zone = ts.type.tz
        if zone.startswith(("+", "-")):
            # Arrow's timezone database has no entries for fixed UTC offsets.
            offset = (int(zone[1:3]) * 60 + int(zone[4:])) * (
                -1 if zone[0] == "-" else 1
            )
            arrays.append(pa.repeat(pa.scalar(1440 + offset, pa.int32()), len(ts)))
        else:
            local = pc.local_timestamp(ts).cast(pa.int64())
            minutes = pc.divide(
                pc.subtract(local, ticks), pa.scalar(60 * units, pa.int64())
            )
            arrays.append(pc.add(minutes, pa.scalar(1440, pa.int64())).cast(pa.int32()))
    return pa.StructArray.from_arrays(arrays, fields=fields, mask=ts.is_null())
