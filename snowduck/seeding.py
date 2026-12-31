"""Load local fixtures in one typed batch."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

import pyarrow as pa

from .connector.connection import Connection


def quote_identifier(name: str) -> str:
    if not name or "\0" in name:
        raise ValueError("Expected a non-empty identifier")
    return '"' + name.replace('"', '""') + '"'


def _prepare_fixture(batch: pa.Table) -> tuple[pa.Table, str]:
    """Project nested Arrow fields as JSON before DuckDB can infer native lists."""
    fields = []
    has_casts = False
    for i, field in enumerate(batch.schema):
        name = quote_identifier(field.name)
        dtype = field.type
        logical = None
        if pa.types.is_timestamp(dtype):
            try:
                converted = batch.column(i).cast(
                    pa.timestamp("us", tz=dtype.tz), safe=True
                )
            except pa.ArrowInvalid as exc:
                raise ValueError(
                    f"{field.name} cannot be represented at microsecond precision"
                ) from exc
            batch = batch.set_column(
                i, pa.field(field.name, converted.type), converted.chunks
            )
            if dtype.tz:
                logical = "TIMESTAMP_LTZ"
        elif pa.types.is_unsigned_integer(dtype):
            # All uint64 values fit NUMBER(20,0), including those above BIGINT.
            target = pa.decimal128(20, 0) if pa.types.is_uint64(dtype) else pa.int64()
            batch = batch.set_column(
                i, pa.field(field.name, target), batch.column(i).cast(target).chunks
            )
        elif (
            pa.types.is_list(dtype)
            or pa.types.is_large_list(dtype)
            or pa.types.is_fixed_size_list(dtype)
        ):
            logical = "ARRAY"
        elif pa.types.is_struct(dtype) or pa.types.is_map(dtype):
            if pa.types.is_map(dtype) and not (
                pa.types.is_string(dtype.key_type)
                or pa.types.is_large_string(dtype.key_type)
            ):
                raise ValueError(f"{field.name} requires string object keys")
            logical = "OBJECT"
        has_casts |= logical is not None
        fields.append(f"{name}::{logical} AS {name}" if logical else name)
    return batch, ", ".join(fields) if has_casts else "*"


@contextmanager
def registered(conn: Connection, data: pa.Table) -> Iterator[str]:
    """Keep the replacement scan alive only for the statement that uses it."""
    data, projection = _prepare_fixture(data)
    name = "_fixture_" + uuid4().hex
    with conn.lock:
        # Register and remove the view in the same transaction. Otherwise a
        # rollback can resurrect an old fixture pointing to a Python object.
        conn.begin_write()
        conn._duck_conn.register(name, data)
        try:
            yield f"SELECT {projection} FROM {name}"
        finally:
            conn._duck_conn.unregister(name)


def _target(conn: Connection, parts: list[str]) -> tuple[str, bool]:
    if not 1 <= len(parts) <= 3:
        raise ValueError("Use table, schema.table or database.schema.table")
    name = parts[-1]
    schema = parts[-2] if len(parts) > 1 else conn.schema or ""
    database = parts[-3] if len(parts) > 2 else conn.database or ""
    temporary = conn.temporary.get(name.upper()) == (database.upper(), schema.upper())
    return ".".join(quote_identifier(part) for part in parts), temporary


def seed_table(
    conn: Connection, table_name: str, data: Any, drop_if_exists: bool = True
) -> int:
    """Create a table from a mapping of columns, records, Arrow table or DataFrame.

    Dotted names select a schema or database. Existing tables are replaced
    atomically by default. Pass drop_if_exists=False to fail on a name clash.
    """
    if not isinstance(drop_if_exists, bool):
        raise TypeError("drop_if_exists must be a boolean")
    if isinstance(data, dict):
        batch = pa.table(data)
    elif isinstance(data, list):
        names = dict.fromkeys(key for row in data for key in row)
        batch = pa.table({name: [row.get(name) for row in data] for name in names})
    elif isinstance(data, pa.Table):
        batch = data
    else:
        batch = pa.Table.from_pandas(data, preserve_index=False)
    if not batch.num_rows:
        raise ValueError("Cannot seed table with empty data")
    columns = [name.upper() for name in batch.column_names]
    if len(set(columns)) != len(columns):
        raise ValueError("Duplicate column name after case folding")
    parts = table_name.upper().split(".")
    replace = " OR REPLACE" if drop_if_exists else ""
    with conn.lock:
        target, temporary = _target(conn, parts)
        kind = "TEMP TABLE" if temporary else "TABLE"
        with registered(conn, batch.rename_columns(columns)) as source:
            conn.cursor().execute(f"CREATE{replace} {kind} {target} AS {source}")
    return int(batch.num_rows)
