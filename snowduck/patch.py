import atexit
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from typing import Any
from unittest.mock import patch as mock_patch

from .ai import AIFunctions, check_storage
from .connector import Connector

_patch_ctx: Any = None


def write_pandas(
    conn: Any,
    df: Any,
    table_name: str,
    database: str | None = None,
    schema: str | None = None,
    *,
    auto_create_table: bool = False,
    overwrite: bool = False,
    quote_identifiers: bool = True,
    **options: Any,
) -> tuple[bool, int, int, Any]:
    """Load one local Arrow batch by column name on the caller's session."""
    import pyarrow as pa
    from snowflake.connector.errors import ProgrammingError

    from .seeding import _target, registered

    if not all(
        isinstance(value, bool)
        for value in (auto_create_table, overwrite, quote_identifiers)
    ):
        raise TypeError(
            "auto_create_table, overwrite and quote_identifiers must be booleans"
        )
    if database == "" or schema == "":
        raise ValueError("Database and schema names cannot be empty")
    if database is not None and not schema:
        raise ProgrammingError(
            msg="Specify schema when passing database", errno=1003, sqlstate="42000"
        )
    if options:
        raise ProgrammingError(
            msg=f"Unsupported local write_pandas options: {', '.join(sorted(options))}",
            errno=2,
            sqlstate="0A000",
        )
    parts = [
        part for part in (database or conn.database, schema or conn.schema) if part
    ]
    parts.append(table_name)
    batch = pa.Table.from_pandas(df, preserve_index=False)
    if not quote_identifiers:
        parts = [p.upper() for p in parts]
        batch = batch.rename_columns([c.upper() for c in batch.column_names])
    if len(set(c.upper() for c in batch.column_names)) != len(batch.column_names):
        raise ProgrammingError(
            msg="Duplicate column name after case folding", errno=1003, sqlstate="42000"
        )
    with conn.lock:
        target, temporary = _target(conn, parts)
        with registered(conn, batch) as source, conn.cursor() as cur:
            if auto_create_table:
                kind = "TEMP TABLE" if temporary else "TABLE"
                if overwrite:
                    cur.execute(f"CREATE OR REPLACE {kind} {target} AS {source}")
                    return True, 1, batch.num_rows, []
                cur.execute(f"CREATE {kind} IF NOT EXISTS {target} AS {source} LIMIT 0")
            modifier = " OVERWRITE" if overwrite else ""
            cur.execute(f"INSERT{modifier} INTO {target} BY NAME {source}")
            return True, 1, cur.rowcount, []


@contextmanager
def patch_snowflake(
    db_file: str = ":memory:",
    reset: bool = False,
    *,
    ai_functions: AIFunctions | None = None,
) -> Iterator[Any]:
    """Redirect connector calls and write_pandas for the entire process.

    Sessions share committed data. With reset=True, opening the patch deletes
    the selected database and its managed catalogs. AI callbacks require memory.
    """
    from pathlib import Path

    from .storage import reset_store

    check_storage(db_file, ai_functions)
    if reset and db_file != ":memory:":
        reset_store(Path(db_file))

    connector = Connector(db_file=db_file, ai_functions=ai_functions)
    targets = {
        "snowflake.connector.connect": connector.connect,
        "snowflake.connector.pandas_tools.write_pandas": write_pandas,
    }

    with ExitStack() as stack:
        for target, mock_func in targets.items():
            p = mock_patch(target, side_effect=mock_func)
            stack.enter_context(p)
        try:
            yield
        finally:
            connector.close()


def start_patch_snowflake(db_file: str = ":memory:", reset: bool = False) -> Any:
    """Redirect connector calls until stop_patch_snowflake() or process exit."""
    global _patch_ctx

    if _patch_ctx is not None:
        stop_patch_snowflake()

    manager = patch_snowflake(db_file=db_file, reset=reset)
    manager.__enter__()
    _patch_ctx = manager
    atexit.register(stop_patch_snowflake)


def stop_patch_snowflake() -> None:
    """Stop the Snowflake patching context."""
    global _patch_ctx
    if _patch_ctx:
        _patch_ctx.__exit__(None, None, None)
        _patch_ctx = None
        atexit.unregister(stop_patch_snowflake)
