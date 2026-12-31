"""One DuckDB instance, with an independent transaction per client."""

from __future__ import annotations

import threading
from contextlib import AbstractContextManager
from pathlib import Path
from types import TracebackType
from typing import Any

import duckdb

from ..ai import AIFunctions, check_storage, register_ai
from ..helper import sql_literal
from ..info_schema import InfoSchemaManager
from ..macros import register_macros
from .connection import Connection


class Connector(AbstractContextManager["Connector"]):
    """Own a local database shared by connections created with connect()."""

    def __init__(
        self,
        timezone: str = "UTC",
        db_file: str = ":memory:",
        *,
        ai_functions: AIFunctions | None = None,
    ):
        check_storage(db_file, ai_functions)
        self._lock = threading.RLock()
        self._closed = False
        storage = str(Path(db_file).absolute()) if db_file != ":memory:" else db_file
        self._duck_conn = duckdb.connect(storage)
        try:
            self._duck_conn.execute(f"SET TimeZone = {sql_literal(timezone)}")
            register_macros(self._duck_conn)
            if ai_functions:
                register_ai(self._duck_conn, ai_functions)
            self._info_schema_manager = InfoSchemaManager(
                self._duck_conn, storage=storage
            )
            self._timezone = timezone
        except BaseException:
            self._duck_conn.close()
            raise

    def connect(
        self, database: str | None = None, schema: str | None = None, **kwargs: Any
    ) -> Connection:
        with self._lock:
            if self._closed:
                raise RuntimeError("Connector is closed")
            session = self._duck_conn.cursor()
            try:
                session.execute(f"SET TimeZone = {sql_literal(self._timezone)}")
                return Connection(
                    session,
                    self._info_schema_manager.for_session(session),
                    database=database,
                    schema=schema,
                    default_timezone=self._timezone,
                    owns_duck_conn=True,
                    **kwargs,
                )
            except BaseException:
                session.close()
                raise

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._duck_conn.close()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


def connect(
    db_file: str = ":memory:",
    *,
    ai_functions: AIFunctions | None = None,
    database: str | None = None,
    schema: str | None = None,
    **kwargs: Any,
) -> Connection:
    """Open one local session without changing the Snowflake connector."""
    engine = Connector(db_file=db_file, ai_functions=ai_functions)
    try:
        conn = engine.connect(database, schema, **kwargs)
    except BaseException:
        engine.close()
        raise
    conn._owner = engine
    return conn
