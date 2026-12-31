import threading
from collections.abc import Iterator
from contextlib import contextmanager
from types import TracebackType
from typing import Any, Iterable, Self
from uuid import uuid4

import duckdb
import snowflake.connector
from duckdb import DuckDBPyConnection
from snowflake.connector.cursor import DictCursor, SnowflakeCursor

from ..dialect.preprocess.dates import validate_zone
from ..info_schema import InfoSchemaManager
from .cursor import Cursor, _parse_snowflake

SESSION_SETTINGS = frozenset(
    {"AUTOCOMMIT", "WEEK_START", "WEEK_OF_YEAR_POLICY", "TIMEZONE", "QUERY_TAG"}
)


class Connection:
    def __init__(
        self,
        duck_conn: DuckDBPyConnection,
        info_schema_manager: InfoSchemaManager,
        database: str | None = None,
        schema: str | None = None,
        role: str | None = None,
        warehouse: str | None = None,
        owns_duck_conn: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        self._duck_conn = duck_conn
        self._info_schema_manager = info_schema_manager
        # Translation can run nested catalog queries on the same session.
        self._lock = threading.RLock()
        self._is_closed = False
        self._owner: Any = None
        self.session_id = uuid4().int >> 65
        self.transaction_id: int | None = None
        self.rollback_only = False
        self.query_ids: list[str] = []
        self.temporary: dict[str, tuple[str, str]] = {}
        self.initial_temporary: dict[str, tuple[str, str]] = {}
        self._owns_duck_conn = owns_duck_conn
        self._database: str | None = None
        self._schema: str | None = None
        self._role: str | None = None
        self._warehouse: str | None = None
        self._session_variables: dict[str, Any] = {}
        # Session parameters (ALTER SESSION SET <param> = <value>), keyed upper
        # case. SHOW PARAMETERS reads these back, which is how dbt saves and
        # restores query_tag around a materialization.
        self._session_parameters: dict[str, str] = {}
        self._default_timezone: str = kwargs.get("default_timezone", "UTC")
        if self._default_timezone != "UTC":
            self._session_parameters["TIMEZONE"] = self._default_timezone

        parameters = kwargs.get("session_parameters")
        if parameters is not None and not isinstance(parameters, dict):
            raise ValueError("session_parameters must be a mapping")
        settings: dict[str, str | None] = {
            str(k).upper(): str(v)
            for k, v in (parameters or {}).items()
            if str(k).upper() in SESSION_SETTINGS
        }
        mode = kwargs.get("autocommit")
        if mode is not None:
            if not isinstance(mode, bool):
                raise ValueError("autocommit must be True, False or None")
            settings["AUTOCOMMIT"] = str(mode)
        if kwargs.get("timezone") is not None:
            settings["TIMEZONE"] = str(kwargs["timezone"])
        self.apply_settings(settings)

        self.use_role(role or "SYSADMIN")
        self.use_warehouse(warehouse or "DEFAULT_WAREHOUSE")
        if database:
            self._database = database.upper()
            self._schema = (schema or "PUBLIC").upper()
            if self._schema == "INFORMATION_SCHEMA":
                self._schema = info_schema_manager.info_schema_name
            info_schema_manager.create_database_information_schema(
                database=self._database, schema=self._schema
            )
        elif schema:
            self.use_schema(schema)

        self._paramstyle = kwargs.get("paramstyle", snowflake.connector.paramstyle)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            if (
                not self._is_closed
                and not self.autocommit_enabled
                and self.in_transaction
            ):
                if exc_type is None:
                    self.commit()
                else:
                    self.rollback()
        finally:
            self.close()

    @property
    def autocommit_enabled(self) -> bool:
        return self._session_parameters.get("AUTOCOMMIT", "true") == "true"

    def autocommit(self, mode: bool) -> None:
        if not isinstance(mode, bool):
            raise snowflake.connector.errors.ProgrammingError(
                msg="autocommit requires True or False", errno=251005
            )
        self.cursor().execute(f"ALTER SESSION SET AUTOCOMMIT={mode}")

    def record_begin(self) -> None:
        self.transaction_id = uuid4().int >> 65
        self.initial_temporary = self.temporary.copy()

    def begin_write(self) -> None:
        if not self.autocommit_enabled and not self.in_transaction:
            self._duck_conn.begin()
            self.record_begin()

    def check_commit(self) -> None:
        # DuckDB accepts COMMIT on an aborted transaction as a silent rollback.
        if self.in_transaction:
            try:
                self._duck_conn.execute("SELECT 1")
            except duckdb.TransactionException:
                raise snowflake.connector.errors.ProgrammingError(
                    msg="Transaction aborted. Issue ROLLBACK before continuing.",
                    errno=1003,
                    sqlstate="25P02",
                ) from None

    @property
    def lock(self) -> "threading.RLock":
        """Guards the session's DuckDB connection against concurrent use."""
        return self._lock

    @property
    def last_query_id(self) -> str | None:
        """Id of the most recent statement run on this session."""
        return self.query_ids[-1] if self.query_ids else None

    @last_query_id.setter
    def last_query_id(self, value: str | None) -> None:
        if value is not None:
            self.query_ids.append(value)

    @property
    def in_transaction(self) -> bool:
        return self.transaction_id is not None

    def cursor(self, cursor_class: type[SnowflakeCursor] = SnowflakeCursor) -> Cursor:
        """
        Returns a new Cursor object for executing queries.
        """
        if self._is_closed:
            raise snowflake.connector.errors.DatabaseError(
                "250002 (08003): Connection is closed"
            )

        return Cursor(
            sf_conn=self,
            duck_conn=self._duck_conn,
            info_schema_manager=self._info_schema_manager,
            # DictCursor is a subclass, so identity would narrow away under
            # the declared type; issubclass also covers a user subclass of it.
            use_dict_result=issubclass(cursor_class, DictCursor),
        )

    def execute_string(
        self,
        sql_text: str,
        remove_comments: bool = False,
        return_cursors: bool = True,
        cursor_class: type[SnowflakeCursor] = SnowflakeCursor,
        **kwargs: dict[str, Any],
    ) -> Iterable[Cursor]:
        """
        Executes a string of SQL statements, optionally removing comments.
        Returns an iterable of Cursor objects if return_cursors is True.
        """
        statements = _parse_snowflake(sql_text)
        cursors = [
            self.cursor(cursor_class).execute(stmt.sql(dialect="snowflake"))
            for stmt in statements
        ]

        return cursors if return_cursors else []

    def get_column_metadata(self, table: str) -> list[dict[str, Any]]:
        """Return column metadata for a table based on the info schema."""
        if not self._database or not self._schema:
            return []
        return self._info_schema_manager.get_table_columns(
            database=self._database,
            schema=self._schema,
            table=table,
        )

    @contextmanager
    def atomic(self) -> Iterator[None]:
        """Join a caller transaction or own the complete unit of work."""
        with self.lock:
            if self.in_transaction:
                # A non-aborting binder error can follow a successful DELETE
                # or RENAME. The outer transaction owns the only rollback.
                try:
                    yield
                except BaseException:
                    self.rollback_only = True
                    raise
                return
            self._duck_conn.begin()
            try:
                yield
                self._duck_conn.commit()
            except BaseException:
                try:
                    self._duck_conn.rollback()
                except Exception:
                    pass  # Commit may already have rolled back the transaction.
                raise

    def commit(self) -> None:
        self.cursor().execute("COMMIT")

    def rollback(self) -> None:
        self.cursor().execute("ROLLBACK")

    def close(self) -> None:
        with self.lock:
            if self._is_closed:
                return
            self._is_closed = True
            self.transaction_id = None
            if self._owns_duck_conn:
                self._duck_conn.close()
            if self._owner is not None:
                self._owner.close()

    def is_closed(self) -> bool:
        return self._is_closed

    @property
    def database(self) -> str | None:
        return self._database

    def use_database(self, database: str) -> None:
        """Sets the current database."""
        self._database = database.upper() if database else None
        if self._database:
            self._schema = "PUBLIC"
            self._info_schema_manager.create_database_information_schema(
                database=self._database,
                schema=self._schema,
            )
        self._set_duckdb_schema()

    @property
    def schema(self) -> str | None:
        return (
            "INFORMATION_SCHEMA"
            if self._schema == self._info_schema_manager.info_schema_name
            else self._schema
        )

    def use_schema(self, schema: str) -> None:
        """Sets the current schema."""
        previous = self._schema
        self._schema = (
            self._info_schema_manager.info_schema_name
            if schema.upper() == "INFORMATION_SCHEMA"
            else schema.upper()
        )
        try:
            self._set_duckdb_schema()
        except Exception:
            self._schema = previous
            raise

    @property
    def role(self) -> str | None:
        return self._role

    def use_role(self, role: str | None) -> None:
        """Sets the current role."""
        self._role = role.upper() if role else None

    @property
    def warehouse(self) -> str | None:
        return self._warehouse

    def use_warehouse(self, warehouse: str | None) -> None:
        """Sets the current warehouse."""
        self._warehouse = warehouse.upper() if warehouse else None

    def _set_duckdb_schema(self) -> None:
        if not self._database:
            return
        schema = self._schema or "MAIN"
        if not schema.isidentifier():
            raise ValueError(f"Invalid schema name: {schema}")
        self._duck_conn.execute("SET schema = ?", [f"{self._database}.{schema}"])

    @property
    def session_parameters(self) -> dict[str, str]:
        """Session parameters set with ALTER SESSION, keyed upper case."""
        return self._session_parameters

    @property
    def timezone(self) -> str:
        return self._session_parameters.get("TIMEZONE", self._default_timezone)

    def apply_settings(self, changes: dict[str, str | None]) -> None:
        """Validate the whole request before crossing a transaction boundary."""
        for name, value in changes.items():
            if value is None:
                continue
            if name in ("WEEK_START", "WEEK_OF_YEAR_POLICY"):
                limit = 7 if name == "WEEK_START" else 1
                if len(value) != 1 or not "0" <= value <= str(limit):
                    raise ValueError(f"{name} must be an integer from 0 to {limit}")
            if name == "AUTOCOMMIT":
                if value.lower() not in ("true", "false"):
                    raise ValueError("AUTOCOMMIT requires TRUE or FALSE")
                changes[name] = value.lower()

        if "TIMEZONE" in changes:
            zone = changes["TIMEZONE"]
            if zone is None:
                zone = self._default_timezone
            validate_zone(zone)
            if "AUTOCOMMIT" in changes:
                self.check_commit()
            self._duck_conn.execute("SET TimeZone = ?", [zone])
            if zone != "UTC" or self._default_timezone != "UTC":
                changes["TIMEZONE"] = zone
        if "AUTOCOMMIT" in changes and self.in_transaction:
            self.commit()
        for name, value in changes.items():
            if value is None:
                self._session_parameters.pop(name, None)
            else:
                self._session_parameters[name] = value

    @property
    def paramstyle(self) -> str:
        """
        Returns the parameter style used by the connection.
        """
        return str(self._paramstyle)
