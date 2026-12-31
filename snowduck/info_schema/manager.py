import os
import threading
from copy import copy
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from duckdb import DuckDBPyConnection

from ..helper import load_sql, sql_literal
from ..macros import register_macros
from ..storage import catalog_directory, catalog_files

ACCOUNT_CATALOG_NAME = "_snowduck_account"
INFO_SCHEMA_NAME = "_information_schema"


@dataclass
class _CatalogVersion:
    value: int = 0


class InfoSchemaManager:
    _last_columns: tuple[tuple[int, str, str, str], list[dict[str, Any]]] | None = None

    def invalidate_columns(self) -> None:
        with self.lock:
            self.version.value += 1

    def snapshot_columns(
        self, database: str, schema: str, table: str
    ) -> list[dict[str, Any]]:
        # Per-session, single-entry cache. DDL and transaction boundaries in
        # any session invalidate it. Explicit transactions bypass it.
        key = self.version.value, database.upper(), schema.upper(), table.upper()
        if self._last_columns and self._last_columns[0] == key:
            return self._last_columns[1]
        columns = self.get_table_columns(database=database, schema=schema, table=table)
        self._last_columns = key, columns
        return columns

    def __init__(
        self,
        duck_conn: DuckDBPyConnection,
        account_catalog_name: str = ACCOUNT_CATALOG_NAME,
        info_schema_name: str = INFO_SCHEMA_NAME,
        storage: str = ":memory:",
    ) -> None:
        """Attach local catalogs and expose their metadata through one account."""
        self._duck_conn = duck_conn
        self._account_catalog_name = account_catalog_name
        self._info_schema_name = info_schema_name
        self._storage = storage
        self.lock = threading.RLock()
        self.version = _CatalogVersion()
        self._attach_account_database()
        self._attach_persisted_databases()
        self._create_account_information_schema()
        self._create_session_columns()
        self._refresh_metadata()

    def for_session(self, session: DuckDBPyConnection) -> "InfoSchemaManager":
        """Share catalog configuration and lock, execute on the client's transaction."""
        manager = copy(self)
        manager._duck_conn = session
        manager._last_columns = None
        manager._create_session_columns()
        return manager

    def _create_session_columns(self) -> None:
        # The account view resolves temp.main on the querying connection.
        # DuckDB then rolls back both the shadow and its declarations together.
        self._duck_conn.execute(
            "CREATE TEMP TABLE _snowduck_column_hints AS SELECT * FROM "
            f"{self.account_catalog_name}.{self.info_schema_name}._empty_columns_ext WHERE FALSE"
        )

    def _column_store(self, database: str) -> str:
        if database.upper() == "TEMP":
            return "temp.main._snowduck_column_hints"
        return f"{database}.{self.info_schema_name}._columns_ext"

    def _refresh_metadata(self) -> None:
        """Combine per-database metadata without making a write span two catalogs."""
        account = f"{self.account_catalog_name}.{self.info_schema_name}"
        for name in ("_columns_ext", "_created_schemas"):
            databases = self._duck_conn.execute(
                "SELECT database_name FROM duckdb_tables() WHERE schema_name = ? AND table_name = ? ORDER BY 1",
                [self.info_schema_name, name],
            ).fetchall()
            parts = [f"SELECT * FROM {account}._empty{name}"]
            if name == "_columns_ext":
                parts.append("SELECT * FROM temp.main._snowduck_column_hints")
            for (db,) in databases:
                if db.isidentifier():
                    parts.append(f'SELECT * FROM "{db}".{self.info_schema_name}.{name}')
            self._duck_conn.execute(
                f"CREATE OR REPLACE VIEW {account}.{name} AS "
                + " UNION ALL ".join(parts)
            )

    @property
    def base_catalog_name(self) -> str:
        """The catalog DuckDB gives the connection's own storage.

        In-memory that is `memory`; a file-backed connection gets one named
        after the file, which would otherwise surface as a phantom Snowflake
        database in SHOW DATABASES - present in file mode but not in memory
        mode, for the same session.
        """
        if self._storage == ":memory:":
            return "memory"
        return Path(self._storage).stem

    def database_path(self, database: str) -> str:
        """Named catalogs have a dedicated namespace separate from user files."""
        if not database.isascii() or not database.isidentifier():
            raise ValueError(f"Invalid database name: {database}")
        if self._storage == ":memory:":
            return ":memory:"
        folder = catalog_directory(Path(self._storage))
        folder.mkdir(exist_ok=True)
        path = folder / f"{database.upper()}.duckdb"
        if path.is_symlink():
            raise ValueError("Catalog file must not be a symlink")
        return str(path)

    @property
    def account_catalog_name(self) -> str:
        """
        Returns the name of the account catalog.
        """
        return self._account_catalog_name

    @property
    def info_schema_name(self) -> str:
        """
        Returns the name of the information schema.
        """
        return self._info_schema_name

    def _attach_account_database(self) -> None:
        self._duck_conn.execute(
            f"ATTACH IF NOT EXISTS ':memory:' AS {self.account_catalog_name}"
        )

    def _attach_persisted_databases(self) -> None:
        if self._storage != ":memory:":
            for path in catalog_files(Path(self._storage)):
                self._duck_conn.execute(
                    f'ATTACH IF NOT EXISTS {sql_literal(str(path))} AS "{path.stem}"'
                )

    def _create_account_information_schema(self) -> None:
        """
        Creates the account information schema.
        """
        sql = load_sql(
            self._get_filepath("account_information_schema.sql"),
            account_catalog_name=self.account_catalog_name,
            info_schema_name=self.info_schema_name,
            base_catalog_name=self.base_catalog_name,
        )
        self._execute_sql(sql)

    def has_database(self, database: str) -> bool:
        """
        Checks if a database exists by querying the information schema.
        """
        query = """
            SELECT 1
            FROM information_schema.schemata
            WHERE upper(catalog_name) = upper($database)
        """
        result = self._execute_sql(query, database=database).fetchone()
        return result is not None

    def has_schema(self, database: str, schema: str) -> bool:
        """
        Checks if a schema exists in the specified database.
        """
        query = """
            SELECT 1
            FROM information_schema.schemata
            WHERE upper(catalog_name) = upper($database)
              AND upper(schema_name) = upper($schema)
        """
        result = self._execute_sql(query, database=database, schema=schema).fetchone()
        return result is not None

    def has_table(self, *, database: str, schema: str, table: str) -> bool:
        """Whether a base table of that name exists.

        Views are excluded: the callers that ask (``TRUNCATE TABLE IF EXISTS``)
        are about to issue a table-only operation.
        """
        if not database or not schema or not table:
            return False
        rows = self._execute_sql(
            "SELECT 1 FROM duckdb_tables() WHERE upper(database_name) = upper($database) "
            "AND upper(schema_name) = upper($schema) "
            "AND upper(table_name) = upper($table)",
            database=database,
            schema=schema,
            table=table,
        ).fetchall()
        return bool(rows)

    def has_relation(self, *, database: str, schema: str, name: str) -> bool:
        """Whether a table or a view of that name exists."""
        if not database or not schema or not name:
            return False
        rows = self._execute_sql(
            "SELECT 1 FROM ("
            "  SELECT database_name, schema_name, table_name AS name FROM duckdb_tables()"
            "  UNION ALL"
            "  SELECT database_name, schema_name, view_name FROM duckdb_views()"
            ") WHERE upper(database_name) = upper($database) "
            "AND upper(schema_name) = upper($schema) "
            "AND upper(name) = upper($name)",
            database=database,
            schema=schema,
            name=name,
        ).fetchall()
        return bool(rows)

    def has_registered_schema(self, *, database: str, schema: str) -> bool:
        """Whether a schema was explicitly created (see register_schema)."""
        if not database or not schema:
            return False
        rows = self._execute_sql(
            f"SELECT 1 FROM {database}.{self.info_schema_name}"
            "._created_schemas WHERE database_name = $database "
            "AND schema_name = $schema",
            database=database.upper(),
            schema=schema.upper(),
        ).fetchall()
        return bool(rows)

    def clear_schema(self, *, database: str, schema: str) -> None:
        """Drop every table and view in a schema, leaving the schema itself."""
        if not database or not schema:
            return
        for source, kind in (("duckdb_views()", "VIEW"), ("duckdb_tables()", "TABLE")):
            name_column = "view_name" if kind == "VIEW" else "table_name"
            rows = self._execute_sql(
                f"SELECT {name_column} FROM {source} "
                "WHERE database_name = $database AND schema_name = $schema",
                database=database,
                schema=schema,
            ).fetchall()
            for (name,) in rows:
                self._duck_conn.execute(
                    f'DROP {kind} IF EXISTS {database}.{schema}."{name}" CASCADE'
                )

    def register_schema(self, *, database: str, schema: str) -> None:
        """Record that a schema was explicitly created.

        Only MAIN actually needs this. DuckDB's internal `main` schema exists
        in every attached database and cannot be dropped or renamed, so a
        Snowflake `CREATE SCHEMA db.MAIN` is indistinguishable from DuckDB's
        own plumbing unless the request is recorded.
        """
        if not database or not schema:
            return
        self._execute_sql(
            f"INSERT OR IGNORE INTO {database}."
            f"{self.info_schema_name}._created_schemas "
            "(database_name, schema_name) VALUES ($database, $schema)",
            database=database.upper(),
            schema=schema.upper(),
        )

    def unregister_schema(self, *, database: str, schema: str) -> None:
        """Forget a schema, so a dropped MAIN stops being reported."""
        if not database or not schema:
            return
        self._execute_sql(
            f"DELETE FROM {database}.{self.info_schema_name}"
            "._created_schemas WHERE database_name = $database "
            "AND schema_name = $schema",
            database=database.upper(),
            schema=schema.upper(),
        )

    def create_database_information_schema(
        self, *, database: str, schema: str | None = None
    ) -> None:
        with self.lock:
            self._create_database_information_schema(database=database, schema=schema)

    def _create_database_information_schema(
        self, *, database: str, schema: str | None = None
    ) -> None:
        """
        Creates the database-specific information schema for the specified database.
        """
        if not database:
            raise ValueError("Database name is required")

        if not database.isidentifier():
            raise ValueError(f"Invalid database name: {database}")

        if not self.has_database(database):
            path = self.database_path(database)
            self._execute_sql(f'ATTACH DATABASE {sql_literal(path)} AS "{database}"')

        # Keyed on the info schema rather than on the database: `CREATE DATABASE`
        # attaches the catalog through the normal translation path, so by the
        # time this runs the database already exists and a database-level check
        # would skip the views entirely - leaving every INFORMATION_SCHEMA query
        # against that database failing with "Table _tables does not exist".
        if not self.has_schema(database, self.info_schema_name):
            sql = load_sql(
                self._get_filepath("database_information_schema.sql"),
                account_catalog_name=self.account_catalog_name,
                info_schema_name=self.info_schema_name,
                database=database,
            )
            self._execute_sql(sql)
            # Register Snowflake-compatible macros in the new database
            register_macros(self._duck_conn, database=database)
            self._refresh_metadata()

        if schema:
            if not schema.isidentifier():
                raise ValueError(f"Invalid schema name: {schema}")

            if not self.has_schema(database, schema):
                self._execute_sql(f"CREATE SCHEMA {database}.{schema}")

            self._execute_sql(f"SET SCHEMA='{database}.{schema}'")

    def describe_info_schema_sql(self, view: str) -> str:
        """
        Returns the SQL to describe a specific view in the information schema.
        """
        return load_sql(
            self._get_filepath("describe_info_schema.sql"),
            view=view,
        )

    def describe_table_sql(self, database: str, schema: str, table: str) -> str:
        return load_sql(
            self._get_filepath("describe_table.sql"),
            account_catalog_name=self.account_catalog_name,
            info_schema_name=self.info_schema_name,
            database=database,
            schema=schema,
            table=table,
        )

    def record_columns(
        self,
        *,
        database: str,
        schema: str,
        table: str,
        lengths: dict[str, int | None],
        replace: bool = True,
        types: dict[str, str] | None = None,
        zones: dict[str, str] | None = None,
    ) -> None:
        """Store declarations DuckDB erases. ALTER replaces only named fields."""
        types = types or {}
        zones = zones or {}
        if not database or not schema or not table:
            return

        catalog = self._column_store(database)
        if replace:
            self._execute_sql(
                f"DELETE FROM {catalog} WHERE upper(ext_table_catalog) = upper($database) "
                "AND upper(ext_table_schema) = upper($schema) "
                "AND upper(ext_table_name) = upper($table)",
                database=database,
                schema=schema,
                table=table,
            )
        for column in lengths.keys() | types.keys() | zones.keys():
            length = lengths.get(column)
            if not replace:
                self._execute_sql(
                    f"DELETE FROM {catalog} "
                    "WHERE upper(ext_table_catalog) = upper($database) "
                    "AND upper(ext_table_schema) = upper($schema) "
                    "AND upper(ext_table_name) = upper($table) "
                    "AND upper(ext_column_name) = upper($column)",
                    database=database,
                    schema=schema,
                    table=table,
                    column=column,
                )
            if length is None and column not in types and column not in zones:
                continue
            self._execute_sql(
                f"INSERT INTO {catalog} (ext_table_catalog, ext_table_schema, "
                "ext_table_name, ext_column_name, ext_character_maximum_length, "
                "ext_character_octet_length, ext_logical_type, ext_view_zone) "
                "VALUES ($database, $schema, $table, $column, $length, $octets, $logical_type, $zone)",
                database=database.upper(),
                schema=schema.upper(),
                table=table.upper(),
                column=column,
                length=length,
                octets=length * 4 if length is not None else None,
                logical_type=types.get(column),
                zone=zones.get(column),
            )

    def rename_column(
        self, database: str, schema: str, table: str, old: str, new: str
    ) -> None:
        if database and schema:
            self._duck_conn.execute(
                f"UPDATE {self._column_store(database)} SET ext_column_name = ? "
                "WHERE ext_table_schema = ? AND ext_table_name = ? AND ext_column_name = ?",
                [new.upper(), schema.upper(), table.upper(), old.upper()],
            )

    def rename_metadata(
        self, database: str, schema: str, table: str, new: str, *, swap: bool = False
    ) -> None:
        if not database or not schema:
            return
        self._duck_conn.execute(
            f"UPDATE {database}.{self.info_schema_name}._columns_ext "
            "SET ext_table_name = CASE WHEN ext_table_name = ? THEN ? ELSE ? END "
            "WHERE ext_table_schema = ? AND (ext_table_name = ? OR (? AND ext_table_name = ?))",
            [
                table.upper(),
                new.upper(),
                table.upper(),
                schema.upper(),
                table.upper(),
                swap,
                new.upper(),
            ],
        )

    def get_table_columns(
        self, *, database: str, schema: str, table: str
    ) -> list[dict[str, Any]]:
        """Read column details from this session rather than a stale name cache."""
        rows = self._duck_conn.execute(
            f"""SELECT c.column_name, c.is_nullable, e.ext_character_maximum_length,
                   CASE WHEN c.data_type IN ('BIGINT','INTEGER','SMALLINT','TINYINT','HUGEINT',
                      'UBIGINT','UINTEGER','USMALLINT','UTINYINT','UHUGEINT') THEN 38 ELSE c.numeric_precision END,
                   c.numeric_scale, e.ext_logical_type, e.ext_view_zone
            FROM duckdb_columns() c
            LEFT JOIN {self.account_catalog_name}.{self.info_schema_name}._columns_ext e
              ON upper(c.database_name)=e.ext_table_catalog AND upper(c.schema_name)=e.ext_table_schema
             AND upper(c.table_name)=e.ext_table_name AND upper(c.column_name)=e.ext_column_name
            WHERE upper(c.database_name)=? AND upper(c.schema_name)=? AND upper(c.table_name)=?
            ORDER BY c.column_index""",
            [database.upper(), schema.upper(), table.upper()],
        ).fetchall()
        return [
            dict(
                name=name,
                is_nullable="YES" if nullable else "NO",
                character_maximum_length=length,
                numeric_precision=precision,
                numeric_scale=scale,
                logical_type=logical_type,
                display_zone=zone,
            )
            for name, nullable, length, precision, scale, logical_type, zone in rows
        ]

    def _execute_sql(self, sql: str, **params: Any) -> DuckDBPyConnection:
        """
        Executes a SQL command with optional named parameters.
        """
        return self._duck_conn.execute(sql, params)

    def _get_filepath(self, filename: str) -> str:
        """
        Returns the full path to a file in the same directory as this script.
        """
        return os.path.join(os.path.dirname(__file__), filename)
