import logging
import re
import uuid
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from string import Template
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, Sequence, TypeVar, cast

import duckdb
import pyarrow as pa
import snowflake.connector.errors
import sqlglot
from duckdb import DuckDBPyConnection
from snowflake.connector.cursor import ResultMetadata
from sqlglot import exp

from ..ai import describing_query
from ..dialect import Dialect, DialectContext
from ..dialect.context import RatioFields
from ..dialect.preprocess.dates import projection_zones
from ..dialect.transforms import claims_command, put_file
from ..info_schema import InfoSchemaManager
from .rowtype import (
    LOGICAL_TYPES,
    ColumnInfo,
    convert_dbapi_description_to_describe,
    describe_as_rowtype,
    projection_hints,
    result_metadata,
)

if TYPE_CHECKING:
    import pandas as pd

    from .connection import Connection

_ArrowResult = TypeVar("_ArrowResult", pa.Table, pa.RecordBatch)
BatchSink = tuple[int, Callable[[pa.RecordBatch], None]]

SQL_SUCCESS = "SELECT 'Statement executed successfully.' as 'status'"
SQL_CREATED_DATABASE = Template(
    "SELECT 'Database ${name} successfully created.' as 'status'"
)
SQL_CREATED_SCHEMA = Template(
    "SELECT 'Schema ${name} successfully created.' as 'status'"
)
SQL_CREATED_TABLE = Template("SELECT 'Table ${name} successfully created.' as 'status'")
SQL_CREATED_VIEW = Template("SELECT 'View ${name} successfully created.' as 'status'")
SQL_CREATED_FUNCTION = Template(
    "SELECT 'Function ${name} successfully created.' as 'status'"
)
SQL_DROPPED = Template("SELECT '${name} successfully dropped.' as 'status'")
SQL_INSERTED_ROWS = Template("SELECT ${count} as 'number of rows inserted'")
SQL_UPDATED_ROWS = Template(
    "SELECT ${count} as 'number of rows updated', 0 as 'number of multi-joined rows updated'"
)
SQL_DELETED_ROWS = Template("SELECT ${count} as 'number of rows deleted'")


def _single_source_table(select: exp.Select) -> exp.Table | None:
    if select.args.get("joins") or select.args.get("with_"):
        return None
    source = select.args.get("from_")
    if source is None or not isinstance(source.this, exp.Table):
        return None
    return source.this


def _identifier_name(node: exp.Expression | None) -> str | None:
    """The bare name of a parameter reference in an ALTER SESSION clause."""
    if isinstance(node, exp.Column):
        return node.name
    if isinstance(node, exp.Identifier):
        return str(node.this)
    if isinstance(node, exp.Var):
        return str(node.this)
    return None


_SQLGLOT_LOGGER = logging.getLogger("sqlglot")
_FALLBACK_WARNING = "contains unsupported syntax"


class _DeferredFallbackWarnings(logging.Filter):
    """Replay SQLGlot fallback warnings only for commands SnowDuck cannot handle."""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def filter(self, record: logging.LogRecord) -> bool:
        if _FALLBACK_WARNING in record.getMessage():
            self.records.append(record)
            return False
        return True

    def replay(self) -> None:
        for record in self.records:
            _SQLGLOT_LOGGER.handle(record)


# SQLGlot parses LIST @stage and UNSET as column references.
_STAGE_LISTING = re.compile(r"\s*(LIST|LS)\s+(@[^;]*)", re.IGNORECASE)

_UNSET_VARIABLE = re.compile(r"^\s*UNSET\s+([A-Za-z_][\w$]*)\s*;?\s*$", re.IGNORECASE)


def _as_unset(command: str) -> exp.Command | None:
    match = _UNSET_VARIABLE.match(command)
    if match is None:
        return None
    return exp.Command(this="UNSET", expression=exp.Var(this=match.group(1)))


def _as_stage_listing(command: str) -> exp.Command | None:
    match = _STAGE_LISTING.fullmatch(command)
    if match is None:
        return None
    return exp.Command(
        this=match.group(1).upper(), expression=exp.Var(this=match.group(2))
    )


def _parse_snowflake(command: str) -> list[Any]:
    """Parse Snowflake SQL, quietly for statements SnowDuck knowingly handles."""
    if ";" in command and re.search(r"\b(LIST|LS|UNSET)\s", command, re.IGNORECASE):
        # Split special commands only at SQL boundaries, never at quoted semicolons.
        start = 0
        parts = []
        for token in sqlglot.tokenize(command, read="snowflake"):
            if token.token_type == sqlglot.TokenType.SEMICOLON:
                parts.append(command[start : token.start])
                start = token.end + 1
        if parts:
            parts.append(command[start:])
            return [
                node
                for part in parts
                if part.strip()
                for node in _parse_snowflake(part)
            ]
    for claimed in (_as_stage_listing(command), _as_unset(command)):
        if claimed is not None:
            return [claimed]

    deferred = _DeferredFallbackWarnings()
    _SQLGLOT_LOGGER.addFilter(deferred)
    try:
        expressions = sqlglot.parse(command, read="snowflake")
    finally:
        _SQLGLOT_LOGGER.removeFilter(deferred)

    unhandled = [
        expression
        for expression in expressions
        if isinstance(expression, exp.Command) and not claims_command(expression)
    ]
    if unhandled:
        deferred.replay()

    return [
        node
        for node in expressions
        if node is not None and not isinstance(node, exp.Semicolon)
    ]


def _is_quoted(identifier: Any) -> bool:
    return bool(getattr(identifier, "quoted", False))


def extract_sql_command(expression: exp.Expression) -> str:
    kind = expression.args.get("kind")

    if isinstance(kind, str):
        return f"{expression.key.upper()} {kind.upper()}"

    if isinstance(kind, exp.Var):
        return f"{expression.key.upper()} {kind.name.upper()}"

    if isinstance(expression, exp.Command):
        key = expression.this
        key_str = key.name if isinstance(key, exp.Identifier) else str(key)
        expr = expression.expression
        if key_str.upper() == "PUT":
            return "PUT"
        if expr is not None:
            expr_sql = expr if isinstance(expr, str) else expr.sql(dialect="snowflake")
            first = expr_sql.split()[0].upper() if expr_sql else ""
            return f"{key_str.upper()} {first}".strip()
        return key_str.upper()

    return expression.key.upper()


_SIZED_STRING_TYPES = (
    exp.DataType.Type.VARCHAR,
    exp.DataType.Type.CHAR,
    exp.DataType.Type.NCHAR,
    exp.DataType.Type.NVARCHAR,
)


def _declared_length(kind: exp.Expression | None) -> int | None:
    """The `n` in `VARCHAR(n)`, for the types that carry one."""
    if not isinstance(kind, exp.DataType) or kind.this not in _SIZED_STRING_TYPES:
        return None
    for parameter in kind.expressions or []:
        value = parameter.this if isinstance(parameter, exp.DataTypeParam) else None
        if isinstance(value, exp.Literal) and not value.is_string:
            try:
                return int(value.this)
            except (TypeError, ValueError):
                return None
        break
    return None


def _dropped_column_name(action: exp.Drop) -> str | None:
    """The column an `ALTER TABLE ... DROP COLUMN` names, if it is one."""
    kind = action.args.get("kind")
    if not isinstance(kind, str) or kind.upper() != "COLUMN":
        return None
    target = action.find(exp.Column, exp.Identifier)
    if isinstance(target, (exp.Column, exp.Identifier)):
        return target.name
    return None


class Cursor:
    def __init__(
        self,
        sf_conn: "Connection",
        duck_conn: DuckDBPyConnection,
        info_schema_manager: InfoSchemaManager,
        use_dict_result: bool = False,
    ) -> None:
        self._sf_conn = sf_conn
        # Transactions span cursors. Eager Arrow results keep their reads independent.
        self._duck_cur = duck_conn
        self._info_schema_manager = info_schema_manager
        self._use_dict_result = use_dict_result
        self._is_closed = False
        self._rowtype: list[ColumnInfo] | None = None
        self._last_table_name: str | None = None

        self._sqlstate: str | None = None
        self._arrow_table: pa.Table | None = None
        self._duck_description: list[Any] | None = None
        self._arrow_table_fetch_index: int = 0
        self._rowcount: int | None = None
        self._sfqid: str | None = None
        self._converter = snowflake.connector.converter.SnowflakeConverter()
        self.arraysize: int = 1

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def describe(self, command: str, *args: Any, **kwargs: Any) -> list[ResultMetadata]:
        """Describe one query without running it or replacing this cursor's rows."""
        expressions = _parse_snowflake(command)
        if len(expressions) != 1 or not isinstance(expressions[0], exp.Query):
            raise snowflake.connector.errors.ProgrammingError(
                msg="describe() requires one query", errno=1003, sqlstate="42000"
            )
        with self._sf_conn.lock, self._sf_conn.cursor() as probe:
            probe.execute(f"DESCRIBE {command}", *args, **kwargs)
            fields, _ = probe._columns(expressions[0], probe.fetchall())
            return result_metadata(fields)

    @property
    def description(self) -> list[ResultMetadata]:
        with self._sf_conn.lock:
            return result_metadata(self.rowtype)

    @property
    def rowtype(self) -> list[ColumnInfo]:
        """Return a copy so callers cannot change a completed result."""
        if self._rowtype is None:
            raise TypeError("No result set available to describe")
        return [col.copy() for col in self._rowtype]

    def describe_last_sql(self) -> list[Any]:
        if not self._duck_description:
            raise TypeError("No result set available to describe")
        return convert_dbapi_description_to_describe(self._duck_description)

    def _query_columns(self, query: exp.Expr) -> list[dict[str, Any]]:
        if isinstance(query, exp.Query):
            if isinstance(query, exp.Select):
                table = _single_source_table(query)
                if table is not None and table.name:
                    self._last_table_name = table.name
            return projection_hints(query, self._source_columns)
        return []

    def _columns(
        self,
        query: exp.Expr,
        rows: list[Any],
        sources: list[dict[str, Any]] | None = None,
    ) -> tuple[list[ColumnInfo], dict[int, str | None]]:
        hints = self._query_columns(query) if sources is None else sources
        zones: dict[int, str | None] = {}
        if len(hints) != len(rows):
            hints = []
            zones = dict(projection_zones(query, len(rows)))
        for i, hint in enumerate(hints):
            if (
                hint.get("display_zone")
                and str(rows[i][1]) == "TIMESTAMP WITH TIME ZONE"
            ):
                zones[i] = hint["display_zone"]
        fields = describe_as_rowtype(
            rows,
            self._sf_conn.database,
            self._sf_conn.schema,
            self._last_table_name,
            hints,
        )
        return fields, zones

    def _ratio_columns(self, table: exp.Table) -> RatioFields | None:
        """Read stored declarations, including temporary tables in this session."""
        if not table.parts or not all(
            isinstance(part, exp.Identifier) for part in table.parts
        ):
            return None
        name = ".".join(
            exp.to_identifier(part.name, quoted=True).sql(dialect="duckdb")
            for part in table.parts
        )
        try:
            # Binding SELECT * from a view can evaluate table function arguments.
            fields = self._duck_cur.execute(
                "SELECT name,type FROM pragma_table_info(?) ORDER BY cid", [name]
            ).fetchall()
        except duckdb.Error:
            return None
        result: RatioFields = []
        for column, kind in fields:
            shape = None
            if match := re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", kind):
                shape = (int(match[1]), int(match[2]))
            elif kind in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT"):
                shape = (38, 0)
            result.append((column.upper(), shape))
        return result

    def _source_columns(self, table: exp.Table) -> list[dict[str, Any]]:
        database, schema = self._relation_target(table)
        if self._sf_conn.temporary.get(table.name.upper()) == (
            database.upper(),
            schema.upper(),
        ):
            database, schema = "temp", "main"
        if not database or not schema:
            return []
        lookup = (
            self._info_schema_manager.get_table_columns
            if self._sf_conn.in_transaction
            else self._info_schema_manager.snapshot_columns
        )
        return lookup(database=database, schema=schema, table=table.name)

    def execute(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> Self:
        with self._sf_conn.lock:
            return self._execute_locked(command, params)

    def _execute_batches(
        self,
        command: exp.Expression,
        params: Sequence[Any] | None,
        batch_size: int,
        consume: Callable[[pa.RecordBatch], None],
    ) -> Self:
        """Consume one statement within the session lock, without retaining its rows."""
        with self._sf_conn.lock:
            return self._execute_locked(command, params, (batch_size, consume))

    def _execute_locked(
        self,
        command: str | exp.Expression,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        batches: BatchSink | None = None,
    ) -> Self:
        try:
            if self._is_closed or self._sf_conn.is_closed():
                raise snowflake.connector.errors.InterfaceError(
                    "Cursor or connection is closed"
                )
            self._sqlstate = None
            self._clear_result()

            if isinstance(command, str):
                command, params = self._rewrite_with_params(command, params)
                expressions = _parse_snowflake(command)
            else:
                # The single-statement SQL API validates before creating a session.
                expressions = [command]
            if not expressions:
                return self

            if params is not None and len(expressions) > 1:
                self._sqlstate = "42601"
                raise snowflake.connector.errors.ProgrammingError(
                    msg="Multiple statements with parameters are not supported.",
                    errno=1003,
                    sqlstate=self._sqlstate,
                )

            for index, expression in enumerate(expressions):
                if index:
                    self._clear_result()
                if self._sf_conn.rollback_only and not isinstance(
                    expression, exp.Rollback
                ):
                    raise snowflake.connector.errors.ProgrammingError(
                        msg="Multi-step write failed. Issue ROLLBACK before continuing.",
                        errno=1003,
                        sqlstate="25P02",
                    )
                # Check source constraints before mapping temporary names, opening
                # a transaction or translating a replacement into current data.
                if expression.find(exp.HistoricalData, exp.Changes):
                    raise ValueError(
                        "AT, BEFORE and CHANGES require history. "
                        "Seed a snapshot table or run the query in Snowflake."
                    )
                atomic = (
                    isinstance(expression, exp.Insert)
                    and expression.args.get("overwrite")
                ) or (
                    isinstance(expression, (exp.Create, exp.Alter, exp.Drop))
                    and expression.args.get("kind") in ("TABLE", "VIEW")
                )
                if isinstance(
                    expression,
                    (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.TruncateTable),
                ) or (isinstance(expression, exp.Copy) and expression.args.get("kind")):
                    self._sf_conn.begin_write()
                elif isinstance(expression, exp.Commit):
                    self._sf_conn.check_commit()
                elif (
                    isinstance(expression, exp.Transaction)
                    and self._sf_conn.in_transaction
                ):
                    # Snowflake ignores a redundant BEGIN. Passing it through
                    # would abort the current DuckDB transaction.
                    self._generate_result(SQL_SUCCESS)
                    self._finish(expression, batches)
                    continue
                temporary = self._resolve_temporary(expression)
                with (
                    self._sf_conn.atomic() if atomic else nullcontext(),
                    describing_query()
                    if isinstance(expression, exp.Describe)
                    else nullcontext(),
                ):
                    self._execute(expression, params, batches)
                if temporary is not None:
                    self._sf_conn.temporary = temporary
                if isinstance(
                    expression,
                    (exp.Create, exp.Drop, exp.Alter, exp.Commit, exp.Rollback),
                ):
                    self._info_schema_manager.invalidate_columns()
                if isinstance(expression, exp.Transaction):
                    self._sf_conn.record_begin()
                elif isinstance(expression, (exp.Commit, exp.Rollback)):
                    if (
                        isinstance(expression, exp.Rollback)
                        and self._sf_conn.in_transaction
                    ):
                        self._sf_conn.temporary = self._sf_conn.initial_temporary
                    self._sf_conn.transaction_id = None
                    self._sf_conn.rollback_only = False

            return self
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise
        except (sqlglot.errors.SqlglotError, duckdb.Error, OSError) as e:
            # DuckDB raises during execute or through Arrow's reader as an
            # OSError. Both can carry the Python stack after the first line.
            msg = (
                str(e).partition("\n")[0].replace("\x1b[4m", "").replace("\x1b[0m", "")
            )
            errno, self._sqlstate = 1003, "42000"
            if msg == "Invalid Input Error: Division by zero":
                msg, errno, self._sqlstate = "Division by zero", 100051, "22012"
            elif msg.startswith(
                "Invalid Input Error: ARRAY_CONTAINS requires a VARIANT"
            ):
                msg = "ARRAY_CONTAINS requires a VARIANT search value. Use TO_VARIANT(value)."
                errno, self._sqlstate = 1044, "42P13"
            raise snowflake.connector.errors.ProgrammingError(
                msg=msg or "Statement failed", errno=errno, sqlstate=self._sqlstate
            ) from None
        except (ValueError, NotImplementedError) as e:
            # Unsupported-syntax signals raised by the transforms. Surface them as
            # Snowflake errors so callers (and the server) see a clean failure.
            self._sqlstate = "0A000"
            raise snowflake.connector.errors.ProgrammingError(
                msg=str(e) or type(e).__name__, errno=2, sqlstate=self._sqlstate
            ) from None

    def _resolve_temporary(
        self, statement: exp.Expression
    ) -> dict[str, tuple[str, str]] | None:
        """Map Snowflake names to DuckDB's session-only temp catalog.

        A qualified temporary relation must never replace a permanent object.
        Publish name changes only after the statement succeeds.
        """
        names = self._sf_conn.temporary
        create = isinstance(statement, exp.Create) and statement.args.get("kind") in (
            "TABLE",
            "VIEW",
        )
        is_temp = create and statement.find(exp.TemporaryProperty) is not None
        if not (names or is_temp):
            return None
        updated = names.copy()
        target = statement.this if create else None
        if isinstance(target, exp.Schema):
            target = target.this
        for table in statement.find_all(exp.Table):
            name = table.name.upper()
            database, schema = self._relation_target(table)
            scope = database.upper(), schema.upper()
            if table is target and is_temp:
                if name in names and names[name] != scope:
                    raise ValueError("Temporary names must be unique within a session")
                updated[name] = scope
            elif names.get(name) != scope or table is target:
                continue
            elif isinstance(statement, exp.Drop):
                updated.pop(name, None)
            elif isinstance(statement, exp.Alter) and statement.find(
                exp.AlterRename, exp.SwapTable
            ):
                raise ValueError("Renaming temporary relations is unsupported")
            elif not (table.catalog or table.db) and isinstance(statement, exp.Query):
                # Leave normal name resolution and CTE shadowing to the engine.
                continue
            table.set("catalog", exp.to_identifier("temp", quoted=True))
            table.set("db", exp.to_identifier("main", quoted=True))
        return updated

    def _record_declarations(
        self, create: exp.Expression, table: str, hints: list[dict[str, Any]]
    ) -> None:
        """Save type declarations and static view zones discarded by DuckDB."""
        database, schema = self._relation_target(create.this)
        if not database or not schema:
            return
        lengths: dict[str, int | None] = {}
        types: dict[str, str] = {}
        zones: dict[str, str] = {}
        fields = create.this.expressions if isinstance(create.this, exp.Schema) else []
        for field in fields:
            if isinstance(field, exp.ColumnDef):
                if field.kind is not None and field.kind.this in LOGICAL_TYPES:
                    types[field.name.upper()] = LOGICAL_TYPES[field.kind.this]
                length = _declared_length(field.kind)
                if length is not None:
                    lengths[field.name.upper()] = length
        if hints and not any(isinstance(c, exp.ColumnDef) for c in fields):
            # DuckDB assigns names to anonymous expressions and disambiguates
            # duplicate aliases on storage. Match the actual columns by ordinal.
            names = [c.name.upper() for c in fields] or [h["name"] for h in hints]
            if not all(names) or len(set(names)) != len(names):
                names = [
                    c["name"].upper()
                    for c in self._info_schema_manager.get_table_columns(
                        database=database, schema=schema, table=table
                    )
                ]
            if len(names) != len(hints):
                raise ValueError(
                    "Cannot match projected fields to the created relation"
                )
            for name, hint in zip(names, hints, strict=True):
                if hint.get("logical_type") in LOGICAL_TYPES.values():
                    types[name] = hint["logical_type"]
                if hint.get("character_maximum_length") is not None:
                    lengths[name] = hint["character_maximum_length"]
                # A mutable table may receive different zones on a later INSERT.
                zone = hint.get("display_zone")
                if create.args.get("kind") == "VIEW" and zone and name:
                    zones[name] = zone
        self._info_schema_manager.record_columns(
            database=database,
            schema=schema,
            table=table,
            lengths=lengths,
            types=types,
            zones=zones,
        )

    def _record_alterations(self, alter: exp.Alter, table: str) -> None:
        """Invalidate previous type hints on every drop or retype."""
        lengths: dict[str, int | None] = {}
        types: dict[str, str] = {}
        database, schema = self._relation_target(alter.this)
        for action in alter.args.get("actions") or []:
            if isinstance(action, (exp.ColumnDef, exp.AlterColumn)):
                dtype = (
                    action.kind
                    if isinstance(action, exp.ColumnDef)
                    else action.args.get("dtype")
                )
                if dtype is not None:
                    lengths[action.name.upper()] = _declared_length(dtype)
                    if dtype.this in LOGICAL_TYPES:
                        types[action.name.upper()] = LOGICAL_TYPES[dtype.this]
            elif isinstance(action, exp.RenameColumn):
                self._info_schema_manager.rename_column(
                    database, schema, table, action.this.name, action.args["to"].name
                )
            elif isinstance(action, (exp.SwapTable, exp.AlterRename)):
                self._info_schema_manager.rename_metadata(
                    database,
                    schema,
                    table,
                    action.this.name,
                    swap=isinstance(action, exp.SwapTable),
                )
            elif isinstance(action, exp.Drop) and _dropped_column_name(action):
                lengths[str(_dropped_column_name(action)).upper()] = None

        if not lengths:
            return

        if not database or not schema:
            return

        self._info_schema_manager.record_columns(
            database=database,
            schema=schema,
            table=table,
            lengths=lengths,
            types=types,
            replace=False,
        )

    def _relation_target(self, target: exp.Expression | None) -> tuple[str, str]:
        """The (database, schema) a DDL target names, defaulted to the session."""
        if isinstance(target, exp.Schema):
            target = target.this
        database = self._sf_conn.database or ""
        schema = self._sf_conn.schema or ""
        if isinstance(target, exp.Table):
            catalog = target.args.get("catalog")
            if isinstance(catalog, exp.Identifier):
                database = catalog.name
            qualifier = target.args.get("db")
            if isinstance(qualifier, exp.Identifier):
                schema = qualifier.name
        return database, schema

    def _schema_target(
        self, expression: sqlglot.exp.Expression, fallback: str
    ) -> tuple[str | None, str]:
        """The (database, schema) a CREATE/DROP SCHEMA statement names.

        For a schema target sqlglot puts the schema in `db` and the database in
        `catalog`, leaving `this` empty - the opposite nesting to a table.

        Snowflake folds unquoted identifiers to upper case, so the schema is
        recorded the way a later reference will spell it.
        """

        def name_of(node: object) -> str | None:
            if isinstance(node, sqlglot.exp.Identifier) and node.this:
                return str(node.this) if node.quoted else str(node.this).upper()
            return None

        table = expression.find(sqlglot.exp.Table)
        database = self._sf_conn.database
        schema = fallback

        if table is not None:
            schema = name_of(table.args.get("db")) or schema
            database = name_of(table.args.get("catalog")) or database

        return database, schema

    def _generate_result(self, template: Template | str, **kwargs: Any) -> None:
        """Execute the SQL that produces a simulated result set."""
        if isinstance(template, Template):
            result_sql = template.substitute(**kwargs)
        else:
            result_sql = template

        self._duck_cur.execute(result_sql)

    def _clear_result(self) -> None:
        self._arrow_table = None
        self._arrow_table_fetch_index = 0
        self._rowcount = None
        self._sfqid = None
        self._last_table_name = None

        self._duck_description = None
        self._rowtype = None

    def _execute(
        self,
        transformed: sqlglot.exp.Expression,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        batches: BatchSink | None = None,
    ) -> None:
        cmd = extract_sql_command(transformed)

        dialect = Dialect(
            context=DialectContext(
                current_database=self._sf_conn.database,
                current_schema=self._sf_conn.schema,
                current_role=self._sf_conn.role,
                current_warehouse=self._sf_conn.warehouse,
                info_schema_manager=self._info_schema_manager,
                session_variables=self._sf_conn._session_variables,
                ratio_columns=self._ratio_columns,
                last_query_id=self._sf_conn.last_query_id,
                query_ids=self._sf_conn.query_ids,
                session_id=self._sf_conn.session_id,
                transaction_id=self._sf_conn.transaction_id,
                session_parameters=self._sf_conn.session_parameters,
            )
        )

        database: str | None
        temp = None
        exists = False
        if (
            isinstance(transformed, exp.Create)
            and cmd in ("CREATE TABLE", "CREATE VIEW")
            and transformed.args.get("exists")
        ):
            target = (
                transformed.this.this
                if isinstance(transformed.this, exp.Schema)
                else transformed.this
            )
            database, schema = self._relation_target(target)
            exists = self._info_schema_manager.has_relation(
                database=database, schema=schema, name=target.name
            )
        if isinstance(transformed, exp.Insert) and transformed.args.get("overwrite"):
            # Materialize before clearing the target, including self-referential reads.
            transformed = transformed.copy()
            transformed.set("overwrite", False)
            dest = (
                transformed.this.this
                if isinstance(transformed.this, exp.Schema)
                else transformed.this
            )
            if not isinstance(
                transformed.expression, exp.Values
            ) or transformed.expression.find(exp.Subquery, exp.Select):
                temp = "_overwrite_" + uuid.uuid4().hex
                # Keep the INSERT parent on our private copy so nested arrays
                # are validated before the staging table serializes them.
                source = transformed.expression.sql(dialect=dialect, copy=False)
                self._duck_cur.execute(f"CREATE TEMP TABLE {temp} AS {source}", params)
                params = None
                transformed.set("expression", exp.select("*").from_(temp))
            sql = transformed.sql(dialect=dialect)
            self._duck_cur.execute(f"DELETE FROM {dest.sql(dialect=dialect)}")
        elif cmd == "PUT":
            put_file(transformed)
            sql = "PUT"
        elif isinstance(transformed, exp.Set):
            names: list[str] = []
            values = []
            for item in transformed.expressions:
                assignment = item.this
                if not isinstance(assignment, exp.EQ):
                    raise ValueError("Expected SET name = expression")
                left, right = assignment.this, assignment.expression
                names.extend(
                    node.name.upper()
                    for node in (
                        left.expressions if isinstance(left, exp.Tuple) else [left]
                    )
                )
                values.extend(
                    right.expressions if isinstance(right, exp.Tuple) else [right]
                )
            query = exp.select(*values).sql(dialect=dialect)
            row = self._duck_cur.execute(query, params).fetchone()
            if row is None or len(row) != len(names):
                raise ValueError("SET requires one value per variable")
            self._sf_conn._session_variables.update(zip(names, row, strict=True))
            sql = "SET"
        else:
            sql = Dialect.sql_with_cache(transformed, dialect)

        if not sql:
            raise NotImplementedError(transformed.sql(dialect="snowflake"))

        if cmd in {
            "ALTER SESSION",
            "PUT",
            "SET",
            "USE ROLE",
            "USE WAREHOUSE",
            "USE DATABASE",
            "USE SCHEMA",
        }:
            if cmd == "ALTER SESSION":
                self._apply_alter_session(transformed)
            elif cmd in {"USE ROLE", "USE WAREHOUSE", "USE DATABASE", "USE SCHEMA"}:
                ident = None
                db_name = None
                schema_name = None
                quoted = False
                if isinstance(transformed, exp.Use):
                    target = transformed.this
                    if isinstance(target, exp.Table):
                        schema_name = target.name
                        if target.db:
                            db_name = target.db
                    elif isinstance(target, exp.Identifier):
                        ident = target.this
                        quoted = target.quoted
                if (
                    ident is None
                    and (eid := transformed.find(sqlglot.exp.Identifier, bfs=False))
                    and isinstance(eid.this, str)
                ):
                    ident = eid.this
                    quoted = eid.quoted
                if ident is not None and not quoted:
                    ident = ident.upper()
                if db_name:
                    db_name = db_name.upper()
                if schema_name:
                    schema_name = schema_name.upper()
                if cmd == "USE ROLE" and ident:
                    self._sf_conn.use_role(ident)
                elif cmd == "USE WAREHOUSE" and ident:
                    self._sf_conn.use_warehouse(ident)
                elif cmd == "USE DATABASE" and ident:
                    self._sf_conn.use_database(ident)
                elif cmd == "USE SCHEMA":
                    if db_name:
                        self._sf_conn.use_database(db_name)
                    if schema_name:
                        self._sf_conn.use_schema(schema_name)

            self._generate_result(SQL_SUCCESS)
            self._finish(transformed, batches)
            return

        # CREATE OR REPLACE can read from the relation it replaces. Snapshot
        # the source declarations before those names or positions change.
        declarations: list[dict[str, Any]] = []
        if (
            cmd in ("CREATE TABLE", "CREATE VIEW")
            and not exists
            and transformed.expression is not None
        ):
            query = transformed.expression.unnest()
            if isinstance(query, exp.Query):
                declarations = projection_hints(query, self._source_columns)
        # Catalog queries invalidate a live DuckDB reader.
        sources = self._query_columns(transformed) if batches is not None else None
        try:
            self._duck_cur.execute(sql, params)
        except duckdb.BinderException as e:
            msg = e.args[0]
            raise snowflake.connector.errors.ProgrammingError(
                msg=msg, errno=2043, sqlstate="02000"
            ) from None
        except duckdb.CatalogException as e:
            msg = cast(str, e.args[0]).split("\n")[0]
            raise snowflake.connector.errors.ProgrammingError(
                msg=msg, errno=2003, sqlstate="42S02"
            ) from None
        except duckdb.TransactionException as e:
            if "cannot rollback - no transaction is active" in str(
                e
            ) or "cannot commit - no transaction is active" in str(e):
                # Snowflake allows rollback or commit even when no transaction is active
                self._generate_result(SQL_SUCCESS)
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=cast(str, e.args[0]).split("\n")[0],
                    errno=1003,
                    sqlstate="25000",
                ) from None
        except duckdb.ConnectionException as e:
            raise snowflake.connector.errors.DatabaseError(
                msg=e.args[0], errno=250002, sqlstate="08003"
            ) from None
        except duckdb.ParserException as e:
            raise snowflake.connector.errors.ProgrammingError(
                msg=e.args[0], errno=1003, sqlstate="42000"
            ) from None

        if isinstance(transformed, exp.Alter) and isinstance(
            transformed.this, exp.Table
        ):
            self._record_alterations(transformed, transformed.this.name.upper())

        if cmd in ("DROP TABLE", "DROP VIEW"):
            for dropped in transformed.args.get("tables") or [transformed.this]:
                database, schema = self._relation_target(dropped)
                if database and schema and dropped is not None:
                    self._info_schema_manager.record_columns(
                        database=database, schema=schema, table=dropped.name, lengths={}
                    )
            self._generate_result(SQL_SUCCESS)
        if cmd == "DROP SCHEMA":
            database, schema = self._schema_target(transformed, "")
            if database and schema:
                self._info_schema_manager.unregister_schema(
                    database=database, schema=schema
                )
                if schema == "MAIN":
                    # DuckDB's internal `main` survives the DROP, so its
                    # contents have to go explicitly for the schema to look
                    # empty afterwards.
                    self._info_schema_manager.clear_schema(
                        database=database, schema="main"
                    )

        affected_count = None

        # Generate results for specific commands
        if cmd == "INSERT":
            (affected_count,) = self._duck_cur.fetchall()[0]
            if temp:
                self._duck_cur.execute(f"DROP TABLE {temp}")
            self._generate_result(SQL_INSERTED_ROWS, count=affected_count)
        elif cmd == "UPDATE":
            (affected_count,) = self._duck_cur.fetchall()[0]
            self._generate_result(SQL_UPDATED_ROWS, count=affected_count)
        elif cmd == "DELETE":
            (affected_count,) = self._duck_cur.fetchall()[0]
            self._generate_result(SQL_DELETED_ROWS, count=affected_count)
        elif cmd == "TRUNCATETABLE":
            self._generate_result(SQL_SUCCESS)
        elif (
            eid := transformed.find(sqlglot.exp.Identifier, bfs=False)
        ) and isinstance(eid.this, str):
            ident = eid.this if eid.quoted else eid.this.upper()
            if cmd == "CREATE DATABASE":
                self._info_schema_manager.create_database_information_schema(
                    database=ident, schema="PUBLIC"
                )
                self._generate_result(SQL_CREATED_DATABASE, name=ident)
            elif cmd == "CREATE SCHEMA":
                database, schema = self._schema_target(transformed, ident)
                if database:
                    # MAIN is made idempotent during translation because DuckDB
                    # owns a schema of that name; the duplicate check Snowflake
                    # would have done therefore happens here.
                    if (
                        schema == "MAIN"
                        and not transformed.args.get("exists")
                        and self._info_schema_manager.has_registered_schema(
                            database=database, schema=schema
                        )
                    ):
                        raise snowflake.connector.errors.ProgrammingError(
                            msg=f"Schema '{database}.{schema}' already exists.",
                            errno=2002,
                            sqlstate="42710",
                        )
                    self._info_schema_manager.register_schema(
                        database=database, schema=schema
                    )
                self._generate_result(SQL_CREATED_SCHEMA, name=schema)
            elif cmd in ("CREATE TABLE", "CREATE VIEW"):
                target = (
                    transformed.this.this
                    if isinstance(transformed.this, exp.Schema)
                    else transformed.this
                )
                ident = target.name.upper()
                if not exists:
                    self._record_declarations(transformed, ident, declarations)
                self._generate_result(
                    SQL_CREATED_TABLE if cmd == "CREATE TABLE" else SQL_CREATED_VIEW,
                    name=ident,
                )
            elif cmd == "CREATE FUNCTION":
                self._generate_result(SQL_CREATED_FUNCTION, name=ident)
            elif cmd == "USE DATABASE":
                self._sf_conn.use_database(ident)
                self._generate_result(SQL_SUCCESS)
            elif cmd == "USE SCHEMA":
                self._sf_conn.use_schema(ident)
                self._generate_result(SQL_SUCCESS)

        self._finish(transformed, batches, affected_count, sources)

    @staticmethod
    def _retag(data: _ArrowResult, zones: dict[int, str | None]) -> _ArrowResult:
        # Arrow timestamps store UTC ticks. A zone change only changes display.
        schema = data.schema
        for index, zone in zones.items():
            field = schema.field(index)
            if not isinstance(field.type, pa.TimestampType) or not field.type.tz:
                raise ValueError("Expected a time zone aware timestamp projection")
            schema = schema.set(
                index, field.with_type(pa.timestamp(field.type.unit, tz=zone))
            )
        return data.cast(schema)

    def _finish(
        self,
        transformed: exp.Expression,
        batches: BatchSink | None,
        affected_count: int | None = None,
        sources: list[dict[str, Any]] | None = None,
    ) -> None:
        self._duck_description = self._duck_cur.description
        table = self._duck_cur.fetch_arrow_table() if batches is None else None
        self._rowtype, zones = self._columns(
            transformed, self.describe_last_sql(), sources
        )
        if batches is None:
            # Independent cursors may outlive the next query on this session.
            assert table is not None
            self._arrow_table = self._retag(table, zones) if zones else table
            count = table.num_rows
        else:
            # SQL API LTZ carries only the UTC epoch. TZ also carries an offset.
            for i, field in enumerate(self._rowtype):
                if field["type"] == "timestamp_ltz":
                    zones[i] = None
            batch_size, consume = batches
            count = 0
            reader = self._duck_cur.fetch_record_batch(batch_size)
            try:
                for batch in reader:
                    count += batch.num_rows
                    consume(self._retag(batch, zones) if zones else batch)
            finally:
                reader.close()
        self._rowcount = affected_count if affected_count is not None else count
        self._sfqid = str(uuid.uuid4())
        self._sf_conn.last_query_id = self._sfqid

    def _apply_alter_session(self, expression: exp.Expression) -> None:
        """Validate all settings before publishing any to this connection."""
        changes: dict[str, str | None] = {}
        for action in expression.args.get("actions") or []:
            if not isinstance(action, exp.AlterSession):
                continue
            unset = bool(action.args.get("unset"))
            for item in action.expressions:
                target = item.this if isinstance(item, exp.SetItem) else item
                if unset:
                    name = _identifier_name(target)
                    if name:
                        changes[name.upper()] = None
                elif isinstance(target, exp.EQ):
                    name = _identifier_name(target.this)
                    if not name:
                        continue
                    name = name.upper()
                    value = target.expression
                    if isinstance(value, exp.Literal):
                        raw = str(value.this)
                    elif isinstance(value, exp.Boolean):
                        raw = "true" if value.this else "false"
                    else:
                        raw = value.sql(dialect="snowflake")
                    if name in changes:
                        raise ValueError(f"Duplicate session setting {name}")
                    changes[name] = raw
        self._sf_conn.apply_settings(changes)

    def _rewrite_with_params(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> tuple[str, Sequence[Any] | dict[Any, Any] | None]:
        if not params:
            return command, params

        # Check if using qmark style (?) - DuckDB supports this natively
        # This is what Snowflake SQL REST API uses
        if "?" in command and not isinstance(params, dict):
            # Pass through to DuckDB which natively supports ? placeholders
            return command, params

        # For pyformat/format style (%s), we need to do Python string formatting
        # because DuckDB doesn't support %s syntax
        if self._sf_conn.paramstyle in ("pyformat", "format"):

            def convert(param: Any) -> Any:
                # Snowflake returns float for Python float parameters (REAL/FLOAT type)
                # DuckDB treats numeric literals as DECIMAL by default
                # Wrap floats with CAST(...  AS DOUBLE) to match Snowflake behavior
                if isinstance(param, float):
                    return f"CAST({param} AS DOUBLE)"
                return self._converter.quote(
                    self._converter.escape(self._converter.to_snowflake(param))
                )

            if isinstance(params, dict):
                params = {k: convert(v) for k, v in params.items()}
            else:
                params = tuple(convert(v) for v in params)

            return command % params, None

        return command, params

    def fetchone(self) -> dict[str, Any] | tuple[Any, ...] | None:
        result = self.fetchmany(1)
        return result[0] if result else None

    def fetchmany(
        self, size: int | None = None
    ) -> list[tuple[Any, ...]] | list[dict[str, Any]]:
        if self._arrow_table is None:
            # Raise an error if no result set is open
            # This is consistent with the behavior of the Snowflake cursor
            # when calling fetchmany without calling execute first
            raise TypeError("No open result set")
        if size is None:
            size = self.arraysize

        start_index = self._arrow_table_fetch_index
        rows = self._arrow_table.slice(offset=start_index, length=size)
        self._arrow_table_fetch_index += rows.num_rows
        if self._use_dict_result:
            return rows.to_pylist()
        # Row dictionaries collapse duplicate column names.
        return list(zip(*(column.to_pylist() for column in rows.columns), strict=True))

    def fetchall(self) -> list[tuple[Any, ...]] | list[dict[str, Any]]:
        if self._arrow_table is None:
            raise TypeError("No open result set")
        return self.fetchmany(
            self._arrow_table.num_rows - self._arrow_table_fetch_index
        )

    def fetch_pandas_all(self, **kwargs: Any) -> "pd.DataFrame":
        """Consume all remaining rows as a DataFrame."""

        if self._arrow_table is None:
            raise TypeError("No open result set")

        remaining = self._arrow_table.slice(
            offset=self._arrow_table_fetch_index,
            length=self._arrow_table.num_rows - self._arrow_table_fetch_index,
        )
        self._arrow_table_fetch_index = self._arrow_table.num_rows
        return remaining.to_pandas()

    def fetch_pandas_batches(self, **kwargs: Any) -> "Iterator[pd.DataFrame]":
        """Yield remaining rows as DataFrames of at most batch_size rows."""

        if self._arrow_table is None:
            raise TypeError("No open result set")

        batch_size = kwargs.get("batch_size", 10000)

        while self._arrow_table_fetch_index < self._arrow_table.num_rows:
            remaining = self._arrow_table.num_rows - self._arrow_table_fetch_index
            size = min(batch_size, remaining)

            batch = self._arrow_table.slice(
                offset=self._arrow_table_fetch_index, length=size
            )
            self._arrow_table_fetch_index += size
            yield batch.to_pandas()

    def get_result_batches(self) -> list["pa.RecordBatch"]:
        """Return the complete result as Arrow record batches."""
        if self._arrow_table is None:
            raise TypeError("No open result set")
        return self._arrow_table.to_batches()

    def is_closed(self) -> bool:
        return self._is_closed

    def close(self) -> bool | None:
        if self._is_closed:
            return False
        self._is_closed = True
        self._arrow_table = None
        self._duck_description = None
        self._rowtype = None
        return True

    @property
    def rowcount(self) -> int | None:
        return self._rowcount

    @property
    def sfqid(self) -> str | None:
        return self._sfqid

    @property
    def sqlstate(self) -> str | None:
        return self._sqlstate

    @property
    def last_table_name(self) -> str | None:
        return self._last_table_name
