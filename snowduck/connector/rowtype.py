import re
from collections.abc import Callable, Sequence
from typing import Any, Optional, TypedDict, cast

from snowflake.connector.cursor import ResultMetadata
from sqlglot import exp

from ..ai import OBJECT_FUNCTIONS
from ..dialect.preprocess.arrays import ARRAY_TRANSFORMS, array_aggregate
from ..dialect.preprocess.dates import display_zone
from ..dialect.preprocess.sources import Fields, project, resolve_sources


def convert_dbapi_description_to_describe(
    description: Sequence[Sequence[Any]],
) -> list[tuple[Any, ...]]:
    type_mapping = {
        "STRING": "VARCHAR",
        "BIGINT": "FIXED",
        "DOUBLE": "REAL",
        "BOOLEAN": "BOOLEAN",
    }

    converted = []
    for column in description:
        column_name, type_name, *_rest, null_ok = (
            column  # Extract the last value for nullability
        )
        sql_type = type_mapping.get(type_name, type_name)  # Convert type
        nullability = (
            "YES" if null_ok is None or null_ok else "NO"
        )  # Use YES for None or True

        converted.append((column_name, sql_type, nullability, None, None, None))

    return converted


class ColumnInfo(TypedDict):
    """Represents metadata for a database column in Snowflake."""

    name: str
    database: str
    schema: str
    table: str
    nullable: bool
    type: str
    byteLength: Optional[int]
    length: Optional[int]
    scale: Optional[int]
    precision: Optional[int]
    collation: Optional[str]


DUCKDB_TO_SF_TYPE = {
    "OBJECT": "object",
    "ARRAY": "array",
    "FIXED": "fixed",
    "BIGINT": "fixed",
    "BLOB": "binary",
    "BINARY": "binary",
    "FLOAT": "real",
    "SMALLINT": "fixed",
    "TINYINT": "fixed",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "DECIMAL": "fixed",
    "DOUBLE": "real",
    "REAL": "real",
    "HUGEINT": "fixed",
    "INTEGER": "fixed",
    "JSON": "variant",
    "TIME": "time",
    "TIMESTAMP WITH TIME ZONE": "timestamp_tz",
    "TIMESTAMP_LTZ": "timestamp_ltz",
    "TIMESTAMP_NS": "timestamp_ntz",
    "TIMESTAMP": "timestamp_ntz",
    "UBIGINT": "fixed",
    "VARCHAR": "text",
}


_OBJECT_CALLS = OBJECT_FUNCTIONS | {
    "OBJECT_PICK",
    "OBJECT_DELETE",
    "OBJECT_CONSTRUCT",
    "OBJECT_CONSTRUCT_KEEP_NULL",
}


LOGICAL_TYPES = {
    exp.DataType.Type.TIMESTAMPLTZ: "TIMESTAMP_LTZ",
    exp.DataType.Type.OBJECT: "OBJECT",
    exp.DataType.Type.ARRAY: "ARRAY",
}


Hint = dict[str, Any]


def _expression_hint(node: exp.Expr) -> Hint | None:
    if isinstance(node, exp.Anonymous) and node.name.upper() in (
        "AS_ARRAY",
        "AS_OBJECT",
    ):
        return {"logical_type": node.name.upper()[3:]}
    if isinstance(node, exp.Cast) and node.to.this in LOGICAL_TYPES:
        return {"logical_type": LOGICAL_TYPES[node.to.this]}
    if isinstance(node, (exp.Struct, exp.JSONObject, exp.StarMap, exp.AIClassify)) or (
        isinstance(node, exp.Anonymous) and node.name.upper() in _OBJECT_CALLS
    ):
        return {"logical_type": "OBJECT"}
    if (
        isinstance(node, (exp.Array, *ARRAY_TRANSFORMS))
        or array_aggregate(node) is not None
    ):
        return {"logical_type": "ARRAY"}
    if isinstance(node, (exp.DPipe, exp.Concat)):
        return {"logical_type": "VARCHAR"}
    if zone := display_zone(node):
        return {"display_zone": zone}
    return None


def _agree(left: Hint | None, right: Hint | None) -> Hint | None:
    if not left or not right:
        return None
    return {
        key: left[key]
        for key in ("logical_type", "display_zone", "character_maximum_length")
        if left.get(key) and left[key] == right.get(key)
    }


def projection_hints(
    query: exp.Query, lookup: Callable[[exp.Table], list[Hint]]
) -> list[Hint]:
    def load(table: exp.Table) -> Fields[Hint] | None:
        columns = lookup(table)
        if not columns:
            return None
        return [(c["name"].upper(), c) for c in columns]

    # Avoid a scope walk for simple SELECTs and avoid opening the catalog for
    # queries that do not project columns from their source.
    source = query.args.get("from_")
    table = source.this if source is not None else None
    if (
        isinstance(query, exp.Select)
        and not query.args.get("joins")
        and not query.args.get("with_")
        and (
            table is None
            or isinstance(table, exp.Table)
            and not table.alias_column_names
            and not table.args.get("pivots")
        )
    ):
        sources: dict[str, Fields[Hint] | None] = {}
        if (
            table
            and table.name
            and any(
                isinstance(n.unalias().unnest(), (exp.Column, exp.Star))
                for n in query.expressions
            )
        ):
            sources[table.alias_or_name.upper()] = load(table)
        fields = project(query, sources, _expression_hint)
    else:
        # SQLGlot scope resolution requires consistent spelling of CTE names.
        root = query.copy()
        for ident in root.find_all(exp.Identifier):
            if not ident.quoted:
                ident.set("this", ident.name.upper())
        fields = resolve_sources(
            root,
            load,
            _expression_hint,
            agree=_agree,
            null_extend=lambda h: dict(h, is_nullable="YES"),
        )
    return [dict(hint or {}, name=name) for name, hint in fields or ()]


def describe_as_rowtype(
    describe_results: list[tuple[str, str, str, str, str, str]],
    database: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    overrides: Sequence[dict[str, Any]] | None = None,
) -> list[ColumnInfo]:
    """
    Convert DuckDB column types to Snowflake row types returned by the API.

    Args:
        describe_results (list[tuple]): A list of tuples containing column metadata.
        database (str, optional): The database name to populate in metadata.
        schema (str, optional): The schema name to populate in metadata.
        table (str, optional): The table name to populate in metadata.

    Returns:
        list[ColumnInfo]: A list of column metadata in Snowflake-compatible format.

    Raises:
        NotImplementedError: If the column type is not recognized.
    """

    def normalize_nullable(value: str | bool | None) -> bool:
        if value is None:
            return True
        if isinstance(value, bool):
            return value
        return value.upper() == "YES"

    def as_column_info(
        column_name: str,
        column_type: str,
        nullability: str | None,
        meta: dict[str, Any],
    ) -> ColumnInfo:
        column_type_str = str(column_type)
        logical = meta.get("logical_type")
        if logical == "TIMESTAMP_LTZ" and column_type_str == "TIMESTAMP WITH TIME ZONE":
            normalized_type = "TIMESTAMP_LTZ"
        elif logical in ("ARRAY", "OBJECT") and column_type_str == "JSON":
            normalized_type = logical
        elif logical == "VARCHAR":
            normalized_type = "VARCHAR"
        elif column_type_str.endswith("[]"):
            normalized_type = "ARRAY"
        elif column_type_str.startswith("DECIMAL"):
            normalized_type = "DECIMAL"
        elif column_type_str.upper().startswith("VARCHAR("):
            normalized_type = "VARCHAR"
        elif column_type_str.upper().startswith("BINARY("):
            normalized_type = "BINARY"
        else:
            normalized_type = column_type_str
        sf_type = DUCKDB_TO_SF_TYPE.get(normalized_type)

        if sf_type is None:
            raise NotImplementedError(f"Unsupported column type: {column_type}")

        info: ColumnInfo = {
            "name": column_name,
            "database": database or "",
            "schema": schema or "",
            "table": table or "",
            "nullable": normalize_nullable(nullability),
            "type": sf_type,
            "byteLength": None,
            "length": None,
            "scale": None,
            "precision": None,
            "collation": None,
        }

        if normalized_type == "DECIMAL":
            match = re.search(r"\((\d+),(\d+)\)", column_type_str)
            info["precision"] = int(match[1]) if match else 38
            info["scale"] = int(match[2]) if match else 0
        elif sf_type == "fixed":
            info["precision"] = 38
            info["scale"] = 0
        elif sf_type == "text":
            match = re.search(r"VARCHAR\((\d+)\)", column_type_str, re.IGNORECASE)
            length = int(match[1]) if match else 16_777_216
            info["byteLength"] = length
            info["length"] = length
        elif sf_type.startswith("time"):
            info["precision"] = 0
            info["scale"] = 9
        elif sf_type == "binary":
            match = re.search(r"BINARY\((\d+)\)", column_type_str, re.IGNORECASE)
            length = int(match[1]) if match else 8_388_608
            info["byteLength"] = length
            info["length"] = length

        if meta.get("is_nullable") is not None:
            info["nullable"] = str(meta["is_nullable"]).upper() == "YES"
        if meta.get("character_maximum_length") is not None:
            info["length"] = info["byteLength"] = int(meta["character_maximum_length"])
        if meta.get("numeric_precision") is not None:
            info["precision"] = int(meta["numeric_precision"])
        if meta.get("numeric_scale") is not None:
            info["scale"] = int(meta["numeric_scale"])
        return info

    return [
        as_column_info(name, col_type, nullability, overrides[i] if overrides else {})
        for i, (name, col_type, nullability, *_) in enumerate(describe_results)
    ]


def result_metadata(columns: Sequence[ColumnInfo]) -> list[ResultMetadata]:
    return [ResultMetadata.from_column(cast(dict[str, Any], c)) for c in columns]
