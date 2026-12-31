"""Identifier and OBJECT/ARRAY_CONSTRUCT preprocessing."""

from typing import cast

import sqlglot
from sqlglot import exp

from ..context import DialectContext
from .arrays import ELEMENT_OPERATIONS, lower_element_operation


def preprocess_identifier(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Convert identifier function to an identifier.

    See https://docs.snowflake.com/en/sql-reference/identifier-literal
    """
    if (
        isinstance(expression, exp.Anonymous)
        and isinstance(expression.this, str)
        and expression.this.upper() == "IDENTIFIER"
    ):
        expression = exp.Identifier(this=expression.expressions[0].this, quoted=False)

    return expression


_OBJECT_CONSTRUCT_TEMPLATE = (
    "CAST('{' || coalesce(list_aggregate("
    "list_filter(_PAIRS, x -> x IS NOT NULL), 'string_agg', ','"
    "), '') || '}' AS JSON)"
)


def _object_construct(args: list[exp.Expression], keep_null: bool) -> exp.Expression:
    """Build a DuckDB JSON object with Snowflake's NULL semantics.

    OBJECT_CONSTRUCT drops key/value pairs whose value is NULL, while
    OBJECT_CONSTRUCT_KEEP_NULL retains them as JSON nulls.

    The dropping variant renders each pair as JSON text and filters out the
    ones whose value is NULL, then splices the survivors together. A merge-patch
    would be shorter, but RFC 7386 gives null the meaning "delete this key"
    *recursively* - so a NULL nested inside an object-valued argument would be
    removed too, where Snowflake only drops at the top level.
    """
    obj = exp.Anonymous(this="json_object", expressions=args)
    if keep_null:
        return obj

    pairs: list[exp.Expression] = []
    for index in range(0, len(args) - 1, 2):
        key, value = args[index], args[index + 1]
        pair_text = exp.DPipe(
            this=exp.DPipe(
                this=exp.Anonymous(this="to_json", expressions=[key]),
                expression=exp.Literal.string(":"),
            ),
            expression=exp.Anonymous(this="to_json", expressions=[value]),
        )
        # TO_JSON(NULL) and || propagate SQL NULL. A second CASE over the
        # value would consume a second placeholder for the same argument.
        pairs.append(pair_text)

    if not pairs:
        return exp.Cast(this=exp.Literal.string("{}"), to=exp.DataType.build("JSON"))

    tree = cast(
        exp.Expression, sqlglot.parse_one(_OBJECT_CONSTRUCT_TEMPLATE, read="duckdb")
    )
    for node in list(tree.find_all(exp.Column)):
        if node.name == "_PAIRS":
            node.replace(exp.Array(expressions=pairs))
    return tree


def _row_source_name(select: exp.Select) -> str | None:
    """The name a DuckDB query uses to refer to its row as a struct.

    That is the FROM clause's alias, or the table's own name when it has none.
    Only a single source can be named this way; over a join, Snowflake's
    ``OBJECT_CONSTRUCT(*)`` spans both sides and DuckDB has no equivalent.
    """
    # sqlglot renamed the argument to `from_`; accept both spellings so the
    # lookup does not silently start returning None on an upgrade.
    from_clause = select.args.get("from_") or select.args.get("from")
    if not isinstance(from_clause, exp.From) or select.args.get("joins"):
        return None
    source = from_clause.this
    alias = source.args.get("alias") if isinstance(source, exp.Expression) else None
    if isinstance(alias, exp.TableAlias) and alias.this:
        return str(alias.this.name)
    if isinstance(alias, exp.Identifier):
        return str(alias.name)
    if isinstance(source, exp.Table):
        return str(source.name)
    if isinstance(source, exp.Subquery):
        # An unaliased subquery has no name to refer to, so give it one.
        name = "_snowduck_row"
        source.set("alias", exp.TableAlias(this=exp.to_identifier(name)))
        return name
    return None


def _expand_star_map(select: exp.Select) -> None:
    """Rewrite every ``OBJECT_CONSTRUCT(*)`` in a SELECT onto its row struct."""
    star_maps = [
        node
        for node in select.find_all(exp.StarMap, exp.JSONObject)
        if node.find_ancestor(exp.Select) is select
        and (
            isinstance(node, exp.StarMap)
            or any(isinstance(v, exp.Star) for v in node.expressions)
        )
    ]
    if not star_maps:
        return

    name = _row_source_name(select)
    if name is None:
        raise ValueError(
            "OBJECT_CONSTRUCT(*) needs exactly one FROM source to read the row "
            "from; name the columns explicitly instead"
        )

    for star_map in star_maps:
        star_map.replace(
            exp.Anonymous(
                this="to_json"
                if isinstance(star_map, exp.JSONObject)
                else "_snowduck_object",
                expressions=[exp.column(exp.to_identifier(name))],
            )
        )


def preprocess_semi_structured(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Translate semi-structured values and collection operations."""

    if isinstance(
        expression,
        (exp.Array, *ELEMENT_OPERATIONS, exp.ArrayAgg, exp.WithinGroup, exp.Window),
    ):
        return lower_element_operation(expression)

    if isinstance(expression, exp.ToVariant) or (
        isinstance(expression, exp.Cast)
        and expression.to.this == exp.DataType.Type.VARIANT
    ):
        return exp.Anonymous(this="to_json", expressions=[expression.this])

    if (
        isinstance(expression, exp.Cast)
        and expression.to.this in (exp.DataType.Type.TEXT, exp.DataType.Type.VARCHAR)
    ) or (isinstance(expression, exp.ToChar) and expression.args.get("format") is None):
        if not isinstance(expression.this, exp.Literal):
            return exp.Anonymous(this="_snowduck_text", expressions=[expression.this])

    if isinstance(expression, (exp.JSONExtract, exp.JSONExtractScalar)):
        path = expression.expression
        if not isinstance(path, exp.JSONPath):
            path = exp.Anonymous(this="_snowduck_path", expressions=[path])
        return exp.Anonymous(
            this="json_extract_string"
            if isinstance(expression, exp.JSONExtractScalar)
            else "json_extract",
            expressions=[expression.this, path],
        )

    # Handle ParseJSON - convert to CAST AS JSON or TRY_CAST for safe mode
    if isinstance(expression, exp.ParseJSON):
        str_expr = expression.this
        if expression.args.get("safe"):
            # TRY_PARSE_JSON -> TRY_CAST(str AS JSON)
            return exp.TryCast(this=str_expr, to=exp.DataType.build("JSON"))
        else:
            # PARSE_JSON -> CAST(str AS JSON)
            return exp.Cast(this=str_expr, to=exp.DataType.build("JSON"))

    # Handle OBJECT_CONSTRUCT parsed as Struct (Snowflake dialect does this)
    if isinstance(expression, exp.Struct):
        # Convert Struct(PropertyEQ(k, v), ...) to json_object(k, v, ...)
        new_args = []
        possible = True
        for e in expression.expressions:
            if isinstance(e, exp.PropertyEQ):
                new_args.append(e.this)
                new_args.append(e.expression)
            else:
                possible = False
                break

        if possible:
            # An empty OBJECT_CONSTRUCT() is still an (empty) object, not a
            # DuckDB struct literal - which would not even parse.
            return _object_construct(new_args, keep_null=False)

    # OBJECT_CONSTRUCT(*) - every column of the row as one object. sqlglot
    # parses it to StarMap. DuckDB has no expression that expands to the whole
    # row, but naming the source in a value position produces its row struct,
    # so the rewrite has to happen where the FROM clause is visible.
    if isinstance(expression, exp.Select) and expression.find(
        exp.StarMap, exp.JSONObject
    ):
        _expand_star_map(expression)

    # Handle explicit function calls (e.g. ARRAY_CONSTRUCT is parsed as exp.Array usually?)
    if isinstance(expression, exp.Anonymous):
        fname = expression.this.upper()

        # JSON functions
        if fname == "PARSE_JSON":
            # PARSE_JSON(str) -> CAST(str AS JSON)
            if len(expression.expressions) == 1:
                str_expr = expression.expressions[0]
                return exp.Cast(this=str_expr, to=exp.DataType.build("JSON"))
        elif fname == "OBJECT_CONSTRUCT":
            return _object_construct(expression.expressions, keep_null=False)
        elif fname == "OBJECT_CONSTRUCT_KEEP_NULL":
            return _object_construct(expression.expressions, keep_null=True)
        elif fname == "GET_PATH":
            # GET_PATH(json, 'path') -> json_extract(json, '$.path')
            if len(expression.expressions) >= 2:
                json_obj = expression.expressions[0]
                path = expression.expressions[1]
                # Convert path to JSONPath format (add $. prefix if not present)
                if isinstance(path, exp.Literal) and isinstance(path.this, str):
                    path_str = path.this
                    if not path_str.startswith("$"):
                        path_str = "$." + path_str
                    path = exp.Literal.string(path_str)
                return exp.Anonymous(this="json_extract", expressions=[json_obj, path])
        elif fname == "JSON_EXTRACT_PATH_TEXT":
            # JSON_EXTRACT_PATH_TEXT(json, 'key1', 'key2') -> json_extract_string(json, '$.key1.key2')
            # json_extract_string returns unquoted text values
            if len(expression.expressions) >= 2:
                json_obj = expression.expressions[0]
                keys = expression.expressions[1:]
                # Build path from keys
                key_strs = []
                for key in keys:
                    if isinstance(key, exp.Literal):
                        key_strs.append(str(key.this))
                path = "$." + ".".join(key_strs)
                return exp.Anonymous(
                    this="json_extract_string",
                    expressions=[json_obj, exp.Literal.string(path)],
                )

    if isinstance(expression, (exp.HistoricalData, exp.Changes)):
        raise ValueError("Historical reads require a snapshot table or Snowflake.")
    return expression
