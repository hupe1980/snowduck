"""Keep array elements typed until an operation needs a specific representation.

Stored arrays use JSON. DuckDB aggregates need a numeric or text list, while
GET, slicing and membership need JSON elements that distinguish SQL NULL
from a present JSON null. Encode constructors at the result boundary.
"""

from snowflake.connector.errors import ProgrammingError
from sqlglot import exp

from ..context import DialectContext

_JSON_LIST = exp.DataType.build("JSON[]")
_DOUBLE_LIST = exp.DataType.build("DOUBLE[]")
_TEXT_LIST = exp.DataType.build("VARCHAR[]")

# These operations consume JSON elements directly in the bottom-up pass.
ARRAY_TRANSFORMS = (
    exp.ArrayAppend,
    exp.ArrayCompact,
    exp.ArrayConcat,
    exp.ArrayDistinct,
    exp.ArrayExcept,
    exp.ArrayIntersect,
    exp.ArrayPrepend,
    exp.ArrayReverse,
    exp.ArraySlice,
    exp.ArraySort,
)
ELEMENT_OPERATIONS = (
    *ARRAY_TRANSFORMS,
    exp.ArrayContains,
    exp.ArrayOverlaps,
    exp.ArrayPosition,
    exp.GetExtract,
)
# DuckDB numeric reductions must compare numbers, while joins need unquoted
# text. Only these consumers still require a physical list cast.
_LIST_TARGETS: dict[type[exp.Expression], exp.DataType] = {
    exp.ArraySize: _JSON_LIST,
    exp.Flatten: _JSON_LIST,
    exp.ArrayMax: _DOUBLE_LIST,
    exp.ArrayMin: _DOUBLE_LIST,
    exp.ArraySum: _DOUBLE_LIST,
    exp.ArrayToString: _TEXT_LIST,
}


def _is_mixed_literal_array(array: exp.Array) -> bool:
    """True when a DuckDB list literal would reject these elements.

    Snowflake arrays are heterogeneous; a DuckDB list literal must be
    homogeneous, so `ARRAY_CONSTRUCT(1, 'two')` fails to convert. Mixing
    string and non-string literals is the case that actually breaks.
    """
    kinds = set()
    for item in array.expressions:
        if isinstance(item, exp.Literal):
            kinds.add("string" if item.is_string else "number")
        elif isinstance(item, exp.Boolean):
            kinds.add("boolean")
        elif isinstance(
            item,
            (
                exp.Placeholder,
                exp.ParseJSON,
                exp.ToVariant,
                exp.GetExtract,
                exp.JSONExtract,
            ),
        ):
            return True
        elif isinstance(item, exp.Cast) and item.to.this == exp.DataType.Type.VARIANT:
            return True
        elif isinstance(item, exp.Column):
            kinds.add("column")
    return len(kinds) > 1


def _needs_coercion(value: object) -> bool:
    if not isinstance(value, exp.Expression):
        return False
    if isinstance(value, exp.Array):
        # A homogeneous array literal is already a native list. A mixed one is
        # rewritten to json_array below, so it does need the cast.
        return _is_mixed_literal_array(value)
    if isinstance(value, exp.Unnest):
        return False
    if isinstance(value, exp.Cast) and value.to in (
        _JSON_LIST,
        _DOUBLE_LIST,
        _TEXT_LIST,
    ):
        return False
    return True


def _as_list(value: exp.Expression, target: exp.DataType) -> exp.Expression:
    """Cast an array argument to a DuckDB list.

    The value goes through `to_json` first. Casting a list straight to JSON[]
    re-parses each element as JSON, which fails outright on a native list of
    plain strings - `ARRAY_SIZE(SPLIT('a,b', ','))` died with "Malformed JSON".
    `to_json` normalises both representations to a JSON array first, so the
    cast then works whichever form the argument arrived in.
    """
    source = exp.Anonymous(this="to_json", expressions=[value.copy()])
    return exp.Cast(this=source, to=target.copy())


def _consumed_as_list(node: exp.Expression) -> bool:
    """Keep SQL NULL intact until an element operation has selected its result."""
    parent = node.parent
    while isinstance(parent, exp.Paren):
        parent = parent.parent
    return isinstance(parent, ELEMENT_OPERATIONS) or type(parent) in _LIST_TARGETS


def _writes_array(node: exp.Expression) -> bool:
    """Detect writes through CTEs, derived tables and conditional projections."""
    boundary = node.find_ancestor(
        exp.Insert,
        exp.Update,
        exp.Create,
        exp.Merge,
        exp.Where,
        exp.Having,
        exp.Qualify,
        exp.Is,
    )
    return isinstance(boundary, (exp.Insert, exp.Update, exp.Create, exp.Merge))


def preprocess_arrays(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Cast ARRAY arguments so DuckDB's list functions accept them."""
    if isinstance(expression, exp.Array):
        if _writes_array(expression) or _consumed_as_list(expression):
            # The bottom-up pass handles nested arrays before their container.
            return expression
        # Encode projections in the engine. A native list would coerce mixed
        # columns and lose the JSON number type for decimal elements on the wire.
        parent = expression.parent
        if isinstance(parent, exp.Alias):
            parent = parent.parent
        if isinstance(parent, exp.Select):
            return _call("json_array", *expression.expressions)
        if not _is_mixed_literal_array(expression):
            return expression
        # Build JSON directly rather than a list literal, which cannot hold
        # elements of different types.
        return exp.Anonymous(this="json_array", expressions=expression.expressions)

    target = _LIST_TARGETS.get(type(expression))
    if target is not None and _needs_coercion(expression.this):
        expression.set("this", _as_list(expression.this, target))
    return expression


def _call(name: str, *args: exp.Expr) -> exp.Anonymous:
    return exp.Anonymous(this=name, expressions=list(args))


_ELEMENT_LISTS = {
    "_snowduck_slice",
    "_snowduck_compact",
    "_snowduck_sort",
    "_snowduck_cat",
    "_snowduck_append",
    "_snowduck_prepend",
    "_snowduck_distinct",
    "_snowduck_bag",
    "list_reverse",
}


def _elements(value: exp.Expr) -> exp.Expression:
    """Keep SQL NULL separate from the JSON value null in constructor arguments."""
    value = value.unnest()
    if isinstance(value, exp.Array):
        return _call(
            "list_value", *(_call("to_json", item) for item in value.expressions)
        )
    if isinstance(value, exp.Anonymous) and value.name.lower() in _ELEMENT_LISTS:
        return value
    # A wildcard extraction retains JSON null, unlike CAST(raw AS JSON[]).
    # With a constant SQL NULL DuckDB infers JSON, so declare the list type.
    items = _call("json_extract", _call("to_json", value), exp.Literal.string("$[*]"))
    return exp.Cast(this=items, to=_JSON_LIST.copy())


def _transform_list(node: exp.Expression) -> exp.Expression:
    items = _elements(
        node.expressions[0] if isinstance(node, exp.ArrayIntersect) else node.this
    )
    if isinstance(node, exp.ArrayIntersect):
        call = _call(
            "_snowduck_bag", items, _elements(node.expressions[1]), exp.false()
        )
    elif isinstance(node, exp.ArrayExcept):
        call = _call("_snowduck_bag", items, _elements(node.expression), exp.true())
    elif isinstance(node, exp.ArrayDistinct):
        call = _call("_snowduck_distinct", items)
    elif isinstance(node, exp.ArrayReverse):
        call = _call("list_reverse", items)
    elif isinstance(node, (exp.ArrayAppend, exp.ArrayPrepend)):
        name = (
            "_snowduck_append"
            if isinstance(node, exp.ArrayAppend)
            else "_snowduck_prepend"
        )
        call = _call(name, items, _call("to_json", node.expression))
    elif isinstance(node, exp.ArraySlice):
        call = _call("_snowduck_slice", items, node.args["start"], node.args["end"])
    elif isinstance(node, exp.ArrayCompact):
        call = _call("_snowduck_compact", items)
    elif isinstance(node, exp.ArrayConcat):
        if len(node.expressions) != 1:
            raise ValueError("ARRAY_CAT expects two arrays")
        call = _call("_snowduck_cat", items, _elements(node.expressions[0]))
    else:
        asc = node.args.get("asc")
        first = node.args.get("nulls_first")
        if not all(arg is None or isinstance(arg, exp.Boolean) for arg in (asc, first)):
            raise ValueError("ARRAY_SORT requires literal boolean options")
        direction = "ASC" if asc is None or asc.this else "DESC"
        placement = "NULLS FIRST" if first is not None and first.this else "NULLS LAST"
        call = _call(
            "_snowduck_sort",
            items,
            exp.Literal.string(direction),
            exp.Literal.string(placement),
        )
    if _consumed_as_list(node):
        return call
    return _call("_snowduck_store_array" if _writes_array(node) else "to_json", call)


def array_aggregate(node: exp.Expr) -> exp.ArrayAgg | None:
    if isinstance(node, exp.Window):
        node = node.this
    if isinstance(node, exp.WithinGroup):
        node = node.this
    return node if isinstance(node, exp.ArrayAgg) else None


def lower_element_operation(node: exp.Expression) -> exp.Expression:
    """All arguments stay in the original order, including qmark placeholders."""
    if isinstance(node, exp.Array):
        if _writes_array(node) and not _consumed_as_list(node):
            return _call("_snowduck_store_array", _elements(node))
        return node
    if isinstance(node, exp.ArrayContains):
        if isinstance(node.expression, exp.Literal) and node.expression.is_string:
            raise ProgrammingError(
                msg="ARRAY_CONTAINS requires a VARIANT search value. Use TO_VARIANT(value).",
                errno=1044,
                sqlstate="42P13",
            )
        return _call("_snowduck_contains", node.expression, _elements(node.this))
    if isinstance(node, exp.ArrayPosition):
        return _call("_snowduck_position", node.expression, _elements(node.this))
    if isinstance(node, exp.ArrayOverlaps):
        return _call(
            "_snowduck_overlap", _elements(node.this), _elements(node.expression)
        )
    if isinstance(node, ARRAY_TRANSFORMS):
        return _transform_list(node)
    if (agg := array_aggregate(node)) is not None:
        if isinstance(node.parent, (exp.WithinGroup, exp.Window)) or not agg.args.get(
            "nulls_excluded"
        ):
            return node
        # A generated FILTER can evaluate the operand twice. Filter the list
        # once, after ordering and window evaluation, retaining JSON null.
        agg.set("nulls_excluded", False)
        return _call("_snowduck_array_agg", node.copy())
    if isinstance(node, exp.GetExtract):
        source = node.this.unnest()
        if isinstance(source, exp.Array) or (
            isinstance(source, exp.Anonymous) and source.name.lower() in _ELEMENT_LISTS
        ):
            return _call("_snowduck_element", _elements(node.this), node.expression)
        return _call("_snowduck_get", _call("to_json", node.this), node.expression)
    return node
