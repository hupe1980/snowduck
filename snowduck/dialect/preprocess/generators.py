"""Translate GENERATOR, sequence calls and scalar expressions to DuckDB."""

from snowflake.connector.errors import ProgrammingError
from sqlglot import exp

from ..context import DialectContext


def _numeric_type(
    precision: exp.Expression | None, scale: exp.Expression | None
) -> exp.DataType:
    """Keep NUMBER precision and scale in DuckDB DECIMAL arithmetic."""
    if precision is None:
        return exp.DataType.build("DECIMAL(38, 0)")

    def _int(node: exp.Expression | None, default: int) -> int:
        if isinstance(node, exp.Literal) and not node.is_string:
            try:
                return int(node.this)
            except (TypeError, ValueError):
                return default
        return default

    # DuckDB's DECIMAL tops out at precision 38, same as Snowflake's NUMBER.
    prec = min(_int(precision, 38), 38)
    return exp.DataType.build(f"DECIMAL({prec}, {_int(scale, 0)})")


def _numeric_args_from_list(
    args: list[exp.Expression],
) -> tuple[exp.Expression | None, exp.Expression | None]:
    """Read precision and scale after the optional format string."""
    numeric = [a for a in args if not (isinstance(a, exp.Literal) and a.is_string)]
    precision = numeric[0] if len(numeric) >= 1 else None
    scale = numeric[1] if len(numeric) >= 2 else None
    return precision, scale


def _apply_number_format(
    value: exp.Expression, fmt: exp.Expression | None
) -> exp.Expression:
    """Strip decorations for literal input masks without validating placement."""
    if not (isinstance(fmt, exp.Literal) and fmt.is_string):
        return value
    return exp.Anonymous(
        this="regexp_replace",
        expressions=[
            value,
            exp.Literal.string(r"[^0-9.\-]"),
            exp.Literal.string(""),
            exp.Literal.string("g"),
        ],
    )


def _width_bucket(expression: exp.WidthBucket) -> exp.Expression:
    """WIDTH_BUCKET(value, min, max, count) -> the 1-based bucket index.

    Values below `min` fall in bucket 0 and values at or above `max` in
    bucket count+1, matching Snowflake.
    """
    value = expression.this
    low = expression.args["min_value"]
    high = expression.args["max_value"]
    buckets = expression.args["num_buckets"]

    scaled = exp.Div(
        this=exp.Paren(this=exp.Sub(this=value.copy(), expression=low.copy())),
        expression=exp.Paren(this=exp.Sub(this=high.copy(), expression=low.copy())),
    )
    index = exp.Add(
        this=exp.Cast(
            this=exp.Anonymous(
                this="floor",
                expressions=[
                    exp.Mul(this=exp.Paren(this=scaled), expression=buckets.copy())
                ],
            ),
            to=exp.DataType.build("BIGINT"),
        ),
        expression=exp.Literal.number(1),
    )
    return exp.Case(
        ifs=[
            exp.If(
                this=exp.LT(this=value.copy(), expression=low.copy()),
                true=exp.Literal.number(0),
            ),
            exp.If(
                this=exp.GTE(this=value.copy(), expression=high.copy()),
                true=exp.Add(this=buckets.copy(), expression=exp.Literal.number(1)),
            ),
        ],
        default=index,
    )


_DATE_PRESERVING_UNITS = frozenset(
    {"DAY", "DAYOFMONTH", "WEEK", "WEEKISO", "MONTH", "QUARTER", "YEAR", "YEAROFWEEK"}
)


def _is_date_valued(node: exp.Expression | None) -> bool:
    """Recognize explicit DATE expressions. Column types may be unknown here."""
    if isinstance(node, (exp.Cast, exp.TryCast)):
        return bool(node.to and node.to.this == exp.DataType.Type.DATE)
    return isinstance(node, (exp.CurrentDate, exp.Date, exp.DateStrToDate))


def _date_add_result(expression: exp.DateAdd) -> exp.Expression:
    """Cast back to DATE when adding whole days or larger units to a known DATE."""
    unit = expression.args.get("unit")
    unit_name = (
        unit.name if isinstance(unit, exp.Expression) else str(unit or "")
    ).upper()
    if unit_name not in _DATE_PRESERVING_UNITS or not _is_date_valued(expression.this):
        return expression
    if isinstance(expression.parent, exp.Cast):
        return expression
    return exp.Cast(this=expression, to=exp.DataType.build("DATE"))


def preprocess_special_expressions(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Transform special expression types that aren't Anonymous functions."""

    if (
        isinstance(expression, exp.Drop)
        and str(expression.args.get("kind")).upper() == "FUNCTION"
    ):
        # Snowflake identifies a UDF by its signature (DROP FUNCTION f(VARCHAR));
        # a DuckDB macro is identified by name alone, and the signature is a
        # syntax error there.
        dropped = expression.copy()
        dropped.set("kind", "MACRO")
        dropped.set("expressions", None)
        return dropped

    if isinstance(expression, exp.ToNumber):
        # TO_NUMBER / TO_DECIMAL / TO_NUMERIC and their TRY_ variants, which
        # arrive as the same node with `safe` set.
        target = _numeric_type(
            expression.args.get("precision"), expression.args.get("scale")
        )
        value = _apply_number_format(expression.this, expression.args.get("format"))
        if expression.args.get("safe"):
            return exp.TryCast(this=value, to=target)
        return exp.Cast(this=value, to=target)

    if isinstance(expression, exp.DateAdd):
        return _date_add_result(expression)

    if isinstance(expression, exp.WidthBucket):
        return _width_bucket(expression)

    if isinstance(expression, exp.Space):
        # SPACE(n) -> REPEAT(' ', n) in DuckDB
        return exp.Anonymous(
            this="repeat",
            expressions=[exp.Literal.string(" "), expression.this],
        )

    if isinstance(expression, exp.ObjectInsert):
        # OBJECT_INSERT(obj, key, value) -> json_merge_patch(obj, json_object(key, value))
        obj_expr = expression.this
        key_expr = expression.args.get("key")
        val_expr = expression.args.get("value")
        if obj_expr and key_expr and val_expr:
            new_obj = exp.Anonymous(
                this="json_object", expressions=[key_expr, val_expr]
            )
            return exp.Anonymous(
                this="json_merge_patch", expressions=[obj_expr, new_obj]
            )

    return expression


def preprocess_bitwise(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Use xor() because DuckDB interprets ^ as exponentiation."""
    if isinstance(expression, exp.BitwiseXor):
        return exp.Anonymous(
            this="xor", expressions=[expression.this, expression.expression]
        )
    return expression


def preprocess_generator(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Validate generator options before SQLGlot emits DuckDB RANGE."""
    if not isinstance(expression, exp.Generator):
        return expression
    limit = expression.args.get("timelimit")
    if limit is not None and not isinstance(limit, exp.Null):
        raise ValueError(
            "GENERATOR TIMELIMIT is unsupported. Use ROWCOUNT for a deterministic fixture."
        )
    count = expression.args.get("rowcount")
    if count is None or isinstance(count, exp.Null):
        expression.set("rowcount", exp.Literal.number(0))
    elif not (isinstance(count, exp.Literal) and count.is_int and count.name.isdigit()):
        raise ProgrammingError(
            msg="GENERATOR ROWCOUNT requires a non-negative integer constant",
            errno=1046,
            sqlstate="22023",
        )
    return expression


def preprocess_seq_functions(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Rewrite sequence and scalar calls parsed as anonymous functions."""

    if isinstance(expression, exp.Anonymous):
        fname = expression.this.upper()
        if fname == "EQUAL_NULL":
            args = expression.expressions
            if len(args) == 2:
                return exp.NullSafeEQ(this=args[0], expression=args[1])

        elif fname == "BITAND":
            args = expression.expressions
            if len(args) == 2:
                return exp.BitwiseAnd(this=args[0], expression=args[1])

        elif fname == "BITOR":
            args = expression.expressions
            if len(args) == 2:
                return exp.BitwiseOr(this=args[0], expression=args[1])

        elif fname == "BITXOR":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="xor", expressions=args)

        elif fname == "BITNOT":
            args = expression.expressions
            if len(args) == 1:
                return exp.BitwiseNot(this=args[0])

        elif fname == "TO_BOOLEAN":
            args = expression.expressions
            if len(args) == 1:
                return exp.Cast(this=args[0], to=exp.DataType.build("BOOLEAN"))

        elif fname == "WIDTH_BUCKET":
            args = expression.expressions
            if len(args) == 4:
                expr, min_val, max_val, num_buckets = args
                expr_minus_min = exp.Paren(this=exp.Sub(this=expr, expression=min_val))
                max_minus_min = exp.Paren(
                    this=exp.Sub(this=max_val, expression=min_val)
                )
                numerator = exp.Mul(this=expr_minus_min, expression=num_buckets)
                bucket_position = exp.Div(this=numerator, expression=max_minus_min)
                normal_bucket = exp.Add(
                    this=exp.Floor(this=bucket_position),
                    expression=exp.Literal.number(1),
                )
                return exp.Case(
                    ifs=[
                        exp.If(
                            this=exp.LT(this=expr, expression=min_val),
                            true=exp.Literal.number(0),
                        ),
                        exp.If(
                            this=exp.GTE(this=expr, expression=max_val),
                            true=exp.Add(
                                this=num_buckets, expression=exp.Literal.number(1)
                            ),
                        ),
                    ],
                    default=normal_bucket,
                )

        elif fname == "TRUNCATE":
            args = expression.expressions
            return exp.Anonymous(this="trunc", expressions=args)

        elif fname == "STRTOK":
            args = expression.expressions
            if len(args) >= 2:
                return exp.Anonymous(this="split_part", expressions=args)

        elif fname == "ADD_MONTHS":
            args = expression.expressions
            if len(args) == 2:
                date_expr = args[0]
                months = args[1]
                interval = exp.Interval(this=months, unit=exp.Var(this="MONTH"))
                return exp.Add(this=date_expr, expression=interval)

        elif fname in ("SEQ1", "SEQ2", "SEQ4", "SEQ8"):
            # Transform to ROW_NUMBER() OVER () - 1
            window = exp.Window(
                this=exp.Anonymous(this="row_number"), over=exp.WindowSpec()
            )
            return exp.Sub(this=window, expression=exp.Literal.number(1))

        elif fname == "UNIFORM":
            # This integer approximation ignores the seed.
            args = expression.expressions
            if len(args) >= 2:
                min_val = args[0]
                max_val = args[1]
                range_len = exp.Add(
                    this=exp.Sub(this=max_val, expression=min_val),
                    expression=exp.Literal.number(1),
                )
                rand_scaled = exp.Mul(
                    this=exp.Anonymous(this="random"), expression=range_len
                )
                shifted = exp.Add(this=exp.Floor(this=rand_scaled), expression=min_val)
                return exp.Cast(this=shifted, to=exp.DataType.build("int"))

        # STRING FUNCTIONS
        elif fname == "INITCAP":
            pass

        elif fname == "SOUNDEX":
            pass

        elif fname == "CHARINDEX":
            args = expression.expressions
            if len(args) == 2:
                substr = args[0]
                string = args[1]
                return exp.Anonymous(this="strpos", expressions=[string, substr])
            elif len(args) == 3:
                substr = args[0]
                string = args[1]
                start = args[2]
                return exp.Anonymous(this="instr", expressions=[string, substr, start])

        elif fname == "TRANSLATE":
            args = expression.expressions
            if len(args) == 3:
                return exp.Anonymous(this="translate", expressions=args)

        elif fname == "SOUNDEX":
            pass

        elif fname == "REVERSE":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="reverse", expressions=args)

        elif fname == "REPEAT":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="repeat", expressions=args)

        elif fname == "ASCII":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="ascii", expressions=args)

        elif fname == "CHR":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="chr", expressions=args)

        elif fname == "UNICODE":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="unicode", expressions=args)

        elif fname == "STARTSWITH":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="starts_with", expressions=args)

        elif fname == "ENDSWITH":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="ends_with", expressions=args)

        # DATE/TIME CONSTRUCTION FUNCTIONS
        elif fname == "DATE_FROM_PARTS":
            args = expression.expressions
            if len(args) == 3:
                return exp.Anonymous(this="make_date", expressions=args)

        elif fname == "TIME_FROM_PARTS":
            args = expression.expressions
            if len(args) >= 3:
                # DuckDB make_time takes (hour, minute, second) - ignore nanoseconds
                return exp.Anonymous(this="make_time", expressions=args[:3])

        elif fname == "TIMESTAMP_FROM_PARTS":
            args = expression.expressions
            if len(args) >= 6:
                return exp.Anonymous(this="make_timestamp", expressions=args[:6])

        elif fname in ("TIMESTAMPADD", "TIMEADD"):
            args = expression.expressions
            if len(args) == 3:
                unit = args[0]
                amount = args[1]
                date_expr = args[2]
                if isinstance(unit, exp.Literal):
                    unit_str = unit.this.upper()
                elif isinstance(unit, exp.Var):
                    unit_str = unit.name.upper()
                else:
                    unit_str = "DAY"
                interval = exp.Interval(this=amount, unit=exp.Var(this=unit_str))
                return exp.Add(this=date_expr, expression=interval)

        elif fname == "TIMEDIFF":
            args = expression.expressions
            if len(args) == 3:
                return exp.DateDiff(unit=args[0], this=args[2], expression=args[1])

        # NUMERIC FUNCTIONS
        elif fname == "CBRT":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="cbrt", expressions=args)

        elif fname == "FACTORIAL":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="factorial", expressions=args)

        elif fname == "DEGREES":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="degrees", expressions=args)

        elif fname == "RADIANS":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="radians", expressions=args)

        elif fname == "PI":
            return exp.Anonymous(this="pi", expressions=[])

        # ARRAY FUNCTIONS
        elif fname == "ARRAY_CAT":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="list_concat", expressions=args)

        elif fname == "ARRAY_APPEND":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="list_append", expressions=args)

        elif fname == "ARRAY_PREPEND":
            # DuckDB takes the element first.
            args = expression.expressions
            if len(args) == 2:
                array = args[0]
                elem = args[1]
                return exp.Anonymous(this="list_prepend", expressions=[elem, array])

        elif fname == "ARRAY_SORT":
            args = expression.expressions
            if len(args) >= 1:
                return exp.Anonymous(this="list_sort", expressions=[args[0]])

        elif fname == "ARRAY_REVERSE":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="list_reverse", expressions=args)

        elif fname == "ARRAY_MIN":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="list_min", expressions=args)

        elif fname == "ARRAY_MAX":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="list_max", expressions=args)

        elif fname in ("ARRAY_SUM", "ARRAY_AGG_SUM"):
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="list_sum", expressions=args)

        elif fname in ("ARRAY_AVG", "ARRAY_AGG_AVG"):
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="list_avg", expressions=args)

        elif fname == "ARRAYS_OVERLAP":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="list_has_any", expressions=args)

        # JSON / OBJECT FUNCTIONS
        elif fname == "OBJECT_KEYS":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="json_keys", expressions=args)

        elif fname == "TO_JSON":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="to_json", expressions=args)

        elif fname == "TO_VARIANT":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="to_json", expressions=args)

        elif fname == "CHECK_JSON":
            args = expression.expressions
            if len(args) == 1:
                json_valid = exp.Anonymous(this="json_valid", expressions=args)
                return exp.Case(
                    ifs=[
                        exp.If(
                            this=json_valid,
                            true=exp.Null(),
                        )
                    ],
                    default=exp.Literal.string("Invalid JSON"),
                )

        # AGGREGATE FUNCTIONS
        elif fname == "ANY_VALUE":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="any_value", expressions=args)

        elif fname == "BITAND_AGG":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="bit_and", expressions=args)

        elif fname == "BITOR_AGG":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="bit_or", expressions=args)

        elif fname == "BITXOR_AGG":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="bit_xor", expressions=args)

        elif fname == "BOOLAND_AGG":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="bool_and", expressions=args)

        elif fname == "BOOLOR_AGG":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="bool_or", expressions=args)

        elif fname == "KURTOSIS":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="kurtosis", expressions=args)

        elif fname == "SKEW":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="skewness", expressions=args)

        elif fname == "COVAR_POP":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="covar_pop", expressions=args)

        elif fname == "COVAR_SAMP":
            args = expression.expressions
            if len(args) == 2:
                return exp.Anonymous(this="covar_samp", expressions=args)

        # HASH FUNCTIONS
        elif fname == "HASH":
            args = expression.expressions
            return exp.Anonymous(this="hash", expressions=args)

        elif fname == "MD5_NUMBER_LOWER64":
            # This fallback approximates MD5_NUMBER_LOWER64 with DuckDB hash.
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="hash", expressions=args)

        # MISCELLANEOUS FUNCTIONS
        elif fname == "IFF":
            args = expression.expressions
            if len(args) == 3:
                return exp.If(this=args[0], true=args[1], false=args[2])

        elif fname == "NVL":
            args = expression.expressions
            if len(args) == 2:
                return exp.Coalesce(this=args[0], expressions=[args[1]])

        elif fname == "NVL2":
            args = expression.expressions
            if len(args) == 3:
                condition = exp.Not(this=exp.Is(this=args[0], expression=exp.Null()))
                return exp.If(this=condition, true=args[1], false=args[2])

        elif fname == "ZEROIFNULL":
            args = expression.expressions
            if len(args) == 1:
                return exp.Coalesce(this=args[0], expressions=[exp.Literal.number(0)])

        elif fname == "NULLIFZERO":
            args = expression.expressions
            if len(args) == 1:
                return exp.Nullif(this=args[0], expression=exp.Literal.number(0))

        elif fname in ("TO_DECIMAL", "TO_NUMERIC"):
            # SQLGlot can leave TO_NUMBER aliases as anonymous calls.
            args = expression.expressions
            if len(args) >= 1:
                precision, scale = _numeric_args_from_list(args[1:])
                return exp.Cast(this=args[0], to=_numeric_type(precision, scale))

        elif fname in ("TRY_TO_DECIMAL", "TRY_TO_NUMERIC"):
            args = expression.expressions
            if len(args) >= 1:
                precision, scale = _numeric_args_from_list(args[1:])
                return exp.TryCast(this=args[0], to=_numeric_type(precision, scale))

        elif fname == "TRY_TO_NUMBER":
            args = expression.expressions
            if len(args) >= 1:
                precision, scale = _numeric_args_from_list(args[1:])
                return exp.TryCast(this=args[0], to=_numeric_type(precision, scale))

        elif fname == "TRY_TO_DATE":
            args = expression.expressions
            if len(args) >= 1:
                return exp.TryCast(this=args[0], to=exp.DataType.build("DATE"))

        elif fname == "TRY_TO_TIMESTAMP":
            args = expression.expressions
            if len(args) >= 1:
                return exp.TryCast(this=args[0], to=exp.DataType.build("TIMESTAMP"))

        elif fname == "TRY_TO_BOOLEAN":
            args = expression.expressions
            if len(args) == 1:
                return exp.TryCast(this=args[0], to=exp.DataType.build("BOOLEAN"))

        # BASE64 ENCODING FUNCTIONS
        elif fname == "BASE64_ENCODE":
            args = expression.expressions
            if len(args) == 1:
                encode_call = exp.Anonymous(this="encode", expressions=args)
                return exp.Anonymous(this="base64", expressions=[encode_call])

        elif fname == "BASE64_DECODE_STRING":
            args = expression.expressions
            if len(args) == 1:
                from_base64_call = exp.Anonymous(this="from_base64", expressions=args)
                return exp.Anonymous(this="decode", expressions=[from_base64_call])

        elif fname == "BASE64_DECODE_BINARY":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="from_base64", expressions=args)

        # ADDITIONAL ARRAY FUNCTIONS
        elif fname == "ARRAY_EXCEPT":
            args = expression.expressions
            if len(args) == 2:
                arr1 = args[0]
                arr2 = args[1]
                lambda_param = exp.Identifier(this="x")
                list_contains_call = exp.Anonymous(
                    this="list_contains", expressions=[arr2, lambda_param]
                )
                negated = exp.Not(this=list_contains_call)
                lambda_expr = exp.Lambda(this=negated, expressions=[lambda_param])
                return exp.Anonymous(
                    this="list_filter", expressions=[arr1, lambda_expr]
                )

        elif fname == "ARRAY_INTERSECTION":
            args = expression.expressions
            if len(args) == 2:
                arr1 = args[0]
                arr2 = args[1]
                lambda_param = exp.Identifier(this="x")
                list_contains_call = exp.Anonymous(
                    this="list_contains", expressions=[arr2, lambda_param]
                )
                lambda_expr = exp.Lambda(
                    this=list_contains_call, expressions=[lambda_param]
                )
                return exp.Anonymous(
                    this="list_filter", expressions=[arr1, lambda_expr]
                )

        elif fname == "ARRAY_DISTINCT":
            args = expression.expressions
            if len(args) == 1:
                return exp.Anonymous(this="list_distinct", expressions=args)

        # SHA HASH FUNCTIONS
        elif fname == "SHA2":
            args = expression.expressions
            if len(args) >= 1:
                str_expr = args[0]
                blob_cast = exp.Cast(this=str_expr, to=exp.DataType.build("BLOB"))
                return exp.Anonymous(this="sha256", expressions=[blob_cast])

        elif fname == "SHA1":
            args = expression.expressions
            if len(args) == 1:
                str_expr = args[0]
                blob_cast = exp.Cast(this=str_expr, to=exp.DataType.build("BLOB"))
                return exp.Anonymous(this="sha1", expressions=[blob_cast])

        # HEX ENCODING FUNCTIONS
        elif fname == "HEX_ENCODE":
            args = expression.expressions
            if len(args) >= 1:
                str_expr = args[0]
                blob_cast = exp.Cast(this=str_expr, to=exp.DataType.build("BLOB"))
                return exp.Anonymous(this="hex", expressions=[blob_cast])

        elif fname == "HEX_DECODE_STRING":
            args = expression.expressions
            if len(args) >= 1:
                hex_expr = args[0]
                unhex_result = exp.Anonymous(this="unhex", expressions=[hex_expr])
                return exp.Cast(this=unhex_result, to=exp.DataType.build("VARCHAR"))

        elif fname == "HEX_DECODE_BINARY":
            args = expression.expressions
            if len(args) >= 1:
                return exp.Anonymous(this="unhex", expressions=[args[0]])

    return expression
