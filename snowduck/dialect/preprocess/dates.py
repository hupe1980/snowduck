"""Apply session calendar rules, time zone conversions and date literal casts.

DuckDB requires explicit type casts for string literals in date functions,
while Snowflake performs implicit conversion. This module adds the necessary
CAST expressions to ensure compatibility.
"""

import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlglot import exp
from sqlglot.dialects.snowflake import Snowflake

from ..context import DialectContext

# Snowflake accepts a numeric UTC offset written with a space and no colon
# ("2024-01-15 10:11:12 +0200"), which is how its own exports and
# TO_TIMESTAMP_TZ render one. DuckDB reads the offset as a timezone *name* and
# fails with "Unknown TimeZone '+0200'", so the literal is normalised to the
# ISO spelling it does understand.
_UTC_OFFSET = re.compile(
    r"^(?P<stamp>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)"
    r"\s*(?P<sign>[+-])(?P<hours>\d{2}):?(?P<minutes>\d{2})$"
)


def _normalise_utc_offset(value: str) -> str:
    match = _UTC_OFFSET.match(value.strip())
    if match is None:
        return value
    return (
        f"{match.group('stamp')}{match.group('sign')}"
        f"{match.group('hours')}:{match.group('minutes')}"
    )


def preprocess_timestamp_literals(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Rewrite timestamp literals whose UTC offset DuckDB cannot read."""
    if isinstance(expression, exp.Literal) and expression.is_string:
        text = str(expression.this)
        normalised = _normalise_utc_offset(text)
        if normalised != text:
            return exp.Literal.string(normalised)
    return expression


def _looks_like_date(value: str) -> bool:
    """Check if a string literal looks like a date."""
    # Common date patterns: YYYY-MM-DD, YYYY/MM/DD, DD-MON-YYYY, etc.
    patterns = [
        r"^\d{4}-\d{2}-\d{2}$",  # 2024-01-15
        r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}",  # 2024-01-15T12:00 or 2024-01-15 12:00
        r"^\d{4}/\d{2}/\d{2}$",  # 2024/01/15
        r"^\d{2}-[A-Z]{3}-\d{4}$",  # 15-JAN-2024
    ]
    return any(re.match(p, value, re.IGNORECASE) for p in patterns)


def _cast_to_date(expr: exp.Expression) -> exp.Expression:
    """Wrap expression in CAST to DATE if it's a string literal that looks like a date."""
    if isinstance(expr, exp.Literal) and expr.is_string:
        if _looks_like_date(expr.this):
            return exp.Cast(this=expr, to=exp.DataType.build("DATE"))
    return expr


def _cast_to_timestamp(expr: exp.Expression) -> exp.Expression:
    """Wrap expression in CAST to TIMESTAMP if it's a string literal that looks like a date/time."""
    if isinstance(expr, exp.Literal) and expr.is_string:
        if _looks_like_date(expr.this):
            return exp.Cast(this=expr, to=exp.DataType.build("TIMESTAMP"))
    return expr


_WEEK_PARTS: dict[type[exp.Expression], str] = {
    exp.Week: "WEEK",
    exp.WeekOfYear: "WEEKISO",
    exp.YearOfWeek: "YEAROFWEEK",
    exp.YearOfWeekIso: "YEAROFWEEKISO",
    exp.DayOfWeek: "DAYOFWEEK",
    exp.DayOfWeekIso: "DAYOFWEEKISO",
}
_ISO_PARTS = {"WEEKISO": "week", "YEAROFWEEKISO": "isoyear", "DAYOFWEEKISO": "isodow"}
_WEEK_OPS = (exp.DateTrunc, exp.TimestampTrunc, exp.LastDay, exp.DateDiff)


def _call(name: str, *args: exp.Expression) -> exp.Anonymous:
    return exp.Anonymous(this=name, expressions=list(args))


def _date(value: exp.Expression) -> exp.Expression:
    if isinstance(value, (exp.Null, exp.Placeholder)):
        return exp.cast(value, "DATE")
    return _cast_to_date(value)


def _week(node: exp.Expression, context: DialectContext) -> exp.Expression | None:
    part = _WEEK_PARTS.get(type(node))
    if isinstance(node, exp.Extract):
        raw = node.this.name.upper()
        part = Snowflake.DATE_PART_MAPPING.get(raw, raw)
        if part not in _WEEK_PARTS.values():
            return None
    elif isinstance(node, _WEEK_OPS):
        unit = node.args.get("unit")
        if (
            not unit
            or Snowflake.DATE_PART_MAPPING.get(unit.name.upper(), unit.name.upper())
            != "WEEK"
        ):
            return None
    elif not part:
        return None

    value = _date(node.expression if isinstance(node, exp.Extract) else node.this)
    if part in _ISO_PARTS:
        return _call(_ISO_PARTS[part], value)
    start = int(context.session_parameters.get("WEEK_START", "0"))
    first = start or 1
    if part == "DAYOFWEEK":
        if not start:
            return _call("dayofweek", value)
        return (_call("isodow", value) + (7 - first)) % 7 + 1

    def boundary(day: exp.Expression) -> exp.Anonymous:
        # DuckDB anchors full-week buckets on a Monday.
        return _call(
            "time_bucket",
            exp.Interval(this=exp.Literal.string("7"), unit=exp.Var(this="DAY")),
            day,
            exp.Interval(
                this=exp.Literal.string(str(first - 1)), unit=exp.Var(this="DAY")
            ),
        )

    if isinstance(node, exp.DateDiff):
        return _call(
            "date_diff",
            exp.Literal.string("week"),
            boundary(_date(node.expression)),
            boundary(value),
        )
    if isinstance(node, exp.LastDay):
        return exp.cast(boundary(value), "DATE") + 6
    if isinstance(node, (exp.TimestampTrunc, exp.DateTrunc)):
        return boundary(value)

    if context.session_parameters.get("WEEK_OF_YEAR_POLICY") == "1":
        if part == "YEAROFWEEK":
            return _call("year", value)
        return _call("_snowduck_january_week", value, exp.Literal.number(first))
    if first == 1:
        return _call("isoyear" if part == "YEAROFWEEK" else "week", value)
    # The fourth day lies in the year containing a majority of this week.
    fourth = exp.cast(boundary(value), "DATE") + 3
    if part == "YEAROFWEEK":
        return _call("year", fourth)
    return exp.IntDiv(
        this=_call("dayofyear", fourth) + 6, expression=exp.Literal.number(7)
    )


def validate_zone(zone: str) -> None:
    try:
        ZoneInfo(zone)
    except (ValueError, ZoneInfoNotFoundError):
        raise ValueError(
            f"Unknown time zone {zone!r}. Use an IANA name such as Europe/Berlin."
        ) from None


def _convert_zone(node: exp.ConvertTimezone) -> exp.Expression:
    source = node.args.get("source_tz")
    target = node.args["target_tz"]
    stamp = node.args["timestamp"]
    for zone in (source, target):
        if isinstance(zone, exp.Literal) and zone.is_string:
            validate_zone(zone.this)
    if source is not None:
        # Keep qmark bindings in Snowflake order even though timezone() nests
        # the source call inside the target call.
        return _call("_snowduck_convert_zone", source, target, stamp)
    if isinstance(target, exp.Null):
        return exp.If(
            this=exp.false(), true=exp.cast(stamp, "TIMESTAMPTZ"), false=exp.Null()
        )
    instant = exp.cast(stamp, "TIMESTAMPTZ", dialect="duckdb")
    parent = node.parent
    if (
        isinstance(parent, exp.Cast)
        and parent.to.this
        in (exp.DataType.Type.TIMESTAMPNTZ, exp.DataType.Type.TIMESTAMP)
    ) or (
        isinstance(parent, exp.Anonymous)
        and parent.name.upper() in ("TO_TIMESTAMP_NTZ", "TRY_TO_TIMESTAMP_NTZ")
    ):
        return _call("timezone", target, instant)
    if not isinstance(target, exp.Literal) or not target.is_string:
        raise ValueError(
            "Use a literal target zone for two-argument CONVERT_TIMEZONE or specify both zones"
        )
    # TIMESTAMPTZ carries the instant. The projected Arrow column carries the zone.
    return instant


def display_zone(node: exp.Expr) -> str | None:
    if isinstance(node, exp.ConvertTimezone) and node.args.get("source_tz") is None:
        target = node.args["target_tz"]
        if not isinstance(target, exp.Literal):
            return None
        return str(target.this)
    elif (
        isinstance(node, exp.Cast)
        and node.to.this == exp.DataType.Type.TIMESTAMPTZ
        and isinstance(node.this, exp.Literal)
    ):
        offset = _UTC_OFFSET.match(str(node.this.this).strip())
        if not offset:
            return None
        return offset.expand(r"\g<sign>\g<hours>:\g<minutes>")
    else:
        return None


def projection_zones(query: exp.Expr, width: int) -> dict[int, str]:
    """Recover the zone of each directly projected timestamp by position."""
    if not isinstance(query, exp.Select):
        return {}
    zones = {}
    for i, expr in enumerate(query.expressions):
        node = expr.unalias().unnest()
        zone = display_zone(node)
        if zone is None:
            continue
        if any(col.is_star for col in query.expressions[:i]):
            if any(col.is_star for col in query.expressions[i + 1 :]):
                raise ValueError("Use explicit columns around CONVERT_TIMEZONE")
            i += width - len(query.expressions)
        zones[i] = zone
    return zones


def preprocess_date_functions(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Transform date functions to cast string literals to DATE.

    Snowflake implicitly converts string literals to DATE/TIMESTAMP in date functions,
    but DuckDB requires explicit CAST. This preprocessor adds the necessary casts.
    """

    if isinstance(expression, exp.ConvertTimezone):
        return _convert_zone(expression)
    if isinstance(expression, exp.CurrentTimezone):
        return _call("current_setting", exp.Literal.string("TimeZone"))
    week = _week(expression, context)
    if week is not None:
        return week

    if isinstance(
        expression,
        (
            exp.Year,
            exp.Month,
            exp.Day,
            exp.DayOfYear,
            exp.Quarter,
        ),
    ):
        if expression.this:
            expression.set("this", _cast_to_date(expression.this))
        return expression

    # LastDay - takes date as first arg
    if isinstance(expression, exp.LastDay):
        if expression.this:
            expression.set("this", _cast_to_date(expression.this))
        return expression

    # MonthsBetween - takes two dates
    if isinstance(expression, exp.MonthsBetween):
        if expression.this:
            expression.set("this", _cast_to_date(expression.this))
        if expression.expression:
            expression.set("expression", _cast_to_date(expression.expression))
        return expression

    # AddMonths - date is first arg (handled specially later because of interval transform)
    if isinstance(expression, exp.AddMonths):
        if expression.this:
            expression.set("this", _cast_to_date(expression.this))
        return expression

    # TimestampTrunc (DATE_TRUNC) - second arg is the date/timestamp
    if isinstance(expression, exp.TimestampTrunc):
        if expression.this:
            expression.set("this", _cast_to_timestamp(expression.this))
        return expression

    # TimeTrunc - second arg is the time
    if isinstance(expression, exp.TimeTrunc):
        if expression.this:
            expression.set("this", _cast_to_timestamp(expression.this))
        return expression

    # DateDiff - needs special handling for time-based units (hour, minute, second)
    # to cast arguments to TIMESTAMP instead of DATE
    if isinstance(expression, exp.DateDiff):
        unit = expression.args.get("unit")
        unit_str = ""
        if isinstance(unit, exp.Var):
            unit_str = unit.this.upper()
        elif isinstance(unit, exp.Literal):
            unit_str = unit.this.upper()

        # For time-based units, cast to TIMESTAMP to preserve time component
        time_units = (
            "HOUR",
            "MINUTE",
            "SECOND",
            "MILLISECOND",
            "MICROSECOND",
            "NANOSECOND",
        )
        if unit_str in time_units:
            if expression.this:
                expression.set("this", _cast_to_timestamp(expression.this))
            if expression.expression:
                expression.set("expression", _cast_to_timestamp(expression.expression))
        else:
            # For date-based units, cast to DATE
            if expression.this:
                expression.set("this", _cast_to_date(expression.this))
            if expression.expression:
                expression.set("expression", _cast_to_date(expression.expression))
        return expression

    # Extract - date is the expression arg
    if isinstance(expression, exp.Extract):
        if expression.expression:
            expression.set("expression", _cast_to_date(expression.expression))
        return expression

    # Handle Anonymous functions for HOUR, MINUTE, SECOND, DAYNAME, MONTHNAME, etc.
    if isinstance(expression, exp.Anonymous):
        fname = expression.this.upper()

        # Date part extraction functions
        if fname in ("HOUR", "MINUTE", "SECOND"):
            args = list(expression.expressions)
            if args and isinstance(args[0], exp.Literal) and args[0].is_string:
                if _looks_like_date(args[0].this):
                    args[0] = _cast_to_timestamp(args[0])
                    expression.set("expressions", args)
            return expression

        # Date name functions
        if fname in ("DAYNAME", "MONTHNAME"):
            args = list(expression.expressions)
            if args and isinstance(args[0], exp.Literal) and args[0].is_string:
                if _looks_like_date(args[0].this):
                    args[0] = _cast_to_date(args[0])
                    expression.set("expressions", args)
            return expression

        # NEXT_DAY, PREVIOUS_DAY - first arg is date
        if fname in ("NEXT_DAY", "PREVIOUS_DAY"):
            args = list(expression.expressions)
            if args and isinstance(args[0], exp.Literal) and args[0].is_string:
                if _looks_like_date(args[0].this):
                    args[0] = _cast_to_date(args[0])
                    expression.set("expressions", args)
            return expression

        # TIME_SLICE - first arg is date/timestamp
        if fname == "TIME_SLICE":
            args = list(expression.expressions)
            if args and isinstance(args[0], exp.Literal) and args[0].is_string:
                if _looks_like_date(args[0].this):
                    args[0] = _cast_to_timestamp(args[0])
                    expression.set("expressions", args)
            return expression

    return expression
