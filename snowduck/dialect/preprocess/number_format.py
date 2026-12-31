"""Fixed-position Snowflake numeric TO_CHAR and TO_VARCHAR models."""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache
from typing import TYPE_CHECKING, cast

import sqlglot
from snowflake.connector.errors import ProgrammingError
from sqlglot import exp

if TYPE_CHECKING:
    from ..context import DialectContext

# Only these tokens can become part of a SQL template. Normalize G and D
# before matching. MI has two input characters but one output position.
_FIXED = re.compile(
    r"(?P<compact>FM)?(?P<before>S|MI)?(?P<blank>B)?(?P<currency>\$)?"
    r"(?P<whole>[09]+(?:,[09]+)*)?(?:\.(?P<fraction>[09]*))?(?P<after>S|MI)?"
)
_CALENDAR = re.compile(r"YYYY|YYY|YY|MM|MON|DD|DY|HH|SS|FF|TZ[HM]|AM|PM")


@dataclass(frozen=True)
class Mask:
    whole: str
    fraction: str | None
    before: str
    after: str
    blank: bool
    currency: bool
    compact: bool

    @classmethod
    def parse(cls, model: str) -> Mask:
        match = _FIXED.fullmatch(model.replace("D", ".").replace("G", ","))
        if (
            not match
            or not (match["whole"] or match["fraction"])
            or (match["before"] and match["after"])
        ):
            raise ProgrammingError(
                msg="Invalid or unsupported numeric format model", errno=100138
            )
        return cls(
            match["whole"] or "",
            match["fraction"],
            match["before"] or "",
            match["after"] or "",
            bool(match["blank"]),
            bool(match["currency"]),
            bool(match["compact"]),
        )


def _integer(mask: Mask) -> str:
    digits = "ltrim(p[1], '-')"
    slots = mask.whole.replace(",", "")
    # Once the first mandatory position prints, later zeros are significant.
    if "0" in slots:
        minimum = len(slots) - slots.index("0")
        width = (
            str(minimum)
            if minimum == len(slots)
            else f"greatest(length({digits}), {minimum})::int"
        )
        digits = f"lpad({digits}, {width}, '0')"
    elif mask.blank or not slots:
        digits = f"if({digits} = '0', '', {digits})"

    if "," not in mask.whole:
        return digits

    # Negative offsets count from the units digit. DuckDB clips each slice
    # to the available digits, including the partially filled first group.
    pieces: list[str] = []
    offset = 0
    for group in reversed(mask.whole.split(",")):
        if offset:
            pieces.append(f"if(length({digits}) > {offset}, ',', '')")
        offset += len(group)
        pieces.append(f"substr({digits}, -{offset}, {len(group)})")
    return " || ".join(reversed(pieces))


def _fraction(slots: str) -> str:
    digits = "rtrim(coalesce(p[2], ''), '0')"
    minimum = slots.rfind("0") + 1
    if minimum == len(slots):
        return f"rpad(coalesce(p[2], ''), {minimum}, '0')"
    if minimum:
        digits = f"rpad({digits}, greatest(length({digits}), {minimum})::int, '0')"
    return f"rpad({digits}, {len(slots)}, ' ')"


@lru_cache(maxsize=128)
def _template(model: str) -> exp.Expression:
    mask = Mask.parse(model)
    width = len(mask.whole) + int(mask.currency)
    scale = len(mask.fraction or "")
    capacity = len(mask.whole.replace(",", ""))
    overflow = (
        f"length(ltrim(p[1], '-')) > {capacity}"
        if capacity
        else "ltrim(p[1], '-') <> '0'"
    )
    hashes = mask.whole.replace("9", "#").replace("0", "#")
    digits = _integer(mask)
    if mask.fraction is not None:
        width += scale + 1
        hashes += "." + "#" * scale
        digits += f" || '.' || {_fraction(mask.fraction)}"

    body = f"if({overflow}, '{hashes}', {digits})"
    if mask.currency:
        body = f"'$' || {body}"
    positive = "+" if "S" in (mask.before, mask.after) else " "
    sign = f"if(starts_with(p[1], '-'), '-', '{positive}')"
    if mask.after:
        body = f"{body} || {sign}"
    elif mask.before != "MI":
        body = f"{sign} || {body}"
    # A leading MI stays at the left edge, unlike a leading S.
    if mask.before == "MI":
        body = f"{sign} || lpad({body}, {width}, ' ')"
    else:
        body = f"lpad({body}, {width + 1}, ' ')"
    if mask.compact:
        body = f"replace({body}, ' ', '')"

    # One single-element list per row lets the native vectorized lambda use
    # the rounded digits many times while evaluating a bound expression once.
    # Fixed-point digits never pass through a float or an intermediate scale.
    sql = (
        f"list_transform([str_split(cast(round(?, {scale}) as varchar), '.')], "
        f"lambda p: if(p is null, null, {body}))[1]"
    )
    return cast(exp.Expression, sqlglot.parse_one(sql, read="duckdb"))


def preprocess_number_formats(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    if not isinstance(expression, exp.ToChar):
        return expression
    fmt = expression.args.get("format")
    if not isinstance(fmt, exp.Literal) or not fmt.is_string:
        return expression

    value = expression.this
    model = fmt.name.upper()
    # Typed temporal calls are TimeToStr. Keep the existing route for bare
    # calendar columns and binary encodings without swallowing bad masks.
    if not value.is_number and (
        model in {"MI", "BASE64", "HEX", "UTF-8"}
        or (
            _CALENDAR.search(model)
            and not re.search("[09]", re.sub("FF[0-9]", "FF", model))
        )
    ):
        return expression
    if len(model) > 128:
        raise ProgrammingError(msg="Numeric format model is too long", errno=100138)
    if isinstance(value, exp.Null):
        raise ProgrammingError(
            msg="TO_CHAR requires a typed numeric argument for this format", errno=939
        )
    if model == "TM9":
        return exp.Cast(this=value, to=exp.DataType.build("VARCHAR"))

    tree = _template(model).copy()
    slot = tree.find(exp.Placeholder)
    assert slot is not None
    slot.replace(value)
    return tree
