"""Exact fixed-point ratios and lazy division guards for Snowflake SQL."""

from __future__ import annotations

import re
from typing import NamedTuple

from sqlglot import exp

from ..context import RatioLookup
from .ratio_sources import Bindings, decimal_type, ratio_sources


class Fixed(NamedTuple):
    precision: int
    scale: int
    units: int | None = None  # signed, unscaled integer. None means SQL NULL.


def rounded(n: int, d: int) -> int:
    """Nearest integer with ties away from zero, including negative divisors."""
    q, r = divmod(abs(n), abs(d))
    return (-1 if (n < 0) != (d < 0) else 1) * (q + (2 * r >= abs(d)))


def constant(node: exp.Expr) -> Fixed | None:
    node = node.unnest()
    if isinstance(node, exp.Null):
        return Fixed(18, 0, None)
    if isinstance(node, exp.Literal) and not node.is_string:
        if not re.fullmatch(r"[0-9]+(?:\.[0-9]*)?|\.[0-9]+", node.name):
            return None  # exponential notation is FLOAT
        whole, _, digits = node.name.partition(".")
        whole, digits = whole.lstrip("0"), digits.rstrip("0")
        p = max(1, len(whole)) + len(digits)
        if p <= 38:
            return Fixed(p, len(digits), int(whole + digits or "0"))
    if isinstance(node, exp.Neg) and (value := constant(node.this)):
        return value._replace(units=-value.units if value.units is not None else None)
    if isinstance(node, exp.Cast) and (target := decimal_type(node)):
        inner = node.this
        if (
            isinstance(inner, exp.Literal)
            and inner.is_string
            and re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]*)?", inner.name)
        ):
            token = exp.Literal.number(inner.name.lstrip("+-"))
            inner = exp.Neg(this=token) if inner.name.startswith("-") else token
        if value := constant(inner):
            p, s = target
            if value.units is None:
                return Fixed(p, s)
            units = rounded(value.units * 10**s, 10**value.scale)
            if abs(units) < 10**p:
                return Fixed(p, s, units)
            # Let DuckDB evaluate overflowing casts only on the chosen branch.
    if isinstance(node, exp.Nullif):
        a, b = constant(node.this), constant(node.expression)
        if a and b:
            if (
                a.units is not None
                and b.units is not None
                and (a.units * 10**b.scale == b.units * 10**a.scale)
            ):
                return a._replace(units=None)
            return a
    return None


def shape(a: Fixed, b: Fixed) -> tuple[int, int]:
    scale = max(a.scale, min(a.scale + 6, 12))
    return min(38, a.precision - a.scale + b.scale + scale), scale


def decimal(node: exp.Expression, precision: int, scale: int) -> exp.Cast:
    return exp.Cast(this=node, to=exp.DataType.build(f"DECIMAL({precision},{scale})"))


def folded(a: Fixed, b: Fixed, mode: int) -> exp.Expression:
    p, s = shape(a, b)
    value: exp.Expression
    if a.units is None or (b.units is None and mode != 2):
        value = exp.Null()
    elif b.units == 0 and mode == 0:
        value = exp.Anonymous(
            this="error", expressions=[exp.Literal.string("Division by zero")]
        )
    else:
        units = (
            rounded(a.units * 10 ** (s + b.scale - a.scale), b.units) if b.units else 0
        )
        # A string cast keeps overflow lazy, and avoids DuckDB's HUGEINT -> DOUBLE
        # fallback for a bare decimal token with too many leading digits.
        integer, fraction = divmod(abs(units), 10**s)
        token = f"{'-' if units < 0 else ''}{integer}.{fraction:0{s}d}"
        value = exp.Literal.string(token)
    return decimal(value, p, s)


def _unscaled(node: exp.Expr, columns: Bindings) -> tuple[Fixed, exp.Expression] | None:
    node = node.unnest()
    value = constant(node)
    raw: exp.Expr
    if value:
        raw = exp.Literal.number(value.units) if value.units is not None else exp.Null()
        return value, exp.cast(raw, "HUGEINT", dialect="duckdb")
    if isinstance(node, exp.Cast):
        dtype = decimal_type(node)
    elif isinstance(node, exp.Column):
        dtype = columns.get((node.table.upper(), node.name.upper()))
    elif isinstance(node, exp.Neg):
        inner = _unscaled(node.this, columns)
        return (inner[0], exp.Neg(this=inner[1])) if inner else None
    elif isinstance(node, exp.Nullif):
        inner = _unscaled(node.this, columns)
        dtype = (inner[0].precision, inner[0].scale) if inner else None
    else:
        return None
    if not dtype:
        return None
    p, s = dtype
    raw = node
    if s and p + s <= 38:
        factor = decimal(exp.Literal.number(10**s), 18 if p + s <= 18 else 38, 0)
        raw = exp.Mul(this=node, expression=factor)
    elif s:
        # A scaled DECIMAL product could overflow before the final cast.
        raw = exp.Anonymous(
            this="replace",
            expressions=[
                exp.cast(node, "VARCHAR"),
                exp.Literal.string("."),
                exp.Literal.string(""),
            ],
        )
    return Fixed(p, s), exp.cast(raw, "HUGEINT", dialect="duckdb")


def _column_ratio(
    lhs: exp.Expression,
    rhs: exp.Expression,
    mode: int,
    columns: Bindings,
) -> exp.Expression:
    a, b = _unscaled(lhs, columns), _unscaled(rhs, columns)
    if not a or not b:
        return exp.Anonymous(
            this="_snowduck_ratio", expressions=[lhs, rhs, exp.Literal.number(mode)]
        )
    left, x = a
    right, y = b
    p, s = shape(left, right)
    shift = s + right.scale - left.scale
    if max(left.precision + shift, right.precision) <= 19:
        path = "narrow"
    elif left.precision + shift <= 38:
        path = "direct"
    elif right.precision + shift <= 38:
        path = "remainder"
    else:
        chunks = (shift + 17) // 18
        path = f"wide{chunks}"
        shift -= 18 * (chunks - 1)
    factor = exp.cast(exp.Literal.number(10**shift), "HUGEINT", dialect="duckdb")
    units = exp.Anonymous(
        this=f"_snowduck_ratio_{path}",
        expressions=[x, y, exp.Literal.number(mode), factor],
    )
    quantum = decimal(exp.Literal.string("0." + "0" * (s - 1) + "1"), s, s)
    return decimal(exp.Mul(this=units, expression=quantum), p, s)


def lower_division(
    tree: exp.Expression,
    resolve: RatioLookup | None = None,
) -> exp.Expression:
    """Visit inner divisions first, before other passes introduce DuckDB math."""
    divisions = list(tree.find_all(exp.Div))
    sources = (
        ratio_sources(tree, resolve)
        if resolve and any(d.find(exp.Column) for d in divisions)
        else {}
    )
    for division in reversed(divisions):
        lhs, rhs = division.this, division.expression
        target: exp.Expression = division
        mode = 0
        # SQLGlot expands DIV0 and DIV0NULL into IFFs which duplicate each
        # operand. Only its synthetic divisions omit the typed/safe flags.
        parent = division.parent
        if (
            isinstance(parent, exp.If)
            and division.arg_key == "false"
            and "typed" not in division.args
            and "safe" not in division.args
            and isinstance(parent.this, (exp.And, exp.Or))
        ):
            target = parent
            mode = 1 if isinstance(parent.this, exp.And) else 2
        left, right = constant(lhs), constant(rhs)
        if left and right:
            output = folded(left, right, mode)
        else:
            query = division.find_ancestor(exp.Select)
            output = _column_ratio(lhs, rhs, mode, sources.get(id(query), {}))
        if target is tree:
            tree = output
        else:
            target.replace(output)
    return tree
