"""Resolve fixed operand declarations without executing the user's projections."""

from __future__ import annotations

from sqlglot import exp

from ..context import RatioLookup
from .sources import resolve_sources

# Keep unknown and duplicate columns. Omitting them would let a different
# relation supply the scale of an ambiguous unqualified reference.
Bindings = dict[tuple[str, str], tuple[int, int] | None]


def decimal_type(node: exp.Cast) -> tuple[int, int] | None:
    if node.to.this != exp.DataType.Type.DECIMAL:
        return None
    parts = [arg.this.name for arg in node.to.expressions]
    if len(parts) == 1:
        parts.append("0")
    if len(parts) != 2 or not all(p.isdigit() and len(p) <= 2 for p in parts):
        return None
    p, s = map(int, parts)
    return (p, s) if 0 <= s <= p <= 38 and p > 0 else None


def ratio_sources(tree: exp.Expr, lookup: RatioLookup) -> dict[int, Bindings]:
    root = tree.this if isinstance(tree, exp.Describe) else tree
    bindings: dict[int, Bindings] = {}
    resolve_sources(
        root,
        lookup,
        lambda node: decimal_type(node) if isinstance(node, exp.Cast) else None,
        bindings=bindings,
    )
    return bindings
