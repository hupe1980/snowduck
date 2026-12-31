"""Resolve field origins by ordinal without binding or executing projections."""

from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from sqlglot import exp
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.scope import Scope, traverse_scope

T = TypeVar("T")
Fields = list[tuple[str, T | None]]
Bindings = dict[tuple[str, str], T | None]


def _rename(fields: Fields[T] | None, names: list[str]) -> Fields[T] | None:
    if not names or fields is None:
        return fields
    if len(names) > len(fields):
        return None
    return [
        (names[i].upper() if i < len(names) else label, value)
        for i, (label, value) in enumerate(fields)
    ]


def project(
    query: exp.Select,
    sources: dict[str, Fields[T] | None],
    expression: Callable[[exp.Expr], T | None],
    bindings: dict[int, Bindings[T]] | None = None,
) -> Fields[T] | None:
    # An unknown source might also supply an unqualified reference. A
    # duplicate label must stay ambiguous even when only one side has a hint.
    complete = all(fields is not None for fields in sources.values())
    bound: Bindings[T] = {}
    for alias, fields in sources.items():
        for name, value in fields or ():
            for qualifier in (alias, "") if alias and complete else (alias,):
                key = qualifier, name
                bound[key] = None if key in bound else value
    if bindings is not None:
        bindings[id(query)] = bound
    result: Fields[T] = []
    for item in query.expressions:
        node = item.unalias().unnest()
        if node.is_star:
            star = node.this if isinstance(node, exp.Column) else node
            if not isinstance(star, exp.Star) or any(star.args.values()):
                return None
            if isinstance(node, exp.Column) and node.table:
                selected = sources.get(node.table.upper())
                if selected is None:
                    return None
                result.extend(selected)
            else:
                joins = query.args.get("joins") or ()
                if (
                    not complete
                    or not sources
                    or any(
                        j.args.get("using")
                        or j.args.get("method")
                        or j.args.get("kind") in ("SEMI", "ANTI")
                        for j in joins
                    )
                ):
                    return None
                for fields in sources.values():
                    result.extend(fields or ())
            continue
        value = (
            bound.get((node.table.upper(), node.name.upper()))
            if isinstance(node, exp.Column)
            else expression(node)
        )
        result.append(((item.alias or node.output_name).upper(), value))
    return result


def resolve_sources(
    root: exp.Expr,
    lookup: Callable[[exp.Table], Fields[T] | None],
    expression: Callable[[exp.Expr], T | None],
    *,
    bindings: dict[int, Bindings[T]] | None = None,
    agree: Callable[[T | None, T | None], T | None] | None = None,
    null_extend: Callable[[T], T] | None = None,
) -> Fields[T] | None:
    """Process each scope once, with a statement-local physical table cache."""
    outputs: dict[Scope, Fields[T] | None] = {}
    tables: dict[tuple[str, ...], Fields[T] | None] = {}
    result = None
    for scope in traverse_scope(root):
        query = scope.expression
        result = None
        if (
            isinstance(query, exp.Union)
            and agree
            and query.args.get("distinct") is False
            and not query.args.get("by_name")
        ):
            left, right = (outputs.get(s) for s in scope.set_operation_scopes)
            if left and right and len(left) == len(right):
                result = [
                    (name, agree(a, b))
                    for (name, a), (_, b) in zip(left, right, strict=True)
                ]
        elif isinstance(query, exp.Select):
            try:
                visible = scope.selected_sources
            except OptimizeError:
                continue
            sources: dict[str, Fields[T] | None] = {}
            for name, (node, source) in visible.items():
                label = name.upper()
                if label in sources or node.args.get("pivots"):
                    fields = None
                elif isinstance(source, Scope):
                    fields = outputs.get(source)
                elif isinstance(source.this, exp.Identifier):
                    parts = tuple(part.name for part in source.parts)
                    if parts not in tables:
                        tables[parts] = lookup(source)
                    fields = tables[parts]
                else:
                    fields = None
                if fields and null_extend and scope.is_null_extended(name):
                    fields = [
                        (n, null_extend(v) if v is not None else None)
                        for n, v in fields
                    ]
                sources[label] = _rename(fields, node.alias_column_names)
            result = project(query, sources, expression, bindings)
        outputs[scope] = _rename(result, scope.outer_columns)
    return result
