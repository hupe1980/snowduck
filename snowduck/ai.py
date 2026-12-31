"""Opt-in SQL callbacks owned by one in-memory DuckDB instance."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from importlib.util import find_spec
from typing import Any

import duckdb
from duckdb.func import SPECIAL
from duckdb.sqltypes import VARCHAR
from sqlglot import exp

AIFunctions = Mapping[str, Callable[..., Any]]

# Default positional overloads. Custom AI_* functions return text.
# DuckDB represents a VECTOR as a list in the local client contract.
_SIGNATURES = {
    "AI_CLASSIFY": ("JSON", (2, 3)),
    "AI_COMPLETE": ("VARCHAR", (2, 3)),
    "AI_EMBED": ("DOUBLE[]", (2,)),
    "AI_EXTRACT": ("JSON", (2,)),
    "AI_FILTER": ("BOOLEAN", (1, 2)),
    "AI_MULTI_EMBED": ("JSON", (2, 3)),
    "AI_PARSE_DOCUMENT": ("VARCHAR", (1, 2)),
    "AI_REDACT": ("VARCHAR", (1, 2)),
    "AI_SENTIMENT": ("JSON", (1, 2)),
    "AI_SIMILARITY": ("DOUBLE", (2, 3)),
    "AI_TRANSCRIBE": ("VARCHAR", (1, 2)),
    "AI_TRANSLATE": ("VARCHAR", (3,)),
}
OBJECT_FUNCTIONS = frozenset(
    name for name, (kind, _) in _SIGNATURES.items() if kind == "JSON"
)
_COMPLETION_KEYS = ("model", "prompt", "model_parameters")


def bind_ai_arguments(node: exp.Func, name: str) -> None:
    """Keep placeholders in source order while binding named calls by key."""
    args = (
        node.expressions
        if isinstance(node, exp.Anonymous)
        else list(node.iter_expressions())
    )
    if not any(isinstance(arg, (exp.Kwarg, exp.PropertyEQ)) for arg in args):
        if name == "AI_COMPLETE" and len(args) not in (2, 3):
            raise ValueError(
                "AI_COMPLETE expects model, prompt and optional model_parameters"
            )
        return
    keys = [arg.name.lower() for arg in args if isinstance(arg, exp.Kwarg)]
    if (
        name != "AI_COMPLETE"
        or len(keys) != len(args)
        or len(keys) not in (2, 3)
        or set(keys) != set(_COMPLETION_KEYS[: len(keys)])
    ):
        raise ValueError(f"{name} has unsupported named arguments")
    # DuckDB passes a Python UDF the values in SQL order and drops their
    # names. A struct keeps the names without moving any bound expressions.
    pairs = [
        exp.PropertyEQ(
            this=exp.to_identifier(key, quoted=True), expression=arg.expression
        )
        for key, arg in zip(keys, args, strict=True)
    ]
    node.set("expressions", [exp.Anonymous(this="STRUCT_PACK", expressions=pairs)])


def check_storage(db_file: str, functions: AIFunctions | None) -> None:
    # Separate roots attached to the same file can invoke one another's UDFs.
    if functions and db_file != ":memory:":
        raise ValueError("AI callbacks require an in-memory database")


def _number(value: Any) -> bool:
    return type(value) in (float, int) and math.isfinite(value)


def _result(name: str, kind: str, value: Any) -> Any:
    if value is None:
        return None
    if kind == "JSON" or name in ("AI_PARSE_DOCUMENT", "AI_TRANSCRIBE"):
        if isinstance(value, dict):
            return json.dumps(value, allow_nan=False, separators=(",", ":"))
    elif kind == "BOOLEAN":
        if isinstance(value, bool):
            return value
    elif kind == "DOUBLE":
        if _number(value) and -1 <= value <= 1:
            return float(value)
    elif kind == "DOUBLE[]":
        if isinstance(value, list) and value and all(map(_number, value)):
            return [float(x) for x in value]
    elif isinstance(value, str):
        return value
    raise ValueError("Unexpected AI result")


_describing = ContextVar("snowduck_describing", default=False)


@contextmanager
def describing_query() -> Iterator[None]:
    """Suppress callbacks if the binder evaluates table arguments on this thread."""
    token = _describing.set(True)
    try:
        yield
    finally:
        _describing.reset(token)


def _wrap(name: str, callback: Callable[..., Any]) -> Callable[..., Any]:
    kind, counts = _SIGNATURES.get(name, ("VARCHAR", ()))

    def invoke(*args: Any) -> Any:
        if _describing.get():
            raise ValueError(f"{name} cannot run during DESCRIBE")
        if name == "AI_COMPLETE" and len(args) == 1 and isinstance(args[0], dict):
            fields = args[0]
            args = tuple(fields[key] for key in _COMPLETION_KEYS if key in fields)
        if any(arg is None for arg in args):
            return None
        if counts and (len(args) not in counts or isinstance(args[-1], bool)):
            raise ValueError(f"{name} has unsupported arguments")
        try:
            if name == "AI_COMPLETE":
                if not isinstance(args[0], str) or not isinstance(args[1], str):
                    raise ValueError
                if len(args) == 3 and not isinstance(json.loads(args[2]), dict):
                    raise ValueError
            return _result(name, kind, callback(*args))
        except Exception:
            # DuckDB includes the exception and Python stack in its error text.
            raise ValueError(
                f"{name} callback failed or returned an invalid result"
            ) from None

    return invoke


def register_ai(db: duckdb.DuckDBPyConnection, functions: AIFunctions) -> None:
    if find_spec("numpy") is None:
        raise ImportError("AI callbacks require NumPy. Install the snowduck[ai] extra.")
    names = set()
    for key, callback in functions.items():
        if not isinstance(key, str) or not re.fullmatch(r"[aA][iI]_[A-Za-z0-9_]+", key):
            raise ValueError(
                "Choose an AI_ function name with letters, digits and underscores"
            )
        name = key.upper()
        if name in names or not callable(callback):
            raise ValueError(f"{name} requires one callable")
        names.add(name)
        kind, _ = _SIGNATURES.get(name, ("VARCHAR", ()))
        db.create_function(
            name,
            _wrap(name, callback),
            return_type=db.sqltype(kind),
            null_handling=SPECIAL,
            side_effects=True,
        )

    # Pass a reference as data. Only the application can decide to read a file.
    db.create_function(
        "TO_FILE",
        lambda stage, path: {"stage": stage, "path": path},
        parameters=[VARCHAR, VARCHAR],
        return_type=db.sqltype("STRUCT(stage VARCHAR, path VARCHAR)"),
    )
