from typing import cast

from sqlglot import exp

from ..context import DialectContext


def preprocess_variables(
    expression: exp.Expression, context: DialectContext
) -> exp.Expression:
    """Bind the value DuckDB evaluated, preserving its SQL type."""
    if isinstance(expression, exp.Parameter) and isinstance(expression.this, exp.Var):
        name = expression.this.name.upper()
    elif isinstance(expression, exp.Placeholder) and expression.this is not None:
        name = expression.name.upper()
    else:
        return expression
    if name not in context.session_variables:
        raise ValueError("Undefined session variable: $" + name)
    return cast(exp.Expression, exp.convert(context.session_variables[name]))
