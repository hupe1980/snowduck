from functools import wraps
from typing import Any, Callable, TypeVar, cast

from .patch import patch_snowflake

F = TypeVar("F", bound=Callable[..., Any])


def mock_snowflake(func: F) -> F:
    """Run a synchronous test with a fresh in-memory connector patch."""

    @wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        with patch_snowflake():
            return func(*args, **kwargs)

    return cast(F, wrapper)
