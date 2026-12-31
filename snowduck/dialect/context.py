from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from sqlglot import exp

from ..info_schema import InfoSchemaManager

RatioFields = list[tuple[str, tuple[int, int] | None]]
RatioLookup = Callable[[exp.Table], RatioFields | None]


@dataclass(kw_only=True)
class DialectContext:
    current_database: str | None = None
    current_schema: str | None = None
    current_role: str | None = None
    current_warehouse: str | None = None
    info_schema_manager: InfoSchemaManager
    ratio_columns: RatioLookup | None = None
    # Session variables (SET var = value)
    session_variables: dict[str, Any] = field(default_factory=dict)
    # Session parameters (ALTER SESSION SET param = value), keyed upper case
    session_parameters: dict[str, str] = field(default_factory=dict)
    # Id of the last statement run on this session, for LAST_QUERY_ID()
    last_query_id: str | None = None
    session_id: int = 0
    transaction_id: int | None = None
    query_ids: list[str] = field(default_factory=list)
