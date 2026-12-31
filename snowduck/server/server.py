"""Local HTTP interfaces for Python drivers, SQL clients and streaming tests."""

from __future__ import annotations

import argparse
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool

from ..ai import AIFunctions
from ..connector import Connector
from .connector_api import get_connector_api_routes
from .middleware import ErrorHandlingMiddleware, TokenValidationMiddleware
from .session_manager import SessionManager
from .sql_api import StatementManager, get_sql_api_routes
from .sql_api.statement_manager import DEFAULT_RESULT_CACHE_BYTES
from .streaming import ChannelManager, streaming_routes


def _setup(application: Starlette) -> None:
    state = application.state
    state.engine = Connector(
        db_file=os.getenv("SNOWDUCK_DB_PATH", ":memory:"),
        ai_functions=state.ai_functions,
    )
    state.sessions = SessionManager()
    state.jobs = StatementManager(result_cache_bytes=state.result_cache_bytes)
    state.channels = ChannelManager()


@asynccontextmanager
async def _lifespan(application: Starlette) -> AsyncIterator[None]:
    state = application.state
    if state.engine is None:
        _setup(application)
    try:
        yield
    finally:
        await run_in_threadpool(state.jobs.close)
        state.sessions.close()
        state.engine.close()
        state.engine = None


def create_app(
    debug: bool = False,
    *,
    ai_functions: AIFunctions | None = None,
    result_cache_bytes: int | None = None,
) -> Starlette:
    """Create an independent local server with its own sessions and job queue."""
    routes = [*get_connector_api_routes(), *get_sql_api_routes(), *streaming_routes]
    application = Starlette(debug=debug, routes=routes, lifespan=_lifespan)
    if result_cache_bytes is None:
        result_cache_bytes = int(
            os.getenv("SNOWDUCK_RESULT_CACHE_BYTES", str(DEFAULT_RESULT_CACHE_BYTES))
        )
    if type(result_cache_bytes) is not int or result_cache_bytes <= 0:
        raise ValueError("result_cache_bytes must be a positive integer")
    application.state.result_cache_bytes = result_cache_bytes
    application.state.ai_functions = dict(ai_functions or {})
    _setup(application)
    application.add_middleware(TokenValidationMiddleware)
    application.add_middleware(ErrorHandlingMiddleware)
    return application


app = create_app()


def main() -> None:
    """CLI entry point for the SnowDuck server."""
    try:
        from uvicorn import run
    except ImportError as e:
        raise ImportError(
            "Optional dependencies for the server are not installed. "
            "Install them using one of the following commands:\n"
            "  - With uv: 'uv sync --extra server'\n"
            "  - With pip: 'pip install snowduck[server]'"
        ) from e

    parser = argparse.ArgumentParser(
        description="SnowDuck Server - Snowflake-compatible REST API backed by DuckDB."
    )

    parser.add_argument(
        "--host",
        type=str,
        default="127.0.0.1",
        help="Host to run the server on (default: 127.0.0.1)",
    )

    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="Port to run the server on (default: 8000)",
    )

    parser.add_argument(
        "--debug",
        action="store_true",
        help="Enable debug mode (default: False)",
    )

    args = parser.parse_args()

    # Recreate app with debug setting if needed
    if args.debug:
        application = create_app(debug=True)
    else:
        application = app

    print(f"Starting SnowDuck server on {args.host}:{args.port}")
    print("API Endpoints:")
    print("  - Internal Connector API: /session/v1/*, /queries/v1/*")
    print("  - SQL REST API: /api/v2/statements*")
    print("  - Snowpipe Streaming: /v2/streaming/*")

    run(application, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
