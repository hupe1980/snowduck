"""Session and query endpoints used by local Snowflake drivers."""

from __future__ import annotations

import gzip
import json
import os
import secrets
from base64 import b64encode
from typing import TYPE_CHECKING, Any

import duckdb
import snowflake.connector
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse

from ...connector.connection import SESSION_SETTINGS
from ..arrow import to_ipc, to_sf
from ..serializers import serialize_rowset
from ..shared import ServerError
from ..sql_api.types import bindings

if TYPE_CHECKING:
    from starlette.requests import Request


async def login_request(request: "Request") -> JSONResponse:
    """Open a driver session with the requested database, schema and settings."""
    database = request.query_params.get("databaseName")
    schema = request.query_params.get("schemaName")

    try:
        body = await request.body()
        if request.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        payload = json.loads(body)
        if not isinstance(payload, dict) or not isinstance(
            payload.get("data", {}), dict
        ):
            raise ValueError("Invalid login payload")
        connection = await run_in_threadpool(
            request.app.state.engine.connect,
            database,
            schema,
            session_parameters=payload.get("data", {}).get("SESSION_PARAMETERS"),
        )
    except (ValueError, TypeError, OSError, EOFError):
        return JSONResponse(
            {"code": "390100", "message": "Invalid login request", "success": False}
        )
    token = secrets.token_urlsafe(32)
    request.app.state.sessions.create_session(token, connection)

    return JSONResponse(
        {
            "data": {
                "token": token,
                "parameters": [
                    {"name": "AUTOCOMMIT", "value": connection.autocommit_enabled},
                    {"name": "TIMEZONE", "value": connection.timezone},
                ],
            },
            "success": True,
        }
    )


async def session(request: "Request") -> JSONResponse:
    """Read the session or close it when the driver requests deletion."""
    token = request.state.token

    if request.method == "GET":
        return await get_session_info(request)

    if request.query_params.get("delete", "").lower() == "true":
        request.app.state.sessions.delete_session(token)

    return JSONResponse({"data": None, "code": None, "message": None, "success": True})


async def get_session_info(request: "Request") -> JSONResponse:
    """Return settings for the current session."""
    token = request.state.token

    if not request.app.state.sessions.session_exists(token):
        return JSONResponse(
            {
                "data": None,
                "code": "390104",
                "message": "Session no longer exists.",
                "success": False,
            },
            status_code=401,
        )

    conn = request.app.state.sessions.get_session(token)

    return JSONResponse(
        {
            "data": {
                "sessionId": str(conn.session_id),
                "idToken": None,
                "valid": True,
                "database": conn.database,
                "schema": conn.schema,
                "warehouse": conn.warehouse,
                "role": conn.role,
                "parameters": [
                    {"name": "AUTOCOMMIT", "value": conn.autocommit_enabled},
                    {"name": "TIMEZONE", "value": conn.timezone},
                    {"name": "DATE_OUTPUT_FORMAT", "value": "YYYY-MM-DD"},
                    {"name": "TIME_OUTPUT_FORMAT", "value": "HH24:MI:SS"},
                    {
                        "name": "TIMESTAMP_OUTPUT_FORMAT",
                        "value": "YYYY-MM-DD HH24:MI:SS.FF3",
                    },
                ],
            },
            "success": True,
            "code": None,
            "message": None,
        }
    )


async def heartbeat_request(request: "Request") -> JSONResponse:
    """Check whether the session still exists."""
    token = request.state.token

    if not request.app.state.sessions.session_exists(token):
        return JSONResponse(
            {
                "data": None,
                "code": "390104",
                "message": "Session no longer exists.",
                "success": False,
            },
            status_code=401,
        )

    return JSONResponse(
        {
            "data": {"masterValidatedTokens": {}},
            "success": True,
            "code": None,
            "message": None,
        }
    )


async def authenticator_request(request: "Request") -> JSONResponse:
    """Advertise password authentication to the driver."""
    return JSONResponse(
        {
            "data": {
                "authnMethod": "PASSWORD",
                "federationInfo": None,
            },
            "success": True,
            "code": None,
            "message": None,
        }
    )


async def set_session_parameters(request: "Request") -> JSONResponse:
    """Apply driver session settings."""
    token = request.state.token

    if not request.app.state.sessions.session_exists(token):
        return JSONResponse(
            {
                "data": None,
                "code": "390104",
                "message": "Session no longer exists.",
                "success": False,
            },
            status_code=401,
        )

    conn = request.app.state.sessions.get_session(token)
    lock = request.app.state.sessions.get_lock(token)
    try:
        body = await request.body()
        if request.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        payload = json.loads(body)
        if not isinstance(payload, dict) or not isinstance(
            payload.get("parameters"), list
        ):
            raise ValueError("Expected a parameters list")
        values: dict[str, Any] = {}
        for param in payload["parameters"]:
            if (
                not isinstance(param, dict)
                or not isinstance(param.get("name"), str)
                or "value" not in param
            ):
                raise ValueError("Invalid parameter entry")
            name = param["name"].upper()
            if not name or name in values:
                raise ValueError("Expected unique parameter names")
            values[name] = param["value"]

        async with lock:
            # Apply the group once. An invalid setting must not commit earlier DML.
            if values.keys() & {"USE_DATABASE", "USE_SCHEMA"}:
                if len(values) != 1:
                    raise ValueError("Change database or schema separately")
                name, value = next(iter(values.items()))
                if not isinstance(value, str) or not value.isidentifier():
                    raise ValueError("Expected an unquoted identifier")
                method = (
                    conn.use_database if name == "USE_DATABASE" else conn.use_schema
                )
                await run_in_threadpool(method, value)
            else:
                changes: dict[str, str | None] = {
                    k: str(v) for k, v in values.items() if k in SESSION_SETTINGS
                }
                await run_in_threadpool(conn.apply_settings, changes)
    except (
        ValueError,
        TypeError,
        OSError,
        EOFError,
        duckdb.Error,
        snowflake.connector.errors.Error,
    ):
        return JSONResponse(
            {
                "data": None,
                "code": "001003",
                "message": "Invalid session settings",
                "success": False,
            }
        )
    applied = [
        {
            "name": name,
            "value": value,
            "status": "applied"
            if name in SESSION_SETTINGS or name in ("USE_DATABASE", "USE_SCHEMA")
            else "ignored",
        }
        for name, value in values.items()
    ]
    return JSONResponse(
        {
            "data": {"parameters": applied},
            "success": True,
            "code": None,
            "message": "Session parameters updated.",
        }
    )


async def renew_session(request: "Request") -> JSONResponse:
    """Renew the session token."""
    token = request.state.token

    if not request.app.state.sessions.session_exists(token):
        return JSONResponse(
            {
                "data": None,
                "code": "390104",
                "message": "Session no longer exists.",
                "success": False,
            },
            status_code=401,
        )

    return JSONResponse(
        {
            "data": {
                "sessionToken": token,
                "validityInSeconds": 3600,
                "masterValidatedTokens": {},
            },
            "success": True,
            "code": None,
            "message": "Session renewed successfully.",
        }
    )


async def query_request(request: "Request") -> JSONResponse:
    """Execute SQL in the driver session and return inline Arrow or JSON rows."""
    token = request.state.token
    conn = request.app.state.sessions.get_session(token)
    lock = request.app.state.sessions.get_lock(token)

    try:
        body = await request.body()
        if request.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        payload = json.loads(body)
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("sqlText"), str)
            or not payload["sqlText"].strip()
        ):
            raise ValueError("Missing sqlText")
        params = bindings(payload.get("bindings", {}))
        query_result_format = _detect_result_format(request, payload)
    except (ValueError, TypeError, OSError, EOFError):
        return JSONResponse(
            {
                "data": {"errorCode": "001003", "sqlState": "42000"},
                "code": "001003",
                "message": "Invalid query request or bindings",
                "success": False,
            }
        )

    async with lock:
        try:
            cur = await run_in_threadpool(
                conn.cursor().execute, payload["sqlText"], params
            )
            rowtype = cur.rowtype
            data = _build_query_response(cur, conn, rowtype, query_result_format)
        except snowflake.connector.errors.ProgrammingError as e:
            code = f"{e.errno:06d}"
            return JSONResponse(
                {
                    "data": {"errorCode": code, "sqlState": e.sqlstate},
                    "code": code,
                    "message": e.msg,
                    "success": False,
                }
            )
        except Exception:
            # Never surface a query failure as a 5xx: the Snowflake connector
            # classifies every 5xx as retryable and will silently re-execute the
            # statement until the network timeout expires. Report it the way
            # Snowflake does - HTTP 200 with success=False - so the driver raises
            # immediately instead of hanging.
            return JSONResponse(
                {
                    "data": {"errorCode": "261000", "sqlState": "42000"},
                    "code": "261000",
                    "message": "Query processing failed",
                    "success": False,
                }
            )

    return JSONResponse(
        {
            "data": data,
            "success": True,
            "code": None,
            "message": None,
        }
    )


async def get_query_result(request: "Request") -> JSONResponse:
    """Report a missing result because only the SQL API retains handles."""
    query_id = request.path_params.get("queryId")

    return JSONResponse(
        {
            "data": {"errorCode": "000709", "sqlState": "02000"},
            "code": "000709",
            "message": f"Statement {query_id} not found",
            "success": False,
        },
        status_code=422,
    )


async def abort_request(request: "Request") -> JSONResponse:
    """Acknowledge cancellation. Inline execution cannot be interrupted."""
    return JSONResponse({"success": True})


async def telemetry_send(request: "Request") -> JSONResponse:
    """Validate and discard driver telemetry."""
    try:
        body = await request.body()
        if request.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)

        json.loads(body)

        return JSONResponse({"success": True, "message": "Telemetry data received."})
    except Exception as e:
        raise ServerError(
            status_code=400,
            code="400001",
            message=f"Failed to process telemetry data: {str(e)}",
        ) from None


def _detect_result_format(request: "Request", body_json: dict[str, Any]) -> str:
    """Detect query result format from request."""
    params = body_json.get("parameters", {})
    if not isinstance(params, dict):
        raise ValueError("Invalid statement parameters")
    requested = body_json.get("queryResultFormat") or params.get(
        "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT"
    )
    if requested is not None:
        if not isinstance(requested, str) or requested.lower() not in ("arrow", "json"):
            raise ValueError("Expected Arrow or JSON")
        return requested.lower()

    accept = request.headers.get("Accept", "").lower()
    user_agent = request.headers.get("User-Agent", "").lower()
    json_user_agents = [
        "snowflake-connector-nodejs",
        "snowflake-vsc",
        "snowflake vscode",
    ]
    if "application/json" in accept or any(
        tok in user_agent for tok in json_user_agents
    ):
        return "json"
    return "arrow"


def _build_query_response(
    cur: Any, conn: Any, rowtype: list[Any], query_result_format: str
) -> dict[str, Any]:
    """Build query response data."""
    data = {
        "parameters": [
            {"name": "AUTOCOMMIT", "value": conn.autocommit_enabled},
            {"name": "TIMEZONE", "value": conn.timezone},
        ],
        "rowtype": rowtype,
        "rowset": [],
        "total": 0,
        "returned": 0,
        "queryId": cur.sfqid,
        "sqlState": cur.sqlstate,
        "database": conn._database or "",
        "schema": conn._schema or "",
        "finalDatabaseName": conn._database or "",
        "finalSchemaName": conn._schema or "",
        "finalRoleName": conn.role,
        "chunkHeaders": None,
        "qrmk": None,
    }

    if cur._arrow_table is not None:
        if query_result_format == "arrow":
            batch_bytes = to_ipc(to_sf(cur._arrow_table, rowtype))
            rowset_b64 = b64encode(batch_bytes).decode("utf-8")
            data["rowsetBase64"] = rowset_b64
            data["queryResultFormat"] = "arrow"
            data["total"] = cur.rowcount
            data["returned"] = cur.rowcount
        else:
            # JSON/native format
            rows = serialize_rowset(cur.fetchall(), rowtype)
            chunk_size = int(os.getenv("SNOWDUCK_CHUNK_SIZE", "1000"))

            if chunk_size > 0 and len(rows) > chunk_size:
                first_chunk = rows[:chunk_size]
                remaining = rows[chunk_size:]
                chunks = []
                for idx in range(0, len(remaining), chunk_size):
                    chunk_rows = remaining[idx : idx + chunk_size]
                    chunks.append(
                        {
                            "rowCount": len(chunk_rows),
                            "rowset": chunk_rows,
                            "chunkIndex": (idx // chunk_size) + 1,
                        }
                    )

                data["rowset"] = first_chunk
                data["chunks"] = chunks
                data["chunkHeaders"] = {
                    "chunkCount": len(chunks) + 1,
                    "rowsetSize": chunk_size,
                }
                data["total"] = len(rows)
                data["returned"] = len(first_chunk)
            else:
                data["rowset"] = rows
                data["chunkHeaders"] = None
                data["total"] = len(rows)
                data["returned"] = len(rows)

            data["queryResultFormat"] = "json"

    return data
