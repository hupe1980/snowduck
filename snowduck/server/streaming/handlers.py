"""Local Snowpipe Streaming endpoints for channel and row operations."""

from __future__ import annotations

import datetime
import gzip
import io
import json
import os
from typing import Any

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from ...seeding import quote_identifier
from .auth import generate_scoped_token, parse_form_urlencoded


async def get_hostname(request: Request) -> Response:
    """Return the streaming hostname as plain text for the SDK."""
    env_hostname = os.getenv("SNOWDUCK_STREAMING_HOSTNAME")
    if env_hostname:
        return Response(env_hostname, media_type="text/plain")

    host_header = request.headers.get("host", "")
    if host_header:
        hostname = host_header.split(":")[0]
        return Response(hostname, media_type="text/plain")

    return Response("snowduck.snowflakecomputing.com", media_type="text/plain")


async def exchange_scoped_token(request: Request) -> Response:
    """Return a simulated scoped token as plain text."""
    content_type = request.headers.get("Content-Type", "")
    body = await _decompress_body(request)
    body_str = body.decode("utf-8")

    if "application/x-www-form-urlencoded" in content_type:
        params = parse_form_urlencoded(body_str)
        grant_type = params.get("grant_type")
        scope = params.get("scope")
    else:
        body_json = json.loads(body_str)
        grant_type = body_json.get("grant_type")
        scope = body_json.get("scope")

    if grant_type != "urn:ietf:params:oauth:grant-type:jwt-bearer":
        return Response("Invalid grant type", status_code=400, media_type="text/plain")

    scoped_token = generate_scoped_token(scope)
    return Response(scoped_token, media_type="text/plain")


async def get_pipe_info(request: Request) -> JSONResponse:
    """Supply placeholder S3 metadata for SDK validation. Rows arrive over HTTP."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]

    now_ms = int(datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000)
    expiry_ms = now_ms + 3600 * 1000  # 1 hour

    return JSONResponse(
        {
            "database": database.upper(),
            "schema": schema.upper(),
            "pipe": pipe.upper(),
            "owner": "TEST_USER",
            "valid": True,
            "stage_location": _create_stage_location(database, schema, pipe, expiry_ms),
            "encryption_info": {
                "pipe_key": "",
                "pipe_key_id": "",
                "diversifier": "",
            },
            "parameter_overrides": _get_sdk_parameters(),
        }
    )


async def validate_credentials(request: Request) -> JSONResponse:
    """Simulate full access to the local pipe."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]

    return JSONResponse(
        {
            "status_code": 0,
            "message": "Credentials validated successfully",
            "database": database,
            "schema": schema,
            "pipe": pipe,
            "permissions": {
                "can_write": True,
                "can_read": True,
                "can_create_channel": True,
            },
        }
    )


async def get_table_info(request: Request) -> JSONResponse:
    """GET /v2/streaming/.../tables/{table}:table-info - Return table metadata."""

    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    table = request.path_params["tableName"]

    try:
        with request.app.state.engine.connect(database, schema) as conn:
            columns = (
                conn.cursor()
                .execute(
                    """
                SELECT column_name,data_type,is_nullable,character_maximum_length,numeric_precision,numeric_scale
                FROM information_schema.columns WHERE table_catalog=? AND table_schema=? AND table_name=?
                ORDER BY ordinal_position
            """,
                    (database.upper(), schema.upper(), table.upper()),
                )
                .fetchall()
            )

        if not columns:
            return JSONResponse(
                {
                    "code": "TABLE_NOT_FOUND",
                    "message": f"Table {database}.{schema}.{table} not found",
                },
                status_code=404,
            )

        column_info = [
            {
                "name": col[0],
                "type": col[1],
                "nullable": col[2] == "YES",
                "length": col[3],
                "precision": col[4],
                "scale": col[5],
            }
            for col in columns
        ]

        return JSONResponse(
            {
                "status_code": 0,
                "database": database,
                "schema": schema,
                "table": table,
                "columns": column_info,
                "row_count": None,
            }
        )

    except Exception as e:
        return JSONResponse({"code": "ERROR", "message": str(e)}, status_code=500)


async def open_channel(request: Request) -> JSONResponse:
    """PUT /v2/streaming/.../channels/{channel} - Open or reopen a channel."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]
    channel_name = request.path_params["channelName"]

    # Parse optional offset token from body
    offset_token = None
    body = await request.body()
    if body:
        try:
            body = await _decompress_body(request)
            body_json = json.loads(body)
            offset_token = body_json.get("offset_token")
        except (json.JSONDecodeError, Exception):
            pass

    channel = request.app.state.channels.open_channel(
        database=database,
        schema=schema,
        pipe=pipe,
        channel_name=channel_name,
        offset_token=offset_token,
    )

    # Return combined format for SDK compatibility
    return JSONResponse(
        {
            # Java SDK fields (flat)
            "status_code": 0,
            "message": "Success",
            "database": channel.database_name,
            "schema": channel.schema_name,
            "table": channel.pipe_name,
            "channel": channel.channel_name,
            "client_sequencer": channel.client_sequencer,
            "row_sequencer": channel.row_sequencer,
            "offset_token": channel.status.latest_committed_offset_token,
            # Python SDK fields
            "next_continuation_token": channel.continuation_token,
            "channel_status": channel.status.to_dict(),
        }
    )


async def drop_channel(request: Request) -> JSONResponse:
    """DELETE /v2/streaming/.../channels/{channel} - Drop a channel."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]
    channel_name = request.path_params["channelName"]

    dropped = request.app.state.channels.drop_channel(
        database, schema, pipe, channel_name
    )

    if not dropped:
        return JSONResponse(
            {"code": "CHANNEL_NOT_FOUND", "message": "Channel not found"},
            status_code=404,
        )

    return JSONResponse({"status": "OK", "message": "Channel dropped"})


async def get_channel_status(request: Request) -> JSONResponse:
    """GET /v2/streaming/.../channels/{channel}/status - Get channel status."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]
    channel_name = request.path_params["channelName"]

    channel = request.app.state.channels.get_channel(
        database, schema, pipe, channel_name
    )

    if not channel:
        return JSONResponse(
            {"code": "CHANNEL_NOT_FOUND", "message": "Channel not found"},
            status_code=404,
        )

    return JSONResponse(
        {
            "status_code": 0,
            "message": "Success",
            "database": channel.database_name,
            "schema": channel.schema_name,
            "table": channel.pipe_name,
            "channel": channel.channel_name,
            "client_sequencer": channel.client_sequencer,
            "row_sequencer": channel.row_sequencer,
            "offset_token": channel.status.latest_committed_offset_token,
            "channel_status": channel.status.to_dict(),
        }
    )


async def bulk_channel_status(request: Request) -> JSONResponse:
    """Return status keyed by the requested channel names."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]

    body = await _decompress_body(request)
    try:
        body_json = json.loads(body)
    except json.JSONDecodeError as e:
        return JSONResponse(
            {"code": "INVALID_PAYLOAD", "message": f"Failed to parse: {e}"},
            status_code=400,
        )

    channel_names = body_json.get("channel_names", [])
    if not isinstance(channel_names, list):
        return JSONResponse(
            {"code": "INVALID_PAYLOAD", "message": "channel_names must be an array"},
            status_code=400,
        )

    _, channel_statuses = request.app.state.channels.get_bulk_status(
        database, schema, pipe, channel_names
    )

    return JSONResponse({"channel_statuses": channel_statuses})


async def flush_channel(request: Request) -> JSONResponse:
    """Acknowledge a flush. Local writes complete synchronously."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]
    channel_name = request.path_params["channelName"]

    channel = request.app.state.channels.get_channel(
        database, schema, pipe, channel_name
    )

    if not channel:
        return JSONResponse(
            {"code": "CHANNEL_NOT_FOUND", "message": "Channel not found"},
            status_code=404,
        )

    return JSONResponse(
        {
            "status_code": 0,
            "message": "Flush completed",
            "offset_token": channel.status.latest_committed_offset_token,
        }
    )


async def get_latest_committed_offset(request: Request) -> JSONResponse:
    """GET /v2/streaming/.../channels/{channel}/offset - Get latest offset."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]
    channel_name = request.path_params["channelName"]

    channel = request.app.state.channels.get_channel(
        database, schema, pipe, channel_name
    )

    if not channel:
        return JSONResponse(
            {"code": "CHANNEL_NOT_FOUND", "message": "Channel not found"},
            status_code=404,
        )

    return JSONResponse(
        {
            "status_code": 0,
            "offset_token": channel.status.latest_committed_offset_token,
            "rows_inserted": channel.status.rows_inserted,
        }
    )


async def list_channels(request: Request) -> JSONResponse:
    """GET /v2/streaming/.../pipes/{pipe}/channels - List all channels."""
    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]

    prefix = f"{database.upper()}.{schema.upper()}.{pipe.upper()}."

    channels = []
    with request.app.state.channels._lock:
        for key, channel in request.app.state.channels._channels.items():
            if key.startswith(prefix):
                channels.append(
                    {
                        "channel_name": channel.channel_name,
                        "client_sequencer": channel.client_sequencer,
                        "row_sequencer": channel.row_sequencer,
                        "status": channel.status.to_dict(),
                        "continuation_token": channel.continuation_token,
                    }
                )

    return JSONResponse(
        {
            "status_code": 0,
            "database": database,
            "schema": schema,
            "pipe": pipe,
            "channels": channels,
            "total": len(channels),
        }
    )


async def append_rows(request: Request) -> JSONResponse:
    """POST /v2/streaming/data/.../channels/{channel}/rows - Append data rows."""

    database = request.path_params["databaseName"]
    schema = request.path_params["schemaName"]
    pipe = request.path_params["pipeName"]
    channel_name = request.path_params["channelName"]
    continuation_token = request.query_params.get("continuationToken")
    offset_token = request.query_params.get("offsetToken")

    try:
        body = await _decompress_body(request)
        rows = _parse_ndjson(body.decode())
        if not rows or any(
            not isinstance(row, dict) or not row or row.keys() != rows[0].keys()
            for row in rows
        ):
            raise ValueError("Expected records with matching fields")
    except Exception:
        return JSONResponse(
            {
                "code": "INVALID_PAYLOAD",
                "message": "Expected NDJSON objects with matching fields",
            },
            status_code=400,
        )

    state = request.app.state
    manager = state.channels

    def commit_batch() -> JSONResponse:
        # Validate after body reads. No reopen or second append can interleave
        # between validation, database commit and issuing the next token.
        with manager._lock:
            channel = manager.validate_continuation_token(
                database, schema, pipe, channel_name, continuation_token or ""
            )
            if channel is None:
                return JSONResponse(
                    {
                        "code": "STALE_CONTINUATION_TOKEN_SEQUENCER",
                        "message": "Reopen the channel",
                    },
                    status_code=400,
                )
            try:
                with state.engine.connect(database, schema) as conn, conn.atomic():
                    table = quote_identifier(pipe.upper())
                    _create_table_if_needed(conn._duck_conn, table, rows[0])
                    _insert_rows(conn._duck_conn, table, rows)
            except Exception as exc:
                _record_error(channel, offset_token, str(exc), len(rows))
                return JSONResponse(
                    {"code": "INSERT_ERROR", "message": str(exc)}, status_code=400
                )
            updated = manager.append_rows(
                database, schema, pipe, channel_name, len(rows), offset_token
            )
            return JSONResponse(
                {
                    "next_continuation_token": updated.continuation_token,
                    "rows_inserted": len(rows),
                }
            )

    return await run_in_threadpool(commit_batch)


async def register_blob(request: Request) -> JSONResponse:
    """Acknowledge blob registration without reading cloud storage."""
    body = await _decompress_body(request)
    try:
        body_json = json.loads(body)
    except (json.JSONDecodeError, Exception):
        body_json = {}

    return JSONResponse(
        {
            "status_code": 0,
            "message": "Blob registration acknowledged",
            "blobs": body_json.get("blobs", []),
        }
    )


async def send_telemetry(request: Request) -> JSONResponse:
    """POST /telemetry/send/sessionless - Receive SDK telemetry."""
    return JSONResponse({"data": "ok", "success": True})


async def _decompress_body(request: Request) -> bytes:
    """Decompress request body based on Content-Encoding header."""
    body = await request.body()
    encoding = request.headers.get("Content-Encoding", "")

    if encoding == "gzip":
        return gzip.decompress(body)
    elif encoding == "zstd":
        try:
            import zstandard as zstd

            dctx = zstd.ZstdDecompressor()
            with dctx.stream_reader(io.BytesIO(body)) as reader:
                return reader.read()
        except ImportError:
            raise ValueError("zstd decompression not available") from None

    return body


def _parse_ndjson(data: str) -> list[dict[str, Any]]:
    """Parse newline-delimited JSON format."""
    rows = []
    for line in data.strip().split("\n"):
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def _create_stage_location(
    database: str, schema: str, pipe: str, expiry_ms: int
) -> dict[str, Any]:
    """Create fake S3 stage location for SDK compatibility."""
    return {
        "expiry_time_ms": expiry_ms,
        "location_type": "S3",
        "location": f"s3://snowduck-internal/{database}/{schema}/{pipe}/",
        "use_s3_regional_url": False,
        "region": "us-east-1",
        "storage_account": "",
        "storage_endpoint": "",
        "bucket_name": "snowduck-internal",
        "path_prefix": f"{database}/{schema}/{pipe}/",
        "creds": {
            "AWS_KEY_ID": "FAKE_ACCESS_KEY",
            "AWS_SECRET_KEY": "FAKE_SECRET_KEY",
            "AWS_TOKEN": "",
        },
        "parameters": _get_sdk_parameters(),
    }


def _get_sdk_parameters() -> dict[str, int]:
    """Get SDK configuration parameters."""
    return {
        "max_client_lag_seconds": 10,
        "rowset_flush_threshold_kb": 1024,
        "max_buffered_kb_for_rowset_mode": 10240,
        "rowset_threshold_lookback_seconds": 60,
        "rowset_threshold_ewma_weight": 50,
        "target_file_size_compressed_mb": 16,
        "cpu_throttle_high_watermark_percent": 90,
        "cpu_throttle_low_watermark_percent": 50,
        "mem_throttle_high_watermark_percent": 90,
        "mem_throttle_low_watermark_percent": 50,
    }


def _create_table_if_needed(
    cursor: Any, table_name: str, sample_row: dict[str, Any]
) -> None:
    """Auto-create table based on first row structure."""
    col_defs = []
    for key, val in sample_row.items():
        col = quote_identifier(key)
        if isinstance(val, bool):
            col_defs.append(f"{col} BOOLEAN")
        elif isinstance(val, int):
            col_defs.append(f"{col} BIGINT")
        elif isinstance(val, float):
            col_defs.append(f"{col} DOUBLE")
        elif isinstance(val, (dict, list)):
            col_defs.append(f"{col} JSON")
        else:
            col_defs.append(f"{col} VARCHAR")

    sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(col_defs)})"
    cursor.execute(sql)


def _insert_rows(cursor: Any, table_name: str, rows: list[dict[str, Any]]) -> None:
    """Insert rows into table."""
    if not rows:
        return

    columns = list(rows[0])
    names = ", ".join(quote_identifier(c) for c in columns)
    placeholders = ", ".join("?" for _ in columns)
    sql = f"INSERT INTO {table_name} ({names}) VALUES ({placeholders})"

    def encode(val: Any) -> Any:
        return json.dumps(val) if isinstance(val, (dict, list)) else val

    cursor.executemany(sql, [[encode(row[col]) for col in columns] for row in rows])


def _record_error(
    channel: Any, offset_token: str | None, message: str, row_count: int
) -> None:
    """Record error in channel status."""
    import datetime

    channel.status.rows_error_count += row_count
    channel.status.last_error_message = message
    channel.status.last_error_offset_upper_bound = offset_token
    channel.status.last_error_timestamp = datetime.datetime.now(
        datetime.timezone.utc
    ).isoformat()
