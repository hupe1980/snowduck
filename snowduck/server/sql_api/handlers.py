"""A single-statement subset of the Snowflake SQL HTTP API."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterable
from hashlib import sha256
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from snowflake.connector.errors import Error
from sqlglot.errors import SqlglotError
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from ...connector import Connector
from ...connector.cursor import _parse_snowflake
from .statement_manager import Failure, Result, Statement, StatementManager
from .types import bindings, format_value

PARTITION_SIZE = 1000


def _json_bytes(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode()


def _execute(
    engine: Connector,
    sql: str,
    params: tuple[Any, ...] | None,
    options: dict[str, str],
    nullable: bool,
    budget: int,
) -> Result | Failure | None:
    try:
        return _encode(engine, sql, params, options, nullable, budget)
    except Error as exc:
        return Failure(
            str(exc),
            f"{exc.errno if exc.errno > 0 else 422000:06d}",
            exc.sqlstate or "42000",
        )
    except (ValueError, SqlglotError) as exc:
        return Failure(str(exc))


def _cell_values(column: pa.Array[Any], nullable: bool) -> Iterable[str | None]:
    items = column.to_pylist()
    if pa.types.is_string(column.type) and (nullable or not column.null_count):
        return items
    if pa.types.is_integer(column.type) and not column.null_count:
        return map(str, items)
    return (format_value(value, nullable) for value in items)


def _page_bytes(batch: pa.RecordBatch, nullable: bool, remaining: int) -> bytes | None:
    # Arrow buffer size includes offsets and validity bits. Only raw UTF-8
    # bytes provide a safe lower bound on the size of the JSON string fields.
    if batch.nbytes > remaining:
        text_size = sum(
            int(pc.sum(pc.binary_length(col)).as_py() or 0)
            for col in batch.columns
            if isinstance(col, (pa.StringArray, pa.LargeStringArray))
        )
        if text_size > remaining:
            return None
    rows = zip(*(_cell_values(col, nullable) for col in batch.columns), strict=True)
    page = _json_bytes(list(rows))
    return page if len(page) <= remaining else None


def _encode(
    engine: Connector,
    sql: str,
    params: tuple[Any, ...] | None,
    options: dict[str, str],
    nullable: bool,
    budget: int,
) -> Result | None:
    expressions = _parse_snowflake(sql)
    if len(expressions) != 1:
        raise ValueError("Submit exactly one SQL statement per request")
    with engine.connect(**options, paramstyle="qmark") as conn:
        pages: list[bytes] = []
        partitions: list[dict[str, int]] = []
        count = size = 0

        def encode_batch(batch: pa.RecordBatch) -> None:
            nonlocal size, count
            # Keep draining to observe late failures. A partial result is unusable.
            if size > budget:
                return
            page = _page_bytes(batch, nullable, budget - size)
            if page is None:
                size = budget + 1
                pages.clear()
                partitions.clear()
                return
            size += len(page)
            count += batch.num_rows
            partitions.append(
                {"rowCount": batch.num_rows, "uncompressedSize": len(page)}
            )
            pages.append(page)

        cur = conn.cursor()._execute_batches(
            expressions[0], params, PARTITION_SIZE, encode_batch
        )
        if size > budget:
            return None
        if not pages:
            pages.append(b"[]")
            partitions.append({"rowCount": 0, "uncompressedSize": 2})
        result: dict[str, Any] = {
            "resultSetMetaData": {
                "numRows": count,
                "format": "jsonv2",
                "rowType": cur.rowtype,
                "partitionInfo": partitions,
            },
        }
        verb = sql.lstrip().split()[0].upper()
        stat = {
            "INSERT": "numRowsInserted",
            "UPDATE": "numRowsUpdated",
            "DELETE": "numRowsDeleted",
        }.get(verb)
        if stat:
            result["stats"] = {stat: cur.rowcount}
        return Result(_json_bytes(result), tuple(pages))


def _error(message: str, status: int = 422, **extra: Any) -> Response:
    return JSONResponse(
        {"message": message, "code": str(status) + "000", "sqlState": "42000", **extra},
        status_code=status,
    )


def _respond(
    job: Statement, partition: str = "0", *, accepted: bool = False
) -> Response:
    info: dict[str, Any] = {
        "statementHandle": job.handle,
        "statementStatusUrl": "/api/v2/statements/" + job.handle,
    }
    if accepted or not job.future.done():
        return JSONResponse(info, status_code=202)
    if job.future.cancelled():
        return _error("Statement was canceled", **info)
    if error := job.error:
        return _error(error.message, code=error.code, sqlState=error.sql_state, **info)
    if job.oversized:
        return _error(
            "Statement completed but the result exceeded the local cache limit. Reduce the result or raise the limit.",
            410,
            **info,
        )
    result = job.result
    if result is None:
        return _error(
            "Statement completed but its result was evicted. Check the target before submitting a new write.",
            410,
            **info,
        )
    if (
        not partition.isdecimal()
        or len(partition) > 10
        or int(partition) >= len(result.pages)
    ):
        return _error("Partition is out of range", **info)
    # Both objects and the page are already JSON. Keep one metadata copy
    # even when partitionInfo describes many pages.
    body = b"".join(
        (
            _json_bytes(info)[:-1],
            b",",
            result.metadata[1:-1],
            b',"data":',
            result.pages[int(partition)],
            b"}",
        )
    )
    return Response(body, media_type="application/json")


async def _wait(job: Statement) -> Response:
    # A disconnected poller must not cancel another client's retained write.
    future = asyncio.wrap_future(job.future)
    await asyncio.wait([future])
    if not future.cancelled():
        future.exception()
    return _respond(job)


async def submit_statement(request: Request) -> Response:
    try:
        body = await request.json()
        if (
            not isinstance(body, dict)
            or not isinstance(body.get("statement"), str)
            or not body["statement"].strip()
        ):
            raise ValueError("SQL statement is required")
        sql = body["statement"]
        options = {
            key: body[key]
            for key in ("database", "schema", "warehouse", "role")
            if body.get(key) is not None
        }
        if not all(isinstance(value, str) for value in options.values()):
            raise ValueError("Invalid session options")
        if body.get("timeout") or body.get("parameters"):
            raise ValueError("Statement timeout and parameters are unsupported")
        params = bindings(body.get("bindings", {}))
        nullable = request.query_params.get("nullable", "true").lower() != "false"
        query = request.query_params
        request_id = query.get("requestId")
        retry = query.get("retry", "false").lower()
        if (
            len(query.getlist("retry")) > 1
            or len(query.getlist("requestId")) > 1
            or retry not in ("true", "false")
            or (request_id is not None and not request_id.strip())
            or (retry == "true" and not request_id)
        ):
            raise ValueError("Use one nonempty requestId and retry=true or retry=false")
        # Do not keep a second copy of the SQL and binding values in history.
        identity = (
            sha256(json.dumps([body, nullable], sort_keys=True).encode()).hexdigest()
            if request_id
            else ""
        )
        engine = request.app.state.engine
        jobs: StatementManager = request.app.state.jobs
    except (ValueError, TypeError) as exc:
        return _error(str(exc))
    try:
        job = jobs.submit(
            request_id,
            identity,
            lambda: _execute(
                engine, sql, params, options, nullable, jobs.result_cache_bytes
            ),
            sql,
            replay_only=retry == "true",
        )
    except KeyError:
        return _error(
            "No retained request for this ID. Check the target before sending a new write.",
            404,
        )
    except OverflowError as exc:
        return _error(str(exc), 429)
    except ValueError as exc:
        return _error(str(exc), 409)
    if request.query_params.get("async", "false").lower() == "true":
        return _respond(job, accepted=True)
    return await _wait(job)


def _lookup(request: Request) -> Statement | None:
    jobs: StatementManager = request.app.state.jobs
    return jobs.get(request.path_params["statementHandle"])


async def get_statement_status(request: Request) -> Response:
    job = _lookup(request)
    if not job:
        return _error("Statement not found", 404)
    return _respond(job, request.query_params.get("partition", "0"))


async def cancel_statement(request: Request) -> Response:
    job = _lookup(request)
    if not job:
        return _error("Statement not found", 404)
    if not job.future.cancel():
        return _error(
            "Only queued statements can be canceled", 409, statementHandle=job.handle
        )
    return JSONResponse({"statementHandle": job.handle, "status": "canceled"})


async def retry_statement(request: Request) -> Response:
    job = _lookup(request)
    if not job:
        return _error("Statement not found", 404)
    if job.status != "failed" or job.retry is None:
        return _error("Statement cannot be retried")
    try:
        retry = request.app.state.jobs.submit(
            None, job.identity, job.retry, job.sql, retry_of=job.handle
        )
    except KeyError:
        return _error("Statement not found", 404)
    except OverflowError as exc:
        return _error(str(exc), 429)
    except ValueError as exc:
        return _error(str(exc), 409)
    return await _wait(retry)


async def get_query_history(request: Request) -> Response:
    jobs: StatementManager = request.app.state.jobs
    status = request.query_params.get("status")
    try:
        limit = int(request.query_params.get("limit", "100"))
    except ValueError:
        return _error("Invalid query limit")
    if limit < 0:
        return _error("Invalid query limit")
    history = [
        {"statementHandle": j.handle, "sqlText": j.sql, "status": j.status}
        for j in jobs.history()
        if not status or j.status == status
    ]
    return JSONResponse({"queries": history[:limit], "total": len(history)})
