+++
title = "Use the Snowflake SQL API locally"
description = "Submit SQL, bind values, poll asynchronous statements and connect a local Snowflake driver."
weight = 6
[extra]
label = "HTTP server"
+++

Run the SnowDuck server on `127.0.0.1:8000`. Use dummy credentials and trusted SQL only. The server has no access controls and queries can read local files.

```bash
python -m pip install 'snowduck[server]'
snowduck
```

## Submit SQL

```bash
curl -fsS 'http://127.0.0.1:8000/api/v2/statements?requestId=demo-42' \
  -H 'Content-Type: application/json' \
  -d '{"statement":"SELECT ? + 2 AS total",
       "bindings":{"1":{"type":"FIXED","value":"40"}}}'
```

The response contains `"data":[["42"]]`. Decode values using `resultSetMetaData.rowType`. SQL NULL appears as JSON null unless you request `nullable=false`.

- Submit one statement per request. Each opens a session. Include `database` and `schema` to address the same committed tables.
- Number bindings consecutively from 1. Use scalar numbers, booleans, text or hexadecimal binary values.
- Omit statement timeouts and session parameters. The local API rejects them.

SQL execution errors return HTTP 422 with a six-digit `code` and `sqlState` when available. For example, an unsupported historical source reports `0A000`. Correct the SQL before retrying.

## Poll results and retry safely

Add `?async=true` to receive a handle with HTTP 202. Follow `statementStatusUrl` until you receive a result or an error. Read `resultSetMetaData.partitionInfo` and use `?partition=1` to fetch the second partition.

| Method and path | Behavior |
|---|---|
| `POST /api/v2/statements` | Submit SQL. Supply a unique `requestId` query parameter for replay. |
| `GET /api/v2/statements/{handle}` | Read status or fetch a zero-based result partition. |
| `POST /api/v2/statements/{handle}/cancel` | Cancel a queued statement. Running or finished work cannot be canceled. |
| `GET /api/v2/query-history` | Inspect recent statements in this server process. |

Choose a fresh `requestId` on the first submission. If the response is lost, resend the same body and `nullable` setting to `/api/v2/statements?requestId=demo-42&retry=true`. SnowDuck looks up the original request without executing SQL again. A server restart clears request IDs. A replay then returns 404.

| HTTP status | What to do |
|---|---|
| 404 | The handle or request ID is unknown. Check the target table before starting a new write. |
| 409 | The ID belongs to different inputs. Check the original body and `nullable` setting. |
| 410 | The statement completed. Its result was evicted or too large to keep. Avoid repeating a write. |
| 422 | Check the SQL, bindings and request parameters. A replay needs exactly one nonempty ID. |
| 429 | All statement slots are busy. Wait before submitting more work. |

The local extension `POST /api/v2/statements/{handle}/retry` starts a **new execution** of a failed statement. Use it only when repeating the work is safe.

## Result limits

| Resource | Limit |
|---|---|
| Concurrent jobs | 4 |
| Statement handles | 128. New submissions displace the oldest finished handle. |
| Rows per partition | Up to 1,000 |
| Completed results | 64 MiB total for encoded data and metadata. The oldest completed results expire first. |

A result larger than the cache returns 410 without evicting other results. A submission without `retry=true` can run again once its ID expires.

Set `SNOWDUCK_RESULT_CACHE_BYTES=4194304` or pass `create_app(result_cache_bytes=4194304)` for a 4 MiB cache. Use a positive integer. The limit excludes in-flight results, statement history and driver responses. Limit rows and columns in SQL to reduce peak memory.

For `TIMESTAMP_LTZ`, the SQL API returns epoch seconds. `TIMESTAMP_TZ` adds a space and the UTC offset in minutes plus 1440. For example, `1718445600 1560` is noon at UTC+02:00 on June 15, 2024.

## Connect a Python driver

For [manual transactions](@/docs/testing.md#test-rollback), pass `autocommit=False` and reuse the same driver connection. Each SQL API submission has its own session.

Use `snowflake.connector.connect(account="test", user="test", password="test", host="127.0.0.1", port=8000, protocol="http", database="DEV_DB", schema="PUBLIC")` to test driver behavior through HTTP. For in-process tests, the [scoped patch](@/docs/testing.md) avoids starting a server.

The driver endpoint accepts `queryResultFormat` and the Python connector’s `PYTHON_CONNECTOR_QUERY_RESULT_FORMAT` statement parameter. Choose `ARROW` or `JSON`. If neither is present, the endpoint uses the client headers. Temporal fields in driver JSON use the fractional precision declared in the result metadata.

## Stream rows

From a second terminal, open a channel and append two rows. The example uses `jq` to read the next token.

```bash
base=http://127.0.0.1:8000/v2/streaming
channel=/databases/DEV_DB/schemas/PUBLIC/pipes/ITEMS/channels/demo
token=$(curl -fsS -X PUT "$base$channel" | jq -r .next_continuation_token)
printf '%s\n' '{"n":1}' '{"n":2}' | curl -fsS \
  "$base/data$channel/rows?continuationToken=$token" \
  -H 'Content-Type: application/x-ndjson' --data-binary @-
```

Expect `rows_inserted` to be 2. Submit `SELECT * FROM DEV_DB.PUBLIC.ITEMS ORDER BY n` through the SQL API to read the rows.

The local Snowpipe Streaming subset accepts newline-delimited JSON objects through the channel endpoints under `/v2/streaming/`. Open a channel and send its continuation token with the next batch. Use the new token from each successful response. Records in a batch must have the same fields. A failed batch leaves the committed offset unchanged.

## Configure the process

Use `--host` and `--port` for the listener. Set `SNOWDUCK_DB_PATH` for persistent data and `SNOWDUCK_STAGE_DIR` for staged files. Run one worker to keep sessions, handles and channels together.

To run the published Docker image on loopback, use the following command.

```bash
docker run --rm -p 127.0.0.1:8000:8000 ghcr.io/hupe1980/snowduck:latest
```
