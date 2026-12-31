import time
from threading import Event

import pyarrow as pa
import pytest
from starlette.testclient import TestClient

from snowduck.server import create_app
from snowduck.server.arrow import timestamp_to_sf_struct, to_ipc

API = "/api/v2/statements"


@pytest.fixture
def client():
    with TestClient(create_app()) as http:
        yield http


def test_replay_and_async(client):
    def submit(sql, query=""):
        return client.post(API + query, json={"statement": sql})

    assert submit("CREATE TABLE t(n INTEGER)").status_code == 200
    sql = "INSERT INTO t VALUES (1)"
    start = submit(sql, "?requestId=one&async=true")
    assert start.status_code == 202
    handle = start.json()["statementHandle"]
    for _ in range(150):
        status = client.get(API + "/" + handle)
        if status.status_code != 202:
            break
        time.sleep(0.02)
    assert status.status_code == 200
    assert submit(sql, "?requestId=one&retry=true").json()["statementHandle"] == handle
    assert submit("SELECT 1", "?requestId=one").status_code == 409
    assert submit("INSERT INTO t VALUES(2); SELECT 3").status_code == 422
    assert submit("SELECT * FROM t").json()["data"] == [["1"]]
    assert client.post(API + "/" + handle + "/cancel").status_code == 409


@pytest.mark.parametrize(
    "sql",
    [
        "REMOVE @fixture PATTERN='private-marker'",
        "SELECT * FROM source BEFORE(STATEMENT=>'private-marker')",
    ],
)
def test_selection_errors_are_actionable(client, sql, monkeypatch, tmp_path):
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(tmp_path))
    response = client.post(API, json={"statement": sql})
    assert response.status_code == 422
    assert response.json()["sqlState"] == "0A000"
    assert "private-marker" not in response.text
    token = client.post("/session/v1/login-request", json={}).json()["data"]["token"]

    def run(query):
        return client.post(
            "/queries/v1/query-request",
            json={"sqlText": query},
            headers={"Authorization": f'Snowflake Token="{token}"'},
        ).json()

    failed = run(sql)
    assert not failed["success"] and failed["data"]["sqlState"] == "0A000"
    assert "private-marker" not in failed["message"]
    assert run("SELECT 1")["success"]


def test_types_and_partitions(client):
    body = {"statement": "SELECT 17, TRUE, DATE '1970-01-03', 1.50, ';'"}
    result = client.post(API, json=body).json()
    assert [r["type"] for r in result["resultSetMetaData"]["rowType"]] == [
        "fixed",
        "boolean",
        "date",
        "fixed",
        "text",
    ]
    assert result["data"] == [["17", "true", "2", "1.50", ";"]]
    empty = client.post(API, json={"statement": "SELECT 1 WHERE FALSE"}).json()
    for part in ["-1", "1", "x"]:
        assert (
            client.get(
                API + "/" + empty["statementHandle"] + "?partition=" + part
            ).status_code
            == 422
        )


@pytest.mark.parametrize(
    "bindings",
    [
        {"2": {"type": "FIXED", "value": "1"}},
        {"x": {}},
        {"1": {"type": "BOOLEAN", "value": "typo"}},
        {"1": {"type": "FIXED", "value": "xx"}},
        [1],
    ],
)
def test_invalid_bindings(client, bindings):
    assert (
        client.post(
            API, json={"statement": "SELECT ?", "bindings": bindings}
        ).status_code
        == 422
    )


def test_app_isolation_and_diagnostics(client, capsys, caplog):
    token = client.post("/session/v1/login-request", json={}).json()["data"]["token"]
    headers = {"Authorization": f'Snowflake Token="{token}"'}
    client.post("/session?delete=false", headers=headers)
    endpoint = "/queries/v1/query-request"
    data = {
        "sqlText": "SELECT ? AS v",
        "bindings": {"1": {"type": "FIXED", "value": "42"}},
        "queryResultFormat": "json",
    }
    assert client.post(endpoint, headers=headers, json=data).json()["success"]
    with TestClient(create_app()) as other:
        assert other.post(endpoint, headers=headers, json=data).status_code == 401
    assert not client.post(endpoint, headers=headers, json={}).json()["success"]
    client.post("/unknown", content="private-marker")
    client.get("/unknown?private-marker")
    assert "private-marker" not in capsys.readouterr().out + caplog.text


def test_active_jobs_are_bounded_and_cancelable():
    from snowduck.server.sql_api.statement_manager import StatementManager

    started, release = Event(), Event()

    def block():
        started.set()
        release.wait(5)
        return None

    jobs = StatementManager(capacity=2, workers=1)
    try:
        job = jobs.submit("one", "1", block)
        assert started.wait(3)
        queued = jobs.submit("two", "2", block)
        with pytest.raises(OverflowError):
            jobs.submit("three", "3", block)
        assert not job.future.cancel()
        assert queued.future.cancel()
        jobs.submit("three", "3", block)
        assert jobs.get(queued.handle) is None
        assert jobs.get(job.handle) is job
    finally:
        release.set()
        jobs.close()


def test_arrow_shapes_and_timestamps():
    for values in [pa.array([], type=pa.int64()), pa.chunked_array([[1], [2, 3]])]:
        batch = pa.table({"n": values})
        assert pa.ipc.open_stream(to_ipc(batch)).read_all().equals(batch)
    for unit, scale in [("s", 1), ("ms", 1000), ("us", 1000000), ("ns", 1000000000)]:
        ts = pa.array([-1, None], type=pa.timestamp(unit))
        assert timestamp_to_sf_struct(ts).to_pylist() == [
            {"epoch": -1, "fraction": 1000000000 - 1000000000 // scale},
            None,
        ]


def test_quoted_text_is_one_value(client):
    text = "O'Brien; 100% ?"
    binds = {"1": {"type": "TEXT", "value": text}}
    body = {"statement": "SELECT ? AS msg", "bindings": binds}
    assert client.post(API, json=body).json()["data"] == [[text]]


def test_partition_and_failed_retry(client):
    result = client.post(
        API, json={"statement": "SELECT * FROM range(1001) ORDER BY 1"}
    ).json()
    assert len(result["data"]) == 1000
    assert client.get(result["statementStatusUrl"] + "?partition=1").json()["data"] == [
        ["1000"]
    ]
    failed = client.post(
        API,
        json={
            "statement": "INSERT INTO later VALUES(?)",
            "bindings": {"1": {"type": "FIXED", "value": "98"}},
        },
    )
    assert failed.status_code == 422
    client.post(API, json={"statement": "CREATE TABLE later(i INTEGER)"})
    retry = failed.json()["statementStatusUrl"] + "/retry"
    assert client.post(retry).status_code == 200
    assert client.post(retry).status_code == 200
    assert client.post(API, json={"statement": "SELECT * FROM later"}).json()[
        "data"
    ] == [["98"]]


def test_driver_temporal_json(client):
    token = client.post("/session/v1/login-request", json={}).json()["data"]["token"]
    response = client.post(
        "/queries/v1/query-request",
        headers={"Authorization": f'Snowflake Token="{token}"'},
        json={
            "sqlText": "SELECT DATE '1970-01-03', TIME '01:02:03', TIMESTAMP '1969-12-31 23:59:59.500'",
            "queryResultFormat": "json",
        },
    )
    assert response.status_code == 200
    assert response.json()["data"]["rowset"] == [
        ["2", "3723.000000000", "-0.500000000"]
    ]


@pytest.mark.parametrize("empty", [False, True])
def test_logical_columns(client, empty):
    import json
    from base64 import b64decode

    sql = """SELECT OBJECT_CONSTRUCT('a',1) x, OBJECT_DELETE(OBJECT_CONSTRUCT('b',2),'b') y,
                    ARRAY_CONSTRUCT(1,2) z, 'a'||NULL s"""
    if empty:
        sql += " WHERE FALSE"
    types = ["object", "object", "array", "text"]
    result = client.post(API, json={"statement": sql}).json()
    assert [c["type"] for c in result["resultSetMetaData"]["rowType"]] == types
    token = client.post("/session/v1/login-request", json={}).json()["data"]["token"]

    def driver(fmt):
        data = client.post(
            "/queries/v1/query-request",
            headers={"Authorization": f'Snowflake Token="{token}"'},
            json={"sqlText": sql, "queryResultFormat": fmt},
        ).json()["data"]
        assert [c["type"] for c in data["rowtype"]] == types
        return data

    arrow = pa.ipc.open_stream(b64decode(driver("arrow")["rowsetBase64"])).read_all()
    assert [f.metadata[b"logicalType"].decode().lower() for f in arrow.schema] == types
    assert all(pa.types.is_string(f.type) for f in arrow.schema)
    for rows in [
        result["data"],
        driver("json")["rowset"],
        [list(r.values()) for r in arrow.to_pylist()],
    ]:
        decoded = [
            [json.loads(x) if x is not None else None for x in row] for row in rows
        ]
        assert decoded == ([] if empty else [[{"a": 1}, {}, [1, 2], None]])


@pytest.mark.parametrize("numerator,precision", [("9007199254740993", 22), ("n", 38)])
def test_fixed_transport(client, numerator, precision):
    from base64 import b64decode

    failure = client.post(API, json={"statement": "SELECT 1/0"})
    assert failure.status_code == 422
    assert (failure.json()["code"], failure.json()["sqlState"]) == ("100051", "22012")
    sql = f"SELECT {numerator} / 1 AS exact, DIV0NULL(10,NULL) AS zero"
    if numerator == "n":
        setup = "CREATE TABLE amounts AS SELECT 9007199254740993::NUMBER(38,0) AS n"
        assert client.post(API, json={"statement": setup}).is_success
        sql += " FROM amounts"
    rows = [["9007199254740993.000000", "0.000000"]]
    assert client.post(API, json={"statement": sql}).json()["data"] == rows
    token = client.post("/session/v1/login-request", json={}).json()["data"]["token"]
    for fmt in ("json", "arrow"):
        data = client.post(
            "/queries/v1/query-request",
            headers={"Authorization": f'Snowflake Token="{token}"'},
            json={"sqlText": sql, "queryResultFormat": fmt},
        ).json()["data"]
        assert [(c["precision"], c["scale"]) for c in data["rowtype"]] == [
            (precision, 6),
            (8, 6),
        ]
        if fmt == "json":
            assert data["rowset"] == rows
        else:
            arrow = pa.ipc.open_stream(b64decode(data["rowsetBase64"])).read_all()
            assert [str(col[0].as_py()) for col in arrow.columns] == rows[0]
