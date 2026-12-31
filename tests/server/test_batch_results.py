from sqlglot import exp
from starlette.testclient import TestClient

from snowduck.connector.cursor import Cursor
from snowduck.server import create_app

API = "/api/v2/statements"


def test_bounded_select(monkeypatch):
    tables = []
    columns = Cursor._columns

    def inspect(self, query, rows, sources=None):
        if isinstance(query, exp.Query):
            tables.append(self._arrow_table is not None)
        return columns(self, query, rows, sources)

    monkeypatch.setattr(Cursor, "_columns", inspect)
    app = create_app(result_cache_bytes=1024)
    with TestClient(app) as c:
        sql = "SELECT i, repeat('x', 1024) FROM range(10001) t(i)"
        res = c.post(API, json={"statement": sql})
        assert res.status_code == 410
        assert app.state.jobs.retained_bytes == 0
        assert c.post(API, json={"statement": "SELECT 42"}).json()["data"] == [["42"]]
        assert tables == [False, False]


def test_batch_metadata():
    with TestClient(create_app()) as c:

        def query(sql):
            return c.post(API, json={"statement": sql}).json()

        sql = "SELECT i AS n, i+10 AS n, NULL AS missing FROM range(2001) t(i)"
        res = query(sql + " ORDER BY i")
        meta = res["resultSetMetaData"]
        assert meta["numRows"] == 2001
        assert [p["rowCount"] for p in meta["partitionInfo"]] == [1000, 1000, 1]
        assert [col["name"] for col in meta["rowType"]] == ["N", "N", "MISSING"]
        rows = res["data"]
        for page in [1, 2]:
            later = c.get(res["statementStatusUrl"], params={"partition": page}).json()
            assert later["resultSetMetaData"] == meta
            rows.extend(later["data"])
        assert rows == [[str(i), str(i + 10), None] for i in range(2001)]
        empty = query(sql + " WHERE FALSE")
        assert (
            empty["data"] == []
            and empty["resultSetMetaData"]["rowType"] == meta["rowType"]
        )
        assert empty["resultSetMetaData"]["partitionInfo"] == [
            {"rowCount": 0, "uncompressedSize": 2}
        ]
        assert query("SELECT 1 FROM range(1000)")["resultSetMetaData"][
            "partitionInfo"
        ] == [{"rowCount": 1000, "uncompressedSize": 6001}]


def test_error_after_first_page():
    calls = []

    def predicate(i):
        calls.append(i)
        return True

    with TestClient(
        create_app(result_cache_bytes=1024, ai_functions={"AI_FILTER": predicate})
    ) as c:
        r = c.post(
            API, json={"statement": "SELECT AI_FILTER(i) FROM range(10001) t(i)"}
        )
        assert r.status_code == 410 and len(calls) == 10001
        err = c.post(
            API, json={"statement": "SELECT 4/(i-9000) FROM range(10001) t(i)"}
        )
        assert err.status_code == 422 and err.json()["code"] == "100051"


def test_multi_statement_rejected_before_connection(monkeypatch):
    app = create_app()
    with TestClient(app) as c:
        connected = []

        def attempted(*args, **kwargs):
            connected.append(True)
            raise AssertionError

        monkeypatch.setattr(app.state.engine, "connect", attempted)
        r = c.post(API, json={"database": "EARLY", "statement": "SELECT 1; SELECT 2"})
        assert r.status_code == 422
        assert not connected
