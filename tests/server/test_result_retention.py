import gc
import json
import weakref
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from starlette.testclient import TestClient

from snowduck.server import create_app
from snowduck.server.sql_api.statement_manager import Result, StatementManager

API = "/api/v2/statements"


def test_result_bytes():
    app = create_app(result_cache_bytes=12_000)
    jobs = app.state.jobs
    with TestClient(app) as c:
        sql = "SELECT repeat('📘',1) FROM range(1001)"
        first = c.post(API, json={"statement": sql}).json()
        parts = first["resultSetMetaData"]["partitionInfo"]
        assert [p["rowCount"] for p in parts] == [1000, 1]
        assert parts[0]["uncompressedSize"] == len(
            json.dumps(
                first["data"], ensure_ascii=False, separators=(",", ":")
            ).encode()
        )
        assert 9000 < jobs.retained_bytes <= 12_000
        second = c.post(API, json={"statement": sql}).json()
        assert c.get(first["statementStatusUrl"]).status_code == 410
        url = second["statementStatusUrl"]
        assert c.get(url).json() == second
        assert c.get(url + "?partition=1").json()["data"] == [["📘"]]
        assert 9000 < jobs.retained_bytes <= 12_000
        oversized = c.post(API, json={"statement": "SELECT REPEAT('x', 16000)"})
        assert oversized.status_code == 410
        assert "exceed" in oversized.json()["message"].lower()
        assert c.get(url).json() == second
        assert (
            c.post(oversized.json()["statementStatusUrl"] + "/retry").status_code == 422
        )
        assert (
            c.post(API, json={"statement": "SELECT 1 WHERE FALSE"}).json()["data"] == []
        )
    assert jobs.retained_bytes == 0


def test_evicted_replay():
    app = create_app(result_cache_bytes=1400)
    with TestClient(app) as c:
        c.post(API, json={"statement": "CREATE TABLE sink (v INTEGER)"})
        body = {"statement": "INSERT INTO sink VALUES(1)"}
        start = c.post(API + "?requestId=write", json=body)
        assert start.status_code == 200
        assert c.post(API, json={"statement": "SELECT REPEAT('x', 880)"}).is_success
        retry = API + "?requestId=write&retry=true"
        assert c.post(retry, json=body).status_code == 410
        assert c.post(retry, json={"statement": "SELECT 1"}).status_code == 409
        app.state.jobs.capacity = len(app.state.jobs.history())
        for _ in range(3):
            assert c.post(API, json={"statement": "SELECT 1"}).is_success
        assert c.get(start.json()["statementStatusUrl"]).status_code == 404
        assert c.post(retry, json=body).status_code == 404
        assert c.post(API, json={"statement": "SELECT * FROM sink"}).json()["data"] == [
            ["1"]
        ]


def test_retry_namespace_and_validation():
    with TestClient(create_app()) as c:
        body = {"statement": "INSERT INTO sink VALUES(1)"}
        failed = c.post(API, json=body).json()
        c.post(API, json={"statement": "CREATE TABLE sink (v INTEGER)"})
        for query in [
            "retry=true",
            "retry=bad&requestId=w",
            "requestId=",
            "requestId=a&requestId=b",
            "requestId=a&retry=true&retry=false",
        ]:
            assert c.post(API + "?" + query, json=body).status_code == 422
        assert c.post(API + "?requestId=lost&retry=true", json=body).status_code == 404
        external = "retry:" + failed["statementHandle"]
        assert c.post(
            API, params={"requestId": external}, json={"statement": "SELECT 1"}
        ).is_success
        retry = failed["statementStatusUrl"] + "/retry"
        with ThreadPoolExecutor(max_workers=4) as pool:
            handles = set(
                pool.map(lambda _: c.post(retry).json()["statementHandle"], range(8))
            )
        assert len(handles) == 1
        assert c.post(API, json={"statement": "SELECT * FROM sink"}).json()["data"] == [
            ["1"]
        ]


def test_failure_drops_traceback():
    class Payload:
        pass

    refs = []

    def fail():
        payload = Payload()
        refs.append(weakref.ref(payload))
        raise RuntimeError("private-marker")

    manager = StatementManager()
    try:
        job = manager.submit(None, "", fail)
        assert job.future.result(timeout=3) is None
        gc.collect()
        assert refs[0]() is None and job.status == "failed"
        assert "private-marker" not in repr(job.error)
    finally:
        manager.close()


@pytest.mark.parametrize("bad", [0, -1, True, 0.5])
def test_bad_cache_limit(bad):
    with pytest.raises(ValueError, match="positive"):
        create_app(result_cache_bytes=bad)


def test_cache_follows_completion_order():
    release = Event()
    jobs = StatementManager(workers=2, result_cache_bytes=4)

    def slow():
        assert release.wait(10)
        return Result(b"{}", (b"[]",))

    try:
        first = jobs.submit(None, "slow", slow)
        second = jobs.submit(None, "fast", lambda: Result(b"{}", (b"[]",)))
        second.future.result(10)
        assert second.result is not None
        release.set()
        first.future.result(10)
        assert first.result is not None and second.result is None
        assert jobs.retained_bytes == 4
    finally:
        release.set()
        jobs.close()
    assert jobs.retained_bytes == 0


def test_write_statistics_count_affected_rows():
    with TestClient(create_app()) as c:
        assert c.post(
            API, json={"statement": "CREATE TABLE bulk (i INTEGER)"}
        ).is_success
        res = c.post(
            API, json={"statement": "INSERT INTO bulk SELECT i FROM range(1001) t(i)"}
        )
        assert res.json()["stats"] == {"numRowsInserted": 1001}
