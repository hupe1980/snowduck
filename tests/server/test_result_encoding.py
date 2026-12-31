import json

import pytest
from starlette.testclient import TestClient

from snowduck.server import create_app
from snowduck.server.sql_api import handlers

API = "/api/v2/statements"


def test_reject_large_text(monkeypatch):
    sizes = []
    encode = handlers._json_bytes

    def track(value):
        if isinstance(value, list):
            sizes.append(len(value))
        return encode(value)

    monkeypatch.setattr(handlers, "_json_bytes", track)
    with TestClient(create_app(result_cache_bytes=1024)) as client:
        body = {"statement": "SELECT REPEAT('📘',512) FROM range(1000)"}
        assert client.post(API, json=body).status_code == 410
        assert sizes == []
        assert client.post(API, json={"statement": "SELECT 'ok'"}).status_code == 200
        assert sizes == [1]


@pytest.mark.parametrize("nullable", [True, False])
def test_mixed_page_bytes(nullable):
    sql = """SELECT i AS n,i AS n,'🎲' AS s,NULL::VARCHAR AS t,NULL::INTEGER AS j, i%2=0 AS b,1.20::NUMBER(5,2) AS d FROM range(10) t(i) ORDER BY i"""
    missing = None if nullable else "null"
    expected = [
        [str(i), str(i), "🎲", missing, missing, str(i % 2 == 0).lower(), "1.20"]
        for i in range(10)
    ]
    with TestClient(create_app()) as client:
        res = client.post(
            API, params={"nullable": str(nullable)}, json={"statement": sql}
        ).json()
        assert res["data"] == expected
        assert res["resultSetMetaData"]["partitionInfo"][0]["uncompressedSize"] == len(
            json.dumps(expected, ensure_ascii=False, separators=(",", ":")).encode()
        )


@pytest.mark.parametrize("provider", [True, False])
def test_late_errors(provider):
    def flag(i):
        if provider and i == 65000:
            raise RuntimeError("private-provider-marker")
        return True

    with TestClient(
        create_app(ai_functions={"AI_FILTER": flag}, result_cache_bytes=1024)
    ) as client:
        sql = "SELECT AI_FILTER(i) AS a,i,i+1,i+2,i+3,i+4,i+5,i+6"
        if not provider:
            sql += ",10/(i-65000)"
        sql += " FROM range(70001) t(i)"
        first = client.post(API, json={"statement": sql})
        assert first.status_code == 422
        result = first.json()
        assert client.get(result["statementStatusUrl"]).json() == result
        assert "data" not in result and "\n" not in result["message"]
        assert "private-provider-marker" not in first.text and ".py(" not in first.text
        if provider:
            assert "AI_FILTER" in result["message"]
        else:
            assert (result["code"], result["sqlState"]) == ("100051", "22012")
        assert client.post(API, json={"statement": "SELECT 1"}).json()["data"] == [
            ["1"]
        ]
