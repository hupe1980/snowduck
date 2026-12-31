from datetime import timedelta

import snowflake.connector
from snowflake.connector.constants import FIELD_ID_TO_NAME
from starlette.testclient import TestClient

from snowduck.server import create_app

CTE = """WITH a(items,details,stamp) AS (
SELECT [1], OBJECT_CONSTRUCT('a',1), '2024-06-01'::TIMESTAMP_LTZ
) SELECT x.details AS same, x.items AS same, x.stamp FROM (SELECT * FROM a) x"""
TYPES = ["object", "array", "timestamp_ltz"]


def fields(c, sql):
    c.execute(sql)
    return [field["type"] for field in c.rowtype]


def test_scoped_projection(cursor):
    for sql in [CTE, CTE + " WHERE FALSE"]:
        assert fields(cursor, sql) == TYPES
        assert [
            FIELD_ID_TO_NAME[f.type_code].lower() for f in cursor.describe(sql)
        ] == TYPES
    cursor.execute("CREATE TABLE a (payload ARRAY NOT NULL)")
    cursor.execute("CREATE TABLE b (payload OBJECT NOT NULL)")
    sql = "SELECT b.payload AS x,a.payload AS x FROM a LEFT JOIN b ON TRUE"
    assert fields(cursor, sql) == ["object", "array"]
    assert [f["nullable"] for f in cursor.rowtype] == [True, False]
    assert fields(cursor, "SELECT a.*,b.* FROM a JOIN b ON TRUE") == ["array", "object"]
    assert fields(
        cursor,
        "WITH a AS (SELECT OBJECT_CONSTRUCT('x',1) AS payload) SELECT payload FROM A",
    ) == ["object"]


def test_union_agreement(cursor):
    c = cursor
    c.execute("CREATE TABLE t(k ARRAY)")
    sql = "SELECT k AS a FROM t UNION ALL SELECT [1] AS b"
    assert fields(c, sql) == ["array"]
    c.execute("CREATE OR REPLACE TABLE t(k OBJECT)")
    assert fields(c, sql) == ["variant"]
    assert fields(
        c,
        "SELECT '2024-01-01'::TIMESTAMP_LTZ UNION ALL SELECT '2024-01-01'::TIMESTAMP_TZ",
    ) == ["timestamp_tz"]
    first = (
        "SELECT CONVERT_TIMEZONE('America/New_York','2024-06-01'::TIMESTAMP_NTZ) AS z"
    )
    assert c.execute(first + " UNION ALL " + first).fetchone()[
        0
    ].utcoffset() == timedelta(hours=-4)
    assert c.execute(
        first + " UNION ALL " + first.replace("New_York", "Chicago")
    ).fetchone()[0].utcoffset() == timedelta(0)


def test_scoped_zone(cursor):
    sql = """WITH ny AS (SELECT CONVERT_TIMEZONE('America/New_York',d) AS shifted
    FROM (VALUES ('2024-11-03 05:30'::TIMESTAMP_NTZ),('2024-11-03 06:30'::TIMESTAMP_NTZ)) t(d) ORDER BY d)
    SELECT shifted FROM ny"""
    cursor.execute("CREATE VIEW zv AS " + sql)
    for statement in [sql, "SELECT * FROM zv"]:
        assert [
            (d.hour, d.utcoffset()) for (d,) in cursor.execute(statement).fetchall()
        ] == [(1, timedelta(hours=-4)), (1, timedelta(hours=-5))]
    with TestClient(create_app()) as client:
        for query in [CTE, CTE + " WHERE FALSE"]:
            body = client.post("/api/v2/statements", json={"statement": query}).json()
            assert [x["type"] for x in body["resultSetMetaData"]["rowType"]] == TYPES
        assert client.post("/api/v2/statements", json={"statement": sql}).json()[
            "data"
        ] == [["1730611800 1200"], ["1730615400 1140"]]


def test_driver_projection(server):
    with snowflake.connector.connect(**server, network_timeout=10) as db:
        c = db.cursor()
        for fmt in ["JSON", "ARROW"]:
            c.execute(
                CTE, _statement_params={"PYTHON_CONNECTOR_QUERY_RESULT_FORMAT": fmt}
            )
            assert c._query_result_format == fmt.lower()
            assert [
                FIELD_ID_TO_NAME[f.type_code].lower() for f in c.description
            ] == TYPES
            obj, arr, stamp = c.fetchone()
            assert (obj, arr, stamp.year) == ('{"a":1}', "[1]", 2024)
