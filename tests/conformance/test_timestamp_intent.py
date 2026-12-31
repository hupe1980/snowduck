from datetime import timedelta

import pytest
import snowflake.connector
from starlette.testclient import TestClient

import snowduck
from snowduck.server import create_app

SAMPLE = """SELECT '2024-06-15 12:00:00.123456'::TIMESTAMP_NTZ AS n,
 '2024-06-15 12:00:00.123456 +0200'::TIMESTAMP_LTZ AS l,
 '2024-06-15 12:00:00.123456 +0200'::TIMESTAMP_TZ AS z"""
KINDS = ["timestamp_ntz", "timestamp_ltz", "timestamp_tz"]
VIEW = """VIEW local_times AS SELECT CONVERT_TIMEZONE('America/New_York', d) AS ny
    FROM (VALUES ('2024-11-03 05:30'::TIMESTAMP_NTZ),('2024-11-03 06:30'::TIMESTAMP_NTZ)) t(d) ORDER BY d"""


def test_ltz_declaration(tmp_path):
    opts = dict(db_file=str(tmp_path / "local.duckdb"), database="DB", schema="PUBLIC")
    with snowduck.connect(**opts) as db:
        c = db.cursor()
        c.execute("CREATE TABLE stamps(n TIMESTAMP_NTZ,l TIMESTAMP_LTZ,z TIMESTAMP_TZ)")
        c.execute("INSERT INTO stamps " + SAMPLE)
        c.execute("CREATE TABLE derived AS " + SAMPLE)
        for sql in [SAMPLE, "SELECT * FROM stamps", "SELECT * FROM derived"]:
            c.execute(sql)
            assert [x["type"] for x in c.rowtype] == KINDS
            assert c.fetchone()[1].timestamp() == 1718445600.123456
    with snowduck.connect(**opts) as db:
        c = db.cursor()
        c.execute("ALTER SESSION SET TIMEZONE='Asia/Kathmandu'")
        assert [x[1] for x in c.execute("DESC TABLE stamps").fetchall()] == [
            x.upper() + "(9)" for x in KINDS
        ]
        c.execute("ALTER TABLE stamps RENAME COLUMN l TO moved")
        c.execute("SELECT moved AS other_time FROM stamps")
        assert c.rowtype[0]["type"] == "timestamp_ltz"
        t = c.fetchone()[0]
        assert (t.hour, t.minute, t.timestamp()) == (15, 45, 1718445600.123456)
        for stmt, kind in [
            ("ALTER COLUMN moved SET DATA TYPE TIMESTAMP_TZ", "timestamp_tz"),
            ("ADD COLUMN extra TIMESTAMP_LTZ", "timestamp_ltz"),
            ("DROP COLUMN extra", "timestamp_tz"),
            ("ADD COLUMN extra TIMESTAMP_TZ", "timestamp_tz"),
        ]:
            c.execute("ALTER TABLE stamps " + stmt)
            c.execute("SELECT * FROM stamps")
            assert c.rowtype[-1]["type"] == kind


def test_view_zone(tmp_path):
    opts = dict(db_file=str(tmp_path / "local.duckdb"), database="DB", schema="PUBLIC")
    with snowduck.connect(**opts) as db:
        c = db.cursor()
        c.execute("CREATE " + VIEW)

    with snowduck.connect(**opts) as db:
        c = db.cursor()
        rows = c.execute(
            "SELECT ny AS shifted, ny AS original FROM local_times"
        ).fetchall()
        assert [(a.hour, b.utcoffset()) for a, b in rows] == [
            (1, timedelta(hours=-4)),
            (1, timedelta(hours=-5)),
        ]
        c.execute(
            "CREATE OR REPLACE " + VIEW.replace("America/New_York", "Asia/Kathmandu")
        )
        c.execute("CREATE " + VIEW.replace("VIEW ", "VIEW IF NOT EXISTS "))
        assert c.execute("SELECT * FROM local_times").fetchone()[
            0
        ].utcoffset() == timedelta(hours=5, minutes=45)
        z = c.execute(SAMPLE).fetchone()[2]
        assert (z.hour, z.utcoffset()) == (12, timedelta(hours=2))
        c.execute("DROP VIEW local_times")
        c.execute("CREATE VIEW local_times AS SELECT 1 AS ny")
        assert c.execute("SELECT * FROM local_times").fetchone() == (1,)


def test_api_time_types():
    with TestClient(create_app()) as client:
        body = client.post("/api/v2/statements", json={"statement": SAMPLE}).json()
        assert body["data"] == [
            ["1718452800.123456", "1718445600.123456", "1718445600.123456 1560"]
        ]
        assert [x["type"] for x in body["resultSetMetaData"]["rowType"]] == KINDS


@pytest.mark.parametrize("fmt", ["arrow", "json"])
def test_driver_time_types(server, fmt):
    with snowflake.connector.connect(**server, network_timeout=10) as db:
        c = db.cursor()
        c.execute("ALTER SESSION SET TIMEZONE='Asia/Kathmandu'")
        params = {"PYTHON_CONNECTOR_QUERY_RESULT_FORMAT": fmt.upper()}
        n, local, z = c.execute(SAMPLE, _statement_params=params).fetchone()
        assert c._query_result_format == fmt
        assert n.hour == 12 and n.tzinfo is None and n.microsecond == 123456
        assert (local.hour, local.minute) == (15, 45)
        assert local.timestamp() == z.timestamp() == 1718445600.123456
        assert (z.hour, z.utcoffset()) == (12, timedelta(hours=2))
        t, before, epoch = c.execute(
            "SELECT TIME '01:02:03', TIMESTAMP '1969-12-31 23:59:59.500',TIMESTAMP '1970-01-01 00:00:00'",
            _statement_params=params,
        ).fetchone()
        assert str(t) == "01:02:03"
        assert str(before) == "1969-12-31 23:59:59.500000"
        assert str(epoch) == "1970-01-01 00:00:00"
