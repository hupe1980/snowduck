from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError

import snowduck

ZONE = "America/New_York"
UTC_TIMES = [
    datetime.fromisoformat(x)
    for x in [
        "2024-01-01 12:00",
        "2024-03-10 06:59:59",
        "2024-03-10 07:00",
        "2024-06-15 12:00",
        "2024-11-03 05:30",
        "2024-11-03 06:30",
    ]
]
OVERLAP = """SELECT CONVERT_TIMEZONE('America/New_York', d) AS ny
    FROM (VALUES ('2024-11-03 05:30'::TIMESTAMP_NTZ),('2024-11-03 06:30'::TIMESTAMP_NTZ)) t(d) ORDER BY d"""


def test_wall_clocks(cursor):
    for utc in UTC_TIMES:
        local = utc.replace(tzinfo=timezone.utc).astimezone(ZoneInfo(ZONE))
        query = "SELECT CONVERT_TIMEZONE(?, ?, ?::TIMESTAMP_NTZ), ?, CONVERT_TIMEZONE('America/New_York', ?::TIMESTAMP_NTZ)"
        wall, marker, aware = cursor.execute(
            query, ("UTC", ZONE, utc, 13, utc)
        ).fetchone()
        assert wall == local.replace(tzinfo=None)
        assert marker == 13
        assert aware.utcoffset() == local.utcoffset()
        assert aware.astimezone(timezone.utc).replace(tzinfo=None) == utc
        assert [x["type"] for x in cursor.rowtype] == [
            "timestamp_ntz",
            "fixed",
            "timestamp_tz",
        ]
    assert cursor.execute(
        "SELECT CONVERT_TIMEZONE('UTC', 'America/New_York', '2024-06-15 12:00'::TIMESTAMP_NTZ)"
    ).fetchone() == (datetime(2024, 6, 15, 8),)
    assert cursor.execute(
        "SELECT CONVERT_TIMEZONE('UTC','UTC',NULL),CONVERT_TIMEZONE('UTC',NULL)"
    ).fetchone() == (None, None)


def test_session_zone():
    sql = """SELECT CURRENT_TIMEZONE(),CONVERT_TIMEZONE('UTC', '2024-06-15 12:00'::TIMESTAMP_NTZ),
    CONVERT_TIMEZONE('Asia/Kathmandu','2024-06-15 12:00:00+02:00'::TIMESTAMP_TZ)"""
    with (
        snowduck.Connector(timezone="Europe/Berlin") as owner,
        owner.connect() as a,
        owner.connect() as b,
    ):
        x = a.cursor()
        x.execute("ALTER SESSION SET TIMEZONE='America/Los_Angeles'")
        for conn, zone, hour in [
            (a, "America/Los_Angeles", 19),
            (b, "Europe/Berlin", 10),
            (a, "America/Los_Angeles", 19),
        ]:
            cur = conn.cursor()
            name, utc, ktm = cur.execute(sql).fetchone()
            assert name == zone and utc.hour == hour and utc.utcoffset() == timedelta()
            assert ktm.utcoffset() == timedelta(hours=5, minutes=45) and ktm.hour == 15
            assert (
                cur.execute("SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION").fetchone()[1]
                == zone
            )
        x.execute("BEGIN")
        with pytest.raises(ProgrammingError):
            x.execute("ALTER SESSION SET AUTOCOMMIT=TRUE, TIMEZONE='Mars/Nowhere'")
        assert (
            a.in_transaction and x.execute(sql).fetchone()[0] == "America/Los_Angeles"
        )
        x.execute("ROLLBACK")
        x.execute("ALTER SESSION UNSET TIMEZONE")
        assert x.execute(sql).fetchone()[0] == "Europe/Berlin"


def test_target_projection(cursor):
    sql = """SELECT CONVERT_TIMEZONE('Asia/Kathmandu',d) AS t, CONVERT_TIMEZONE('America/New_York',d) AS t,
    TO_TIMESTAMP_NTZ(CONVERT_TIMEZONE('America/New_York',d)), d FROM (SELECT '2024-06-15 12:00'::TIMESTAMP_NTZ d)"""
    a, b, c, d = cursor.execute(sql).fetchone()
    assert a.utcoffset() == timedelta(hours=5, minutes=45)
    assert b.utcoffset() == timedelta(hours=-4)
    assert c == datetime(2024, 6, 15, 8) and d == datetime(2024, 6, 15, 12)
    with pytest.raises(ProgrammingError):
        cursor.execute("SELECT CONVERT_TIMEZONE('Not/AZone', CURRENT_TIMESTAMP())")


def test_zone_wire(server):
    from starlette.testclient import TestClient

    from snowduck.server import create_app

    with TestClient(create_app()) as client:
        r = client.post("/api/v2/statements", json={"statement": OVERLAP})
        assert r.json()["data"] == [["1730611800 1200"], ["1730615400 1140"]]
    with snowflake.connector.connect(**server, network_timeout=10) as conn:
        c = conn.cursor()
        rows = c.execute(OVERLAP).fetchall()
        assert [(d.hour, d.minute, d.utcoffset()) for (d,) in rows] == [
            (1, 30, timedelta(hours=-4)),
            (1, 30, timedelta(hours=-5)),
        ]
