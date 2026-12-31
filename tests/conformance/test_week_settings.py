from datetime import date, timedelta

import pytest
from snowflake.connector.errors import ProgrammingError

import snowduck


def _week(d, start, policy):
    def first(day):
        return day - timedelta(days=(day.isoweekday() - (start or 1)) % 7)

    year = d.year
    if not policy:
        if d < first(date(year, 1, 4)):
            year -= 1
        elif d >= first(date(year + 1, 1, 4)):
            year += 1
    anchor = first(date(year, 1, 1 if policy else 4))
    number = 1 + (first(d) - anchor).days // 7
    day = d.isoweekday() % 7 if start == 0 else (d - first(d)).days + 1
    return (
        day,
        first(d),
        first(d) + timedelta(days=6),
        number,
        year,
        d.isoweekday(),
        d.isocalendar().week,
        d.isocalendar().year,
    )


def test_week_boundaries(cursor):
    dates = [
        date(year, 1, 1) + timedelta(days=i)
        for year in (2013, 2017, 2021, 2024)
        for i in range(-9, 10)
    ]
    values = ",".join(f"(DATE '{d}')" for d in dates)
    query = f"""SELECT DAYOFWEEK(d),DATE_TRUNC('week',d),LAST_DAY(d,'week'),WEEK(d),
                  YEAROFWEEK(d),DAYOFWEEKISO(d),WEEKISO(d),YEAROFWEEKISO(d)
              FROM (VALUES {values}) t(d) ORDER BY d"""
    for policy in (0, 1):
        for start in range(8):
            cursor.execute(
                f"ALTER SESSION SET WEEK_START={start}, WEEK_OF_YEAR_POLICY={policy}"
            )
            assert cursor.execute(query).fetchall() == [
                _week(d, start, policy) for d in dates
            ]


def test_calendar_isolation():
    sql = """SELECT DAYOFWEEK('2021-01-03'), WEEKOFYEAR('2021-01-03'),
                 YEAROFWEEK('2021-01-03'), DATE_PART('week', DATE '2021-01-03')"""
    with snowduck.Connector() as engine, engine.connect() as a, engine.connect() as b:
        x, y = a.cursor(), b.cursor()
        assert x.execute(sql).fetchone() == (0, 53, 2020, 53)
        x.execute("ALTER SESSION SET WEEK_START=7, WEEK_OF_YEAR_POLICY=1")
        for _ in range(2):
            assert y.execute(sql).fetchone() == (0, 53, 2020, 53)
            assert x.execute(sql).fetchone() == (1, 2, 2021, 2)
        for setting in [
            "WEEK_START=3,WEEK_OF_YEAR_POLICY=2",
            "WEEK_START=-1",
            "WEEK_START='8'",
            "WEEK_OF_YEAR_POLICY=TRUE",
        ]:
            with pytest.raises(ProgrammingError):
                x.execute(f"ALTER SESSION SET {setting}")
            assert x.execute(sql).fetchone() == (1, 2, 2021, 2)
        assert (
            x.execute("SHOW PARAMETERS LIKE 'WEEK_START' IN SESSION").fetchone()[1]
            == "7"
        )
        x.execute("ALTER SESSION UNSET WEEK_START, WEEK_OF_YEAR_POLICY")
        assert x.execute(sql).fetchone() == (0, 53, 2020, 53)


def test_week_differences(cursor):
    a, b = date(2021, 1, 2), date(2021, 1, 3)
    query = "SELECT DATEDIFF(week,?,?), DATEDIFF('week',?,?), DATE_TRUNC('week',?), LAST_DAY(?,'week'), ?"
    assert cursor.execute(query, (a, b, b, a, b, b, 44)).fetchone() == (
        0,
        0,
        date(2020, 12, 28),
        b,
        44,
    )
    cursor.execute("ALTER SESSION SET WEEK_START=7")
    assert cursor.execute(query, (a, b, b, a, b, b, 44)).fetchone() == (
        1,
        -1,
        b,
        date(2021, 1, 9),
        44,
    )
    assert (
        cursor.execute(
            "SELECT WEEK(NULL), DAYOFWEEK(NULL),YEAROFWEEK(NULL),DATE_TRUNC('week',NULL)"
        ).fetchone()
        == (None,) * 4
    )
    cursor.execute("ALTER SESSION SET WEEK_START=1,WEEK_OF_YEAR_POLICY=1")
    assert cursor.execute(
        "SELECT WEEK(DATE '2012-12-31'),YEAROFWEEK(DATE '2012-12-31')"
    ).fetchone() == (54, 2012)


def test_nested_week_parts(cursor):
    cursor.execute("ALTER SESSION SET WEEK_START=7, WEEK_OF_YEAR_POLICY=1")
    sql = """SELECT WEEK(DATE_TRUNC('wk',d)),TRUNC(d,'week'),EXTRACT(dow FROM d),
                  DATE_PART('week_iso',d), EXTRACT(yearofweekiso FROM d),
                  DATE_PART('weekday_iso',d), WEEK(?), ?
           FROM (SELECT DATE '2021-01-03' AS d) t"""
    assert cursor.execute(sql, (date(2021, 1, 1), 11)).fetchone() == (
        2,
        date(2021, 1, 3),
        1,
        53,
        2020,
        7,
        1,
        11,
    )
