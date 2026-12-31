from decimal import Decimal

import pytest
from snowflake.connector.errors import ProgrammingError

import snowduck


def test_qualified_sources(cursor):
    cursor.execute("CREATE TABLE a (id INTEGER, n NUMBER(38,0), d NUMBER(8,3))")
    cursor.execute("CREATE TABLE b (id INTEGER, n NUMBER(10,2), d NUMBER(9,1))")
    cursor.execute("INSERT INTO a VALUES(1,9007199254740993,3)")
    cursor.execute("INSERT INTO b VALUES(1,1,1)")
    for tables in ("a JOIN b", "b JOIN a"):
        q = f"SELECT a.n / b.d AS q, b.n / a.d AS q FROM {tables} ON a.id=b.id"
        assert cursor.execute(q).fetchone() == (
            Decimal("9007199254740993.000000"),
            Decimal("0.33333333"),
        )
        assert [(d.precision, d.scale) for d in cursor.description] == [
            (38, 6),
            (19, 8),
        ]
        assert [d.scale for d in cursor.describe(q)] == [6, 8]
        assert cursor.execute(q + " WHERE FALSE").fetchall() == []
        assert [d.scale for d in cursor.description] == [6, 8]
    with pytest.raises(ProgrammingError):
        cursor.execute("SELECT n / 1 FROM a JOIN b USING(id)")


def test_ratio_projection(cursor):
    cursor.execute("CREATE TABLE base AS SELECT 1 id, 9007199254740993::NUMBER(38,0) n")
    cursor.execute("CREATE TABLE denom AS SELECT 1 id, 1::NUMBER(9,1) d")
    query = """WITH raw AS (SELECT id,n AS amount FROM base), x AS (SELECT * FROM raw)
          SELECT amount/d AS ratio FROM X JOIN denom USING(id)"""
    for q in (
        query,
        "SELECT amount/1 FROM (SELECT n AS amount FROM base) t",
        "WITH renamed(amount) AS (SELECT n FROM base) SELECT amount/1 FROM renamed",
        "SELECT a.n/1 FROM (SELECT * FROM base) a",
        "WITH q AS (SELECT ?::NUMBER(38,0) AS n) SELECT n/1 FROM q",
    ):
        cursor.execute(q, (9007199254740993,) if "?" in q else None)
        assert cursor.fetchone() == (Decimal("9007199254740993.000000"),)
        assert cursor.description[0].scale == 6
    cursor.execute(f"CREATE OR REPLACE TRANSIENT TABLE model AS ({query})")
    assert cursor.execute("SELECT * FROM model").fetchone() == (
        Decimal("9007199254740993.000000"),
    )


def test_ratio_inference_is_inert():
    calls = []

    def amount(prompt):
        calls.append(prompt)
        return "1"

    with snowduck.connect(ai_functions={"AI_AMOUNT": amount}) as db:
        c = db.cursor()
        q = """WITH priced AS (SELECT AI_AMOUNT('price')::NUMBER(10,2) AS n)
                 SELECT n/3 AS ratio FROM priced"""
        assert c.describe(q)[0].scale == 8
        assert calls == []
        assert c.execute(q).fetchone() == (Decimal("0.33333333"),)
        assert calls == ["price"]
        for scale in [0, 2, 1]:
            c.execute(f"CREATE OR REPLACE TABLE t AS SELECT 1::NUMBER(10,{scale}) n")
            c.execute("WITH src AS (SELECT n FROM t) SELECT n/3 FROM src")
            assert str(c.fetchone()[0]) == "0." + "3" * (6 + scale)


def test_describe_blocks_callback_in_table_argument():
    calls = []

    def counted(value):
        calls.append(value)
        return "2"

    with snowduck.connect(ai_functions={"AI_COUNTED": counted}) as db:
        c = db.cursor()
        sql = "SELECT 1.00/1 FROM range(AI_COUNTED('size')::INT)"
        with pytest.raises(ProgrammingError, match="during DESCRIBE"):
            c.describe(sql)
        with pytest.raises(ProgrammingError, match="during DESCRIBE"):
            c.execute("DESCRIBE " + sql)
        assert not calls
        assert c.execute(sql).fetchall() == [(Decimal("1.00000000"),)] * 2
        assert calls == ["size"]
