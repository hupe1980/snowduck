from decimal import ROUND_HALF_UP, Decimal, localcontext

import pytest
from snowflake.connector.errors import ProgrammingError

import snowduck


def test_exact_column_ratio(cursor):
    cursor.execute("CREATE TABLE amounts (n NUMBER(38,0), d NUMBER(5,1))")
    cursor.execute("INSERT INTO amounts VALUES (9007199254740993, 1)")
    query = "SELECT a.n / a.d AS ratio FROM amounts a"
    cur = cursor.execute(query)
    assert cur.fetchone() == (Decimal("9007199254740993.000000"),)
    assert (cur.description[0].precision, cur.description[0].scale) == (38, 6)
    assert cur.describe(query)[0].scale == 6
    cursor.execute(f"CREATE OR REPLACE TRANSIENT TABLE result AS ({query})")
    assert cursor.execute("SELECT ratio FROM result").fetchone() == (
        Decimal("9007199254740993.000000"),
    )


def test_ratio_rebind():
    query = "SELECT n/d AS ratio FROM amounts"
    with snowduck.connect() as a, snowduck.connect() as b:
        x, y = a.cursor(), b.cursor()
        for cur, scale in [(x, 0), (y, 3), (x, 2), (y, 1)]:
            cur.execute(
                f"CREATE OR REPLACE TABLE amounts(n NUMBER(9,{scale}), d NUMBER(4,1))"
            )
            cur.execute("INSERT INTO amounts VALUES (1, 3)")
            assert str(cur.execute(query).fetchone()[0]) == "0." + "3" * (6 + scale)
            assert (cur.description[0].precision, cur.description[0].scale) == (
                16,
                6 + scale,
            )
        x.execute("CREATE OR REPLACE TABLE amounts(n FLOAT,d NUMBER(5))")
        x.execute("INSERT INTO amounts VALUES (1,3)")
        assert x.execute(query).fetchone() == (1 / 3,)
        assert x.rowtype[0]["type"] == "real"


def test_ratio_alias_and_transaction(cursor):
    cursor.execute("CREATE TABLE nums (n NUMBER(12,2), d NUMBER(9,0))")
    cursor.execute("INSERT INTO nums VALUES (1,3)")
    sql = "SELECT n/d AS result FROM nums"
    assert str(cursor.execute(sql).fetchone()[0]) == "0.33333333"
    cursor.execute("BEGIN")
    cursor.execute("ALTER TABLE nums ALTER COLUMN n TYPE NUMBER(12,3)")
    assert str(cursor.execute(sql).fetchone()[0]) == "0.333333333"
    cursor.execute("ROLLBACK")
    assert str(cursor.execute(sql).fetchone()[0]) == "0.33333333"
    cursor.execute("CREATE TEMP TABLE nums(n NUMBER(8,1), d NUMBER(5))")
    cursor.execute("INSERT INTO nums VALUES (1,3)")
    assert str(cursor.execute(sql).fetchone()[0]) == "0.3333333"


def test_column_ratio_lazy_overflow(cursor):
    values = ("9" * 38, "1")
    expr = "?::NUMBER(38,0) / ?::NUMBER(38,0)"
    assert cursor.execute(
        f"SELECT CASE WHEN TRUE THEN 1 ELSE {expr} END", values
    ).fetchone() == (1,)
    with pytest.raises(ProgrammingError):
        cursor.execute(f"SELECT {expr}", values)
    assert cursor.execute(f"SELECT {expr}", ("-1", "128")).fetchone() == (
        Decimal("-0.007813"),
    )


def test_column_guards(cursor):
    cursor.execute("CREATE TABLE amounts(n NUMBER(12,2), d NUMBER(9,0))")
    cursor.execute("INSERT INTO amounts VALUES (1,0),(2,NULL),(NULL,0),(4,-3)")
    cursor.execute("""SELECT DIV0(n,d),DIV0NULL(n,d),CASE WHEN d=0 THEN 1 ELSE n/d END
                      FROM amounts ORDER BY n NULLS LAST""")
    q = Decimal("-1.33333333")
    assert cursor.fetchall() == [(0, 0, 1), (None, 0, None), (q, q, q), (None, None, 1)]
    with pytest.raises(ProgrammingError) as err:
        cursor.execute("SELECT n/d FROM amounts")
    assert err.value.sqlstate == "22012"
    assert cursor.execute(
        "SELECT DIV0(?::NUMBER(9),?::NUMBER(10)),?", (-1, 2000000, 7)
    ).fetchone() == (Decimal("-0.000001"), 7)


@pytest.mark.parametrize(
    "scale_a,scale_b,x,y",
    [
        (0, 0, "9" * 38, "8" * 38),
        (2, 1, "9007199254740993.01", "-1.5"),
        (14, 20, "0.01234567890123", "0.11111111111111111111"),
        (6, 37, "0.123456", "0." + "3" * 37),
        (38, 38, "0." + "1" * 38, "0." + "9" * 38),
    ],
)
def test_wide_division(cursor, scale_a, scale_b, x, y):
    with localcontext() as ctx:
        ctx.prec = 160
        scale = max(scale_a, min(scale_a + 6, 12))
        answer = (Decimal(x) / Decimal(y)).quantize(
            Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP
        )
    cursor.execute(
        f"SELECT ?::NUMBER(38,{scale_a}) / ?::NUMBER(38,{scale_b}) AS ratio", (x, y)
    )
    assert cursor.fetchone() == (answer,)
    assert cursor.description[0].scale == scale
