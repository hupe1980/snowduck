import json

import pytest
from snowflake.connector.errors import ProgrammingError
from starlette.testclient import TestClient

from snowduck.server import create_app


def test_transform_storage(cursor):
    cursor.execute("CREATE TABLE nums(v ARRAY)")
    cursor.execute("INSERT INTO nums SELECT PARSE_JSON('[10,2,null,1]')")
    query = """SELECT ARRAY_SORT(v), ARRAY_SORT(v,FALSE), ARRAY_COMPACT(v),
      ARRAY_CAT(ARRAY_COMPACT(v), ARRAY_CONSTRUCT('a',TRUE,PARSE_JSON('null'))),
      GET(ARRAY_SORT(v),1)::INT FROM nums"""
    *values, second = cursor.execute(query).fetchone()
    assert [c["type"] for c in cursor.rowtype[:-1]] == ["array"] * 4
    assert [json.loads(v) for v in values] == [
        [1, 2, 10, None],
        [None, 10, 2, 1],
        [10, 2, 1],
        [10, 2, 1, "a", True, None],
    ]
    assert second == 2
    for expr in (
        "ARRAY_SORT(ARRAY_CONSTRUCT(NULL,1))",
        "ARRAY_CAT(v, ARRAY_CONSTRUCT(NULL))",
    ):
        with pytest.raises(ProgrammingError, match="SQL NULL"):
            cursor.execute(f"UPDATE nums SET v={expr}")
        assert cursor.execute("SELECT v FROM nums").fetchone() == ("[10,2,null,1]",)
    cursor.execute(
        "UPDATE nums SET v=ARRAY_SORT(ARRAY_COMPACT(ARRAY_CAT(v,ARRAY_CONSTRUCT(NULL,3))))"
    )
    assert cursor.execute("SELECT v FROM nums").fetchone() == ("[1,2,3,10]",)


def test_sort_nulls_and_precision(cursor):
    query = """SELECT ARRAY_SORT(ARRAY_CONSTRUCT(2,NULL,1),TRUE,TRUE),
    ARRAY_SORT(PARSE_JSON('[9007199254740993,9007199254740992,-3.5]')),
    ARRAY_SORT(PARSE_JSON('["b","10","aa","2","a"]')),
    ARRAY_COMPACT(ARRAY_CONSTRUCT(NULL,PARSE_JSON('null'))),
    ARRAY_CAT(ARRAY_CONSTRUCT(?),ARRAY_CONSTRUCT(?)), ARRAY_CAT(NULL, ARRAY_CONSTRUCT(1))"""
    *values, missing = cursor.execute(query, (1, "word")).fetchone()
    assert [json.loads(x) for x in values] == [
        [None, 1, 2],
        [-3.5, 9007199254740992, 9007199254740993],
        ["10", "2", "a", "aa", "b"],
        [],
        [1, "word"],
    ]
    assert missing is None
    assert cursor.execute(
        "SELECT ARRAY_CAT([],[]),ARRAY_SORT([]),ARRAY_COMPACT([]),ARRAY_SORT(NULL)"
    ).fetchone() == ("[]", "[]", "[]", None)
    with pytest.raises(ProgrammingError, match="literal boolean"):
        cursor.execute("SELECT ARRAY_SORT([1,2],?,?)", (True, False))


def test_ordered_aggregate(cursor):
    values = " FROM (VALUES (3),(NULL),(1),(3)) t(n)"
    for expr, suffix, expected in [
        ("ARRAY_AGG(n)", " WHERE FALSE", []),
        ("ARRAY_AGG(n)", " WHERE n IS NULL", []),
        ("ARRAY_AGG(n) WITHIN GROUP (ORDER BY n DESC)", "", [3, 3, 1]),
        ("ARRAY_AGG(DISTINCT n) WITHIN GROUP (ORDER BY n)", "", [1, 3]),
        ("ARRAY_AGG(PARSE_JSON('null'))", " WHERE n IS NULL", [None]),
    ]:
        result = cursor.execute("SELECT " + expr + values + suffix).fetchone()[0]
        assert cursor.rowtype[0]["type"] == "array"
        assert json.loads(result) == expected
    cursor.execute("CREATE SEQUENCE ticks")
    result = cursor.execute(
        "SELECT ARRAY_AGG(NEXTVAL('ticks')) FROM range(4)"
    ).fetchone()[0]
    assert sorted(json.loads(result)) == [1, 2, 3, 4]
    assert cursor.execute("SELECT ARRAY_AGG(?) FROM range(2)", (42,)).fetchone() == (
        "[42,42]",
    )
    assert cursor.execute(
        "SELECT ARRAY_AGG(n) OVER (PARTITION BY n)" + values + " WHERE n IS NULL"
    ).fetchone() == ("[]",)


def test_array_api():
    with TestClient(create_app()) as client:
        sql = """SELECT ARRAY_SORT(PARSE_JSON('[10,2]')),ARRAY_CAT([1],['two']), ARRAY_AGG(n) FROM (SELECT NULL n)"""
        body = client.post("/api/v2/statements", json={"statement": sql}).json()
        assert [x["type"] for x in body["resultSetMetaData"]["rowType"]] == [
            "array"
        ] * 3
        assert [json.loads(x) for x in body["data"][0]] == [[2, 10], [1, "two"], []]
