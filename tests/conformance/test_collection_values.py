import json
from collections import Counter

import pytest
from snowflake.connector.errors import ProgrammingError
from starlette.testclient import TestClient

from snowduck.server import create_app


def bag(text):
    return Counter(json.dumps(x) for x in json.loads(text))


def test_mixed_transform(cursor):
    c = cursor
    c.execute("CREATE TABLE vals(items ARRAY)")
    c.execute("""INSERT INTO vals SELECT PARSE_JSON('[1,"one",true,null,1]')""")
    row = c.execute("""SELECT ARRAY_REVERSE(items),ARRAY_DISTINCT(items),
        ARRAY_APPEND(items,'last'), ARRAY_PREPEND(items,'first'),
        GET(ARRAY_REVERSE(items),3)::VARCHAR FROM vals""").fetchone()
    assert [x["type"] for x in c.rowtype[:4]] == ["array"] * 4
    assert json.loads(row[0]) == [1, None, True, "one", 1]
    assert bag(row[1]) == bag('[1,"one",true,null]')
    assert json.loads(row[2]) == [1, "one", True, None, 1, "last"]
    assert json.loads(row[3]) == ["first", 1, "one", True, None, 1]
    assert row[4] == "one"
    with pytest.raises(ProgrammingError, match="SQL NULL"):
        c.execute("UPDATE vals SET items=ARRAY_REVERSE(ARRAY_APPEND(items,NULL))")
    assert c.execute("SELECT items FROM vals").fetchone() == ('[1,"one",true,null,1]',)
    c.execute("UPDATE vals SET items=ARRAY_REVERSE(items)")
    assert c.execute("SELECT items FROM vals").fetchone() == ('[1,null,true,"one",1]',)


def test_counts(cursor):
    query = """SELECT ARRAY_INTERSECTION(a,b), ARRAY_EXCEPT(a,b), ARRAYS_OVERLAP(a,b)
      FROM (SELECT PARSE_JSON(?) AS a,PARSE_JSON(?) AS b)"""
    for a, b in [
        ("[]", "[]"),
        ("[1]", "[]"),
        ("[]", "[2]"),
        ("[1,1,1,2]", "[1,1]"),
        ('[1,"1",false,null,null]', '["1",null,true]'),
        ("[9007199254740993]", "[9007199254740992]"),
    ]:
        both, remaining, overlap = cursor.execute(query, (a, b)).fetchone()
        assert bag(both) == bag(a) & bag(b)
        assert bag(remaining) == bag(a) - bag(b)
        assert overlap == bool(bag(a) & bag(b))
    assert cursor.execute(query, (None, "[]")).fetchone() == (None, None, None)
    assert cursor.execute(query, ("[-0.0,0]", "[0,0]")).fetchone() == (
        "[0,0]",
        "[]",
        True,
    )


def test_null_kinds_and_positions(cursor):
    sql = """SELECT ARRAYS_OVERLAP([NULL],[NULL]), ARRAYS_OVERLAP([NULL],[PARSE_JSON('null')]),
        ARRAY_POSITION(NULL,[1,PARSE_JSON('null'),NULL]),
        ARRAY_POSITION(PARSE_JSON('null'),[NULL,PARSE_JSON('null')]),
        ARRAY_POSITION(?,ARRAY_CONSTRUCT(?,?)), ARRAY_POSITION(1,[]),
        ARRAY_DISTINCT([NULL,NULL,PARSE_JSON('null')]),
        ARRAY_EXCEPT([NULL,PARSE_JSON('null')],[NULL])"""
    assert cursor.execute(sql, (3, 1, 3)).fetchone() == (
        True,
        False,
        2,
        1,
        1,
        None,
        "[null,null]",
        "[null]",
    )
    cursor.execute("CREATE SEQUENCE s")
    row = cursor.execute(
        "SELECT ARRAY_APPEND([NEXTVAL('s')],NEXTVAL('s')),NEXTVAL('s')"
    ).fetchone()
    assert row == ("[1,2]", 3)


def test_collection_wire():
    with TestClient(create_app()) as client:
        sql = """SELECT ARRAY_REVERSE([1,'x']),ARRAY_INTERSECTION([2,2,2],[2,2]),ARRAY_APPEND([],TRUE)"""
        body = client.post("/api/v2/statements", json={"statement": sql}).json()
        assert [x["type"] for x in body["resultSetMetaData"]["rowType"]] == [
            "array"
        ] * 3
        assert body["data"] == [['["x",1]', "[2,2]", "[true]"]]
