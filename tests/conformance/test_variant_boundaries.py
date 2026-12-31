"""Semantic checks for the JSON values emitted at the SQL boundary."""

import json

import pytest
from snowflake.connector.errors import ProgrammingError


def test_encoding_and_parsing(cursor):
    cursor.execute("""SELECT 'two'::VARIANT, TO_VARIANT('two'), PARSE_JSON('"two"'),
                             TO_VARIANT('null'), PARSE_JSON('null'), TO_VARIANT(NULL),
                             TO_VARIANT('{"a":1}'), 'two'::VARIANT::VARCHAR,
                             TO_VARCHAR(PARSE_JSON('null'))""")
    assert cursor.fetchone() == (
        '"two"',
        '"two"',
        '"two"',
        '"null"',
        "null",
        None,
        '"{\\"a\\":1}"',
        "two",
        "null",
    )


def test_missing_and_json_null(cursor):
    cursor.execute("""
        SELECT v:"a.b", IS_NULL_VALUE(v:"a.b"), v:missing,
               IS_NULL_VALUE(v:missing), GET(v,'a.b'), GET(v,'missing'),
               v:nested[0].s, v:nested[0].s::VARCHAR, GET_PATH(v,'nested[0].s')
        FROM (SELECT PARSE_JSON('{"a.b":null,"nested":[{"s":"x"}]}') AS v)
    """)
    assert cursor.fetchone() == (
        "null",
        True,
        None,
        None,
        "null",
        None,
        '"x"',
        "x",
        '"x"',
    )


def test_dynamic_keys_and_parameters(cursor):
    key = "a?/'~.b"
    val = "x?'::?y"
    cursor.execute(
        """SELECT GET(OBJECT_CONSTRUCT(?, ?), ?), GET(PARSE_JSON(?), ?),
                             GET_PATH(PARSE_JSON(?), ?), '?::VARIANT'""",
        (key, val, key, json.dumps({key: val}), key, '{"a":{"b":1}}', "a.b"),
    )
    assert cursor.fetchone() == (json.dumps(val), json.dumps(val), "1", "?::VARIANT")
    for cast in ["TO_VARIANT(?)", "?::VARIANT", "CAST(? AS VARIANT)"]:
        cursor.execute(
            f"SELECT ARRAY_CONTAINS({cast}, ARRAY_CONSTRUCT(1,?,?))", (val, 41, val)
        )
        assert cursor.fetchone() == (True,)
        cursor.execute(
            f"SELECT ARRAY_CONTAINS({cast}, ARRAY_CONSTRUCT(1,?,?))", (val, 41, 41)
        )
        assert cursor.fetchone() == (False,)


def test_typed_search_and_nulls(cursor):
    cursor.execute("""
       SELECT ARRAY_CONTAINS(1,ARRAY_CONSTRUCT(1.0,'two')),
              ARRAY_CONTAINS(1,ARRAY_CONSTRUCT('1')),
              ARRAY_CONTAINS('1'::VARIANT,ARRAY_CONSTRUCT(1)),
              ARRAY_CONTAINS('two'::VARIANT,ARRAY_CONSTRUCT(1,'two')),
              ARRAY_CONTAINS(NULL,ARRAY_CONSTRUCT(1,NULL)),
              ARRAY_CONTAINS(NULL,ARRAY_CONSTRUCT(1,PARSE_JSON('null'))),
              ARRAY_CONTAINS(PARSE_JSON('null'),ARRAY_CONSTRUCT(1,NULL)),
              ARRAY_CONTAINS(PARSE_JSON('null'),ARRAY_CONSTRUCT(1,PARSE_JSON('null'))),
              ARRAY_CONTAINS(NULL,ARRAY_CONSTRUCT()),
              ARRAY_CONTAINS(1,ARRAY_CONSTRUCT()),
              ARRAY_CONTAINS(1,NULL)
    """)
    assert cursor.fetchone() == (
        True,
        False,
        False,
        True,
        True,
        None,
        False,
        True,
        None,
        False,
        None,
    )


@pytest.mark.parametrize(
    "needle, params", [("'two'", None), ("?", ("two",)), ("s", None)]
)
def test_string_search_requires_variant(cursor, needle, params):
    sql = f"SELECT ARRAY_CONTAINS({needle},ARRAY_CONSTRUCT(1,'two')) FROM (SELECT 'two' AS s)"
    with pytest.raises(ProgrammingError, match="TO_VARIANT") as error:
        cursor.execute(sql, params)
    assert error.value.errno == 1044


def test_get_and_nested_slice(cursor):
    cursor.execute("""
      SELECT GET(ARRAY_CONSTRUCT('a','b'),1), GET(ARRAY_CONSTRUCT(1),-1),
             GET(PARSE_JSON('[1,2]'),-1), GET(ARRAY_CONSTRUCT(),0),
             GET(ARRAY_CONSTRUCT(1,NULL,PARSE_JSON('null')),1),
             GET(ARRAY_CONSTRUCT(1,NULL,PARSE_JSON('null')),2),
             GET(ARRAY_SLICE(ARRAY_CONSTRUCT('s',NULL,PARSE_JSON('null')),1,3),0),
             ARRAY_CONTAINS(NULL,ARRAY_SLICE(ARRAY_CONSTRUCT('s',NULL,PARSE_JSON('null')),1,3))
    """)
    assert cursor.fetchone() == ('"b"', None, None, None, None, "null", None, True)


def test_slice_bind_reuse_and_stored_arrays(cursor):
    query = "SELECT ARRAY_SLICE(ARRAY_CONSTRUCT(1,'two',3,4), ?, ?)"
    for i, j in [(0, 2), (1, 3), (-3, -1), (-9, 8), (2, 1), (None, 1), (0, None)]:
        actual = cursor.execute(query, (i, j)).fetchone()[0]
        if i is None or j is None:
            assert actual is None
        else:
            assert json.loads(actual) == [1, "two", 3, 4][i:j]
    cursor.execute("CREATE TABLE a(x ARRAY)")
    cursor.execute(
        """INSERT INTO a SELECT PARSE_JSON('[1,null,"two",4]') FROM TABLE(GENERATOR(ROWCOUNT => 1000))"""
    )
    rows = cursor.execute("""SELECT ARRAY_SLICE(x,-3,-1),GET(x,1),ARRAY_CONTAINS(NULL,x),
                                   ARRAY_CONTAINS(PARSE_JSON('null'),x), ARRAY_CONTAINS('two'::VARIANT,x)
                            FROM a""").fetchall()
    assert len(rows) == 1000
    assert all(
        (json.loads(row[0]), *row[1:]) == ([None, "two"], "null", None, True, True)
        for row in rows
    )


BOUNDS = """
    SELECT i, j, ARRAY_SLICE(ARRAY_CONSTRUCT(1,2,3,4), i, j)
    FROM (VALUES {values}) a(i)
    CROSS JOIN (VALUES {values}) b(j)
    ORDER BY i,j
""".format(values=",".join(f"({n})" for n in range(-8, 9)))


def _assert_bounds(rows):
    assert len(rows) == 289
    for i, j, actual in rows:
        assert json.loads(actual) == [1, 2, 3, 4][int(i) : int(j)]


def test_all_slice_bounds(cursor):
    _assert_bounds(cursor.execute(BOUNDS).fetchall())


def test_all_http_slice_bounds():
    from starlette.testclient import TestClient

    from snowduck.server import create_app

    with TestClient(create_app()) as client:
        response = client.post("/api/v2/statements", json={"statement": BOUNDS})
        assert response.status_code == 200, response.text[:300]
        _assert_bounds(response.json()["data"])


def test_reject_undefined_stored_elements(cursor):
    cursor.execute("CREATE TABLE a(x ARRAY)")
    cursor.execute("INSERT INTO a VALUES (ARRAY_CONSTRUCT(1, PARSE_JSON('null')))")
    cursor.execute("INSERT INTO a SELECT ARRAY_SLICE(ARRAY_CONSTRUCT(1,NULL),0,1)")
    for statement in (
        "INSERT INTO a VALUES (ARRAY_CONSTRUCT(1, ?))",
        "INSERT INTO a SELECT ARRAY_SLICE(ARRAY_CONSTRUCT(1,?),0,2)",
        "UPDATE a SET x=ARRAY_CONSTRUCT('a', ?)",
        "CREATE TABLE c AS SELECT ARRAY_CONSTRUCT(1, ?) AS x",
    ):
        with pytest.raises(ProgrammingError, match="cannot preserve SQL NULL"):
            cursor.execute(statement, (None,))
    rows = cursor.execute("SELECT x FROM a ORDER BY ARRAY_SIZE(x)").fetchall()
    assert [json.loads(row[0]) for row in rows] == [[1], [1, None]]


def test_constructor_dynamic_elements(cursor):
    for query, params, expected in [
        ("ARRAY_CONSTRUCT(1, ?)", ("x",), [1, "x"]),
        ("ARRAY_CONSTRUCT(?, ?)", ("x", 1), ["x", 1]),
        ("ARRAY_CONSTRUCT(TO_VARIANT('x'), 1)", None, ["x", 1]),
    ]:
        result = cursor.execute("SELECT " + query, params).fetchone()[0]
        assert json.loads(result) == expected
    with pytest.raises(ProgrammingError, match="TO_VARIANT") as e:
        cursor.execute("SELECT ARRAY_CONTAINS('bad', ARRAY_CONSTRUCT(1)) WHERE FALSE")
    assert e.value.errno == 1044
