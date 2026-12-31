import json

import pytest
from snowflake.connector.errors import ProgrammingError

import snowduck


def test_indirect_array_write(tmp_path):
    store = str(tmp_path / "arrays.duckdb")
    with snowduck.connect(db_file=store) as conn:
        c = conn.cursor()
        c.execute("CREATE TABLE stored (a ARRAY)")
        c.execute("""INSERT INTO stored WITH v AS (SELECT ARRAY_CONSTRUCT(1,PARSE_JSON('null')) a)
                     SELECT * FROM v""")
        for statement in (
            "INSERT INTO stored WITH v AS (SELECT ARRAY_CONSTRUCT(NULL,PARSE_JSON('null')) a) SELECT * FROM v",
            "INSERT INTO stored SELECT * FROM (SELECT ARRAY_CONSTRUCT(NULL))",
            "INSERT INTO stored SELECT ARRAY_CONSTRUCT(1) UNION ALL SELECT ARRAY_CONSTRUCT(NULL)",
            "UPDATE stored SET a=(SELECT ARRAY_CONSTRUCT(NULL))",
            "INSERT INTO stored SELECT IFF(TRUE,ARRAY_CONSTRUCT(NULL),ARRAY_CONSTRUCT(0))",
            "INSERT INTO stored SELECT ARRAY_CONSTRUCT(ARRAY_CONSTRUCT(NULL))",
            "INSERT INTO stored SELECT ARRAY_SLICE((ARRAY_CONSTRUCT(1,NULL)),0,2)",
            "CREATE TABLE bad AS WITH t AS (SELECT ARRAY_CONSTRUCT(NULL) a) SELECT * FROM t",
        ):
            with pytest.raises(ProgrammingError, match="cannot preserve SQL NULL"):
                c.execute(statement)
            assert c.execute("SELECT a FROM stored").fetchall() == [("[1,null]",)]
        with pytest.raises(ProgrammingError):
            c.execute("SELECT * FROM bad")
        c.execute(
            "CREATE VIEW av AS WITH v AS (SELECT ARRAY_CONSTRUCT(NULL) a) SELECT * FROM v"
        )
        with pytest.raises(ProgrammingError, match="cannot preserve SQL NULL"):
            c.execute("INSERT INTO stored SELECT * FROM av")
    with snowduck.connect(db_file=store) as conn:
        assert conn.cursor().execute("SELECT a FROM stored").fetchall() == [
            ("[1,null]",)
        ]


def test_array_overwrite(cursor):
    cursor.execute("CREATE TABLE stored(a ARRAY)")
    cursor.execute("INSERT INTO stored VALUES(ARRAY_CONSTRUCT(7))")
    for source in [
        "SELECT ARRAY_CONSTRUCT(NULL)",
        "WITH t AS (SELECT ARRAY_CONSTRUCT(NULL) a) SELECT * FROM t",
        "SELECT ARRAY_SLICE(ARRAY_CONSTRUCT(NULL),0,1)",
    ]:
        with pytest.raises(ProgrammingError, match="cannot preserve SQL NULL"):
            cursor.execute(f"INSERT OVERWRITE INTO stored {source}")
        assert cursor.execute("SELECT a FROM stored").fetchall() == [("[7]",)]
    cursor.execute(
        "INSERT OVERWRITE INTO stored SELECT ARRAY_SLICE((ARRAY_CONSTRUCT(NULL,1)),1,2)"
    )
    assert cursor.execute("SELECT a FROM stored").fetchall() == [("[1]",)]


def test_array_snapshot(cursor):
    cursor.execute("CREATE SEQUENCE s")
    cursor.execute("CREATE TABLE stored (a ARRAY)")
    query = "INSERT INTO stored SELECT ARRAY_CONSTRUCT(IFF(NEXTVAL('s')%2=1,1,NULL))"
    cursor.execute(query)
    assert cursor.execute("SELECT currval('s')").fetchone() == (1,)
    with pytest.raises(ProgrammingError, match="cannot preserve SQL NULL"):
        cursor.execute(query)
    assert json.loads(cursor.execute("SELECT a FROM stored").fetchone()[0]) == [1]
    assert cursor.execute("SELECT GET((ARRAY_CONSTRUCT(NULL)),0)").fetchone() == (None,)


def test_array_consumer_in_write(cursor):
    cursor.execute("""CREATE TABLE sizes AS SELECT
        ARRAY_SIZE(ARRAY_CONSTRUCT(1,NULL)) n,
        ARRAY_MAX(ARRAY_CONSTRUCT(4,7)) biggest,
        ARRAY_CONTAINS(NULL, ARRAY_CONSTRUCT(1,NULL)) found""")
    assert cursor.execute("SELECT * FROM sizes").fetchone() == (2, 7, True)
    cursor.execute("CREATE SEQUENCE slice_pos")
    cursor.execute("""CREATE TABLE slices AS SELECT ARRAY_SLICE(
        ARRAY_CONSTRUCT(10,20,30,40), NEXTVAL('slice_pos'), NEXTVAL('slice_pos')) a""")
    assert cursor.execute("SELECT a,currval('slice_pos') FROM slices").fetchone() == (
        "[20]",
        2,
    )
