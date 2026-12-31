import pytest
from snowflake.connector.errors import ProgrammingError
from sqlglot import parse_one


def test_object_construct(conn):
    """OBJECT_CONSTRUCT builds a JSON object and drops NULL-valued keys."""
    import json

    with conn.cursor() as cur:
        cur.execute("SELECT OBJECT_CONSTRUCT('a', 1, 'b', 'test')")
        assert json.loads(cur.fetchone()[0]) == {"a": 1, "b": "test"}

        cur.execute("SELECT OBJECT_CONSTRUCT('a', 1, 'b', NULL)")
        assert json.loads(cur.fetchone()[0]) == {"a": 1}


def test_array_construct(dialect_context):
    sql = "SELECT ARRAY_CONSTRUCT(1, 2, 3)"
    expression = parse_one(sql, read="snowflake")

    from snowduck.dialect import Dialect

    dialect = Dialect(context=dialect_context)
    transpiled = expression.sql(dialect=dialect)

    assert "json_array" in transpiled.lower()


def test_history_preserves_destination(cursor):
    cursor.execute("CREATE TABLE src AS SELECT '99' AS n")
    cursor.execute("CREATE TABLE sink (n VARCHAR(7))")
    cursor.execute("INSERT INTO sink VALUES ('7')")
    cursor.execute("BEGIN")
    for query in (
        "SELECT * FROM src BEFORE(STATEMENT => 'id')",
        "WITH t AS (SELECT * FROM src AT(OFFSET => -1)) SELECT * FROM t",
        "SELECT * FROM src CHANGES(INFORMATION => DEFAULT) AT(OFFSET => -1)",
        "INSERT INTO sink SELECT * FROM src AT(OFFSET => -1)",
        "INSERT OVERWRITE INTO sink SELECT * FROM src AT(OFFSET => -1)",
        "CREATE OR REPLACE TABLE sink AS SELECT * FROM src AT(OFFSET => -1)",
        "CREATE OR REPLACE TABLE sink CLONE src AT(OFFSET => -1)",
    ):
        with pytest.raises(ProgrammingError, match="snapshot") as exc:
            cursor.execute(query)
        assert exc.value.sqlstate == "0A000"
        assert cursor.execute("SELECT * FROM sink").fetchall() == [("7",)]
        assert cursor.description[0].internal_size == 7
    with pytest.raises(ProgrammingError, match="snapshot"):
        cursor.describe("SELECT * FROM src AT(OFFSET => -1)")
    cursor.execute("ROLLBACK")
    cursor.execute("CREATE TABLE copy_now CLONE src")
    assert cursor.execute("SELECT n, 'AT(t)' FROM copy_now").fetchone() == (
        "99",
        "AT(t)",
    )


def test_history_stops_script(cursor):
    with pytest.raises(ProgrammingError, match="snapshot"):
        cursor.execute(
            "CREATE TABLE marks AS SELECT 1 AS i; SELECT * FROM marks AT(OFFSET => -1); DROP TABLE marks"
        )
    assert cursor.execute("SELECT i FROM marks").fetchall() == [(1,)]


def test_lateral_flatten(dialect_context):
    sql = "SELECT * FROM my_table, LATERAL FLATTEN(input => my_table.col)"
    expression = parse_one(sql, read="snowflake")

    from snowduck.dialect import Dialect

    dialect = Dialect(context=dialect_context)
    transpiled = expression.sql(dialect=dialect)

    # DuckDB uses UNNEST
    # Snowflake: LATERAL FLATTEN returns columns like VALUE, etc.
    # We want to check if it transforms to something usable like UNNEST(col) AS ...
    assert "unnest" in transpiled.lower()


def test_qualify_clause(dialect_context):
    sql = "SELECT a, ROW_NUMBER() OVER (ORDER BY a) as rn FROM t QUALIFY rn = 1"
    expression = parse_one(sql, read="snowflake")

    from snowduck.dialect import Dialect

    dialect = Dialect(context=dialect_context)
    transpiled = expression.sql(dialect=dialect)

    assert "QUALIFY" in transpiled.upper()
    assert "RN = 1" in transpiled
