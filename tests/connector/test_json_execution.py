import json

import snowflake.connector


def test_parse_json_execution(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("SELECT PARSE_JSON('{\"key\": 1}')")
        assert json.loads(cur.fetchone()[0]) == {"key": 1}


def test_try_parse_json_execution(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("SELECT TRY_PARSE_JSON('{\"key\": 1}')")
        assert json.loads(cur.fetchone()[0]) == {"key": 1}

        cur.execute("SELECT TRY_PARSE_JSON('invalid json')")
        assert cur.fetchone() == (None,)


def test_json_type_consistency(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT PARSE_JSON('{\"a\":1}') UNION ALL SELECT TRY_PARSE_JSON('{\"b\":2}')"
        )
        assert [json.loads(row[0]) for row in cur.fetchall()] == [{"a": 1}, {"b": 2}]


def test_json_access(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("SELECT PARSE_JSON('{\"key\": 123}'):key")
        assert cur.fetchone() == ("123",)
