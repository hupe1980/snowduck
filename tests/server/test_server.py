import snowflake.connector


def test_query_request(server: dict) -> None:
    with snowflake.connector.connect(**server) as conn, conn.cursor() as cur:
        cur.execute("select 'hello world'")
        result = cur.fetchone()
        assert result[0] == "hello world"


def test_real_driver_decodes_logical_columns(server):
    import json
    from decimal import Decimal

    with (
        snowflake.connector.connect(**server, network_timeout=10) as conn,
        conn.cursor() as cur,
    ):
        sql = """SELECT OBJECT_CONSTRUCT('a',1) x, ARRAY_CONSTRUCT(1,2) y,
                        GET(ARRAY_CONSTRUCT('a','b'),1) z, 'x'||NULL blank,
                        9007199254740993 / 1 AS exact, 1 / 3 AS ratio"""
        cur.execute(sql)
        x, y, z, blank, exact, ratio = cur.fetchone()
        assert (json.loads(x), json.loads(y), json.loads(z), blank) == (
            {"a": 1},
            [1, 2],
            "b",
            None,
        )
        assert exact == Decimal("9007199254740993.000000")
        assert ratio == Decimal("0.333333")
        types = [c.type_code for c in cur.description]
        cur.execute(sql + " WHERE FALSE")
        assert [c.type_code for c in cur.description] == types
        assert cur.fetchall() == []
