import json


def test_warm_query_and_assignment(cursor):
    for _ in range(2):
        cursor.execute("SELECT 1")
        qid = cursor.sfqid
        assert cursor.execute("SELECT LAST_QUERY_ID()").fetchone() == (qid,)
        cursor.execute("SET code = '001'")
        cursor.execute("SET flag = TRUE")
        cursor.execute("SET n = 1 + 2")
        cursor.execute("SET missing = NULL")
        assert cursor.execute("SELECT $code, $flag, $n, $missing").fetchone() == (
            "001",
            True,
            3,
            None,
        )
        cursor.execute("UNSET code")


def test_stage_recreated(cursor, monkeypatch, tmp_path):
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(tmp_path))
    cursor.execute("CREATE STAGE fixture")
    cursor.execute("DROP STAGE fixture")
    cursor.execute("CREATE STAGE fixture")
    assert (tmp_path / "FIXTURE").is_dir()


def test_json_paths_and_literals(cursor):
    assert cursor.execute(
        """SELECT JSON_EXTRACT_PATH_TEXT('{"z":0,"a":{"b":1}}', 'a.b')"""
    ).fetchone() == ("1",)
    assert cursor.execute(
        """SELECT JSON_EXTRACT_PATH_TEXT('{"a.b":1,"a":{"b":2}}', '"a.b"')"""
    ).fetchone() == ("1",)
    assert cursor.execute(
        """SELECT 'JSON_EXTRACT_PATH_TEXT(dummy, a)'"""
    ).fetchone() == ("JSON_EXTRACT_PATH_TEXT(dummy, a)",)


def test_scoped_wildcard(cursor):
    row = cursor.execute(
        "SELECT * FROM (SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS n) x) derived"
    ).fetchone()
    assert json.loads(row[0]) == {"N": 1}


def test_session_identifiers():
    import snowduck

    with snowduck.Connector() as engine, engine.connect() as a, engine.connect() as b:
        x, y = a.cursor(), b.cursor()
        assert (
            x.execute("SELECT CURRENT_SESSION()").fetchone()
            != y.execute("SELECT CURRENT_SESSION()").fetchone()
        )
        first = x.sfqid
        x.execute("SELECT 1")
        assert x.execute("SELECT LAST_QUERY_ID(1), LAST_QUERY_ID(-2)").fetchone() == (
            first,
            first,
        )
        x.execute("BEGIN")
        assert x.execute("SELECT CURRENT_TRANSACTION()").fetchone()[0] is not None
        a.rollback()
        assert x.execute("SELECT CURRENT_TRANSACTION()").fetchone() == (None,)


def test_wildcard_nulls(cursor):
    a, b, c = (
        cursor.execute("""SELECT OBJECT_CONSTRUCT(*), OBJECT_CONSTRUCT_KEEP_NULL(*),
    IS_NULL_VALUE(PARSE_JSON('{"a":null}'):a)
    FROM (SELECT NULL AS x, 1 AS y, 'null'::JSON AS z) t""").fetchone()
    )
    assert json.loads(a) == {"Y": 1, "Z": None}
    assert json.loads(b) == {"X": None, "Y": 1, "Z": None}
    assert c is True


def test_comments_and_special_commands_in_scripts(cursor):
    sql = "SET foo = 'x;y'; UNSET foo; SELECT 'ok;'; -- end"
    assert cursor.execute(sql).fetchall() == [("ok;",)]
    assert cursor.execute("SHOW VARIABLES").fetchall() == []
