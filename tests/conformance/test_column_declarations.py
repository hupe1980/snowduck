import snowduck

TYPES = ["array", "object", "variant", "timestamp_ltz", "text"]


def kinds(c, relation):
    c.execute(f"SELECT * FROM {relation}")
    return [col["type"] for col in c.rowtype]


def test_catalog_types(tmp_path):
    opts = dict(database="APP", db_file=str(tmp_path / "local.duckdb"))
    with snowduck.connect(**opts) as db:
        c = db.cursor()
        c.execute(
            "CREATE TABLE a(items ARRAY, obj OBJECT, v VARIANT, stamp TIMESTAMP_LTZ, label VARCHAR(9))"
        )
        c.execute(
            "INSERT INTO a SELECT [1],OBJECT_CONSTRUCT('a',1),PARSE_JSON('true'),CURRENT_TIMESTAMP(),'ok'"
        )
        c.execute("CREATE TABLE b AS SELECT * FROM a")
        c.execute("CREATE VIEW c AS SELECT * FROM b")
    with snowduck.connect(**opts) as db:
        c = db.cursor()
        for name in "abc":
            assert kinds(c, name) == TYPES
            assert c.rowtype[-1]["length"] == 9
            assert c.fetchone()[:3] == ("[1]", '{"a":1}', "true")
            assert [
                r[0]
                for r in c.execute(
                    "SELECT data_type FROM information_schema.columns WHERE table_name=? ORDER BY ordinal_position",
                    (name.upper(),),
                ).fetchall()
            ] == [x.upper() for x in TYPES]
        assert [x[1] for x in c.execute("DESC TABLE b").fetchall()] == [
            "ARRAY",
            "OBJECT",
            "VARIANT",
            "TIMESTAMP_LTZ(9)",
            "VARCHAR(9)",
        ]


def test_retyped_columns(cursor):
    c = cursor
    c.execute("CREATE TABLE a(f ARRAY)")
    c.execute("CREATE TABLE b(f OBJECT)")
    c.execute("ALTER TABLE a SWAP WITH b")
    assert kinds(c, "a") == ["object"] and kinds(c, "b") == ["array"]
    c.execute("BEGIN")
    c.execute("ALTER TABLE a ALTER COLUMN f SET DATA TYPE VARIANT")
    assert kinds(c, "a") == ["variant"]
    c.execute("ROLLBACK")
    c.execute("ALTER TABLE a RENAME COLUMN f TO payload")
    assert kinds(c, "a") == ["object"]
    c.execute("CREATE OR REPLACE TABLE a(payload VARIANT)")
    assert kinds(c, "a") == ["variant"]
    c.execute("ALTER TABLE a ADD COLUMN vals ARRAY")
    assert kinds(c, "a") == ["variant", "array"]
    c.execute("SELECT PARSE_JSON('[1]')::ARRAY, PARSE_JSON('{}')::OBJECT")
    assert [x["type"] for x in c.rowtype] == ["array", "object"]


def test_temporary_types():
    with (
        snowduck.Connector() as engine,
        engine.connect(database="APP") as owner,
        engine.connect(database="APP") as other,
    ):
        c = owner.cursor()
        c.execute("CREATE TABLE t(payload OBJECT)")
        c.execute(
            "CREATE TEMP TABLE t AS SELECT [1] AS payload, CURRENT_TIMESTAMP()::TIMESTAMP_LTZ AS stamp"
        )
        assert kinds(c, "t") == ["array", "timestamp_ltz"]
        assert kinds(other.cursor(), "t") == ["object"]
        assert [x[1] for x in c.execute("DESC TABLE t").fetchall()] == [
            "ARRAY",
            "TIMESTAMP_LTZ(9)",
        ]
        c.execute("BEGIN")
        c.execute("CREATE OR REPLACE TEMP TABLE t(payload VARIANT)")
        assert kinds(c, "t") == ["variant"]
        owner.rollback()
        assert kinds(c, "t") == ["array", "timestamp_ltz"]
        c.execute("CREATE TABLE u AS SELECT * FROM t")
        assert kinds(c, "u") == ["array", "timestamp_ltz"]
        c.execute("DROP TABLE t")
        assert kinds(c, "t") == ["object"]


def test_self_replacement_and_generated_names(cursor):
    c = cursor
    c.execute("CREATE TABLE sourced(payload ARRAY)")
    c.execute("CREATE OR REPLACE TABLE sourced AS SELECT payload AS x FROM sourced")
    assert kinds(c, "sourced") == ["array"]
    for fields in [
        "[1] AS x,OBJECT_CONSTRUCT('a',1) AS x",
        "[1],OBJECT_CONSTRUCT('a',1)",
    ]:
        c.execute(f"CREATE OR REPLACE TABLE dupes AS SELECT {fields}")
        assert kinds(c, "dupes") == ["array", "object"]
    c.execute("SELECT AS_ARRAY(PARSE_JSON('[]')),AS_OBJECT(PARSE_JSON('{}'))")
    assert [x["type"] for x in c.rowtype] == ["array", "object"]
