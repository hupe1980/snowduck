import pytest
import snowflake.connector
from snowflake.connector.errors import Error

from snowduck import patch_snowflake
from snowduck.connector import Connector


def test_independent_sessions():
    owner = Connector()
    try:
        a, b = owner.connect("DB", "PUBLIC"), owner.connect("DB", "PUBLIC")
        x, y = a.cursor(), b.cursor()
        x.execute("CREATE TABLE t(i INTEGER)")
        x.execute("BEGIN")
        a.cursor().execute("INSERT INTO t VALUES (1)")
        assert y.execute("SELECT * FROM t").fetchall() == []
        y.execute("INSERT INTO t VALUES (2)")
        a.rollback()
        assert x.execute("SELECT * FROM t").fetchall() == [(2,)]
        x.execute("BEGIN")
        x.execute("INSERT INTO t VALUES (3)")
        a.close()
        assert y.execute("SELECT * FROM t").fetchall() == [(2,)]
        with pytest.raises(Error):
            x.execute("SELECT 1")
    finally:
        owner.close()


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT OVERWRITE INTO t VALUES ('bad')",
        "INSERT OVERWRITE INTO t SELECT * FROM absent",
        "CREATE OR REPLACE TABLE t AS SELECT * FROM absent",
        "ALTER TABLE t SWAP WITH absent",
    ],
)
def test_atomic_replacement(cursor, sql):
    cursor.execute("CREATE TABLE t(i INTEGER)")
    cursor.execute("INSERT INTO t VALUES (5)")
    with pytest.raises(Error):
        cursor.execute(sql)
    assert cursor.execute("SELECT * FROM t").fetchall() == [(5,)]


def test_overwrite_own_input(conn, cursor):
    cursor.execute("CREATE TABLE t(i INTEGER)")
    cursor.execute("INSERT INTO t VALUES (5)")
    cursor.execute("BEGIN")
    cursor.execute("INSERT OVERWRITE INTO t SELECT i+1 FROM t")
    assert cursor.execute("SELECT * FROM t").fetchall() == [(6,)]
    conn.rollback()
    assert cursor.execute("SELECT * FROM t").fetchall() == [(5,)]


def test_metadata_is_scoped_and_frozen(conn, cursor):
    cursor.execute("CREATE TABLE t(s VARCHAR(8))")
    cursor.execute("CREATE TABLE IF NOT EXISTS t(s VARCHAR(90))")
    prior = conn.cursor().execute("SELECT * FROM t")
    cursor.execute("CREATE TABLE b(s VARCHAR(5))")
    cursor.execute("ALTER TABLE b SWAP WITH t")
    assert prior.description[0].internal_size == 8
    assert cursor.execute("SELECT * FROM t").description[0].internal_size == 5
    cursor.execute("CREATE SCHEMA other")
    cursor.execute("CREATE TABLE other.t(s VARCHAR(4))")
    assert cursor.execute("SELECT * FROM other.t").description[0].internal_size == 4


def test_reset_owns_only_one_store(tmp_path):
    neighbor = tmp_path / "work.BACKUP.duckdb"
    neighbor.write_bytes(b"untouched")
    for name in ("work", "other"):
        with (
            patch_snowflake(str(tmp_path / f"{name}.duckdb")),
            snowflake.connector.connect() as c,
        ):
            c.cursor().execute("CREATE DATABASE sales")
            c.cursor().execute("CREATE TABLE sales.public.t AS SELECT 1 AS i")
    with patch_snowflake(str(tmp_path / "work.duckdb"), reset=True):
        assert neighbor.read_bytes() == b"untouched"
    with (
        patch_snowflake(str(tmp_path / "other.duckdb")),
        snowflake.connector.connect() as c,
    ):
        assert c.cursor().execute("SELECT * FROM sales.public.t").fetchall() == [(1,)]


def test_stage_boundary(tmp_path, monkeypatch, cursor):
    stage = tmp_path / "stage"
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(stage))
    cursor.execute("CREATE STAGE fixture")
    sentinel = tmp_path / "outside"
    sentinel.write_text("untouched")
    (stage / "FIXTURE" / "link").symlink_to(sentinel)
    for target in ("../../outside", "link"):
        with pytest.raises(Error):
            cursor.execute(f"REMOVE @fixture/{target}")
        assert sentinel.read_text() == "untouched"


def test_bulk_fixture_without_patching():
    import snowduck

    with snowduck.connect() as conn:
        assert (
            snowduck.seed_table(conn, "items", [{"x": 1}, {"x": 2, "tag": "a'b"}]) == 2
        )
        assert conn.cursor().execute("SELECT * FROM items ORDER BY x").fetchall() == [
            (1, None),
            (2, "a'b"),
        ]


def test_cross_connection_metadata_is_invalidated():
    with Connector() as engine, engine.connect("DB") as a, engine.connect("DB") as b:
        a.cursor().execute("CREATE TABLE t(s VARCHAR(4))")
        old = b.cursor().execute("SELECT * FROM t")
        a.cursor().execute("CREATE OR REPLACE TABLE t(s VARCHAR(9))")
        assert b.cursor().execute("SELECT * FROM t").description[0].internal_size == 9
        assert old.description[0].internal_size == 4


def test_duplicate_column_names_keep_both_values(cursor):
    assert cursor.execute("SELECT 1 AS id, 2 AS id").fetchone() == (1, 2)


def test_qualified_temp_is_private_and_never_replaces_permanent():
    with Connector() as engine, engine.connect("DB") as a, engine.connect("DB") as b:
        x = a.cursor()
        x.execute("CREATE TABLE db.public.t AS SELECT 10 AS n")
        x.execute("CREATE OR REPLACE TEMPORARY TABLE db.public.t AS SELECT 20 AS n")
        assert x.execute("SELECT n FROM db.public.t").fetchall() == [(20,)]
        assert b.cursor().execute("SELECT n FROM db.public.t").fetchall() == [(10,)]
        x.execute("BEGIN")
        x.execute("DROP TABLE db.public.t")
        a.rollback()
        assert x.execute("SELECT n FROM db.public.t").fetchall() == [(20,)]
        x.execute("DROP TABLE db.public.t")
        assert x.execute("SELECT n FROM db.public.t").fetchall() == [(10,)]


def test_describe_preserves_rows_and_rejects_scripts(cursor):
    cursor.execute("CREATE TABLE t(i INTEGER)")
    cursor.execute("SELECT 17 AS value")
    assert cursor.describe("SELECT i FROM t")[0].name == "I"
    with pytest.raises(Error):
        cursor.describe("SELECT 1; INSERT INTO t VALUES (1)")
    assert cursor.fetchone() == (17,)
    assert cursor.execute("SELECT * FROM t").fetchall() == []


def test_schema_context_is_independent_and_survives_bad_use():
    with (
        Connector() as engine,
        engine.connect("DB", "A") as a,
        engine.connect("DB", "B") as b,
    ):
        x, y = a.cursor(), b.cursor()
        x.execute("CREATE TABLE t AS SELECT 1 AS n")
        y.execute("CREATE TABLE t AS SELECT 2 AS n")
        with pytest.raises(Error):
            x.execute("USE SCHEMA absent")
        assert x.execute("SELECT CURRENT_SCHEMA(),n FROM t").fetchall() == [("A", 1)]
        assert y.execute("SELECT CURRENT_SCHEMA(),n FROM t").fetchall() == [("B", 2)]


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_ordinal_metadata(conn, cursor, reverse, empty):
    cursor.execute("CREATE TABLE amounts(n NUMBER(9,3) NOT NULL, s VARCHAR(7))")
    cursor.execute("INSERT INTO amounts VALUES (2.125,'word')")
    fields = ["n", "1", "s", "'other'"]
    if reverse:
        fields.reverse()
    sql = "SELECT " + ", ".join(f"{field} AS q" for field in fields) + " FROM amounts"
    if empty:
        sql += " WHERE FALSE"
    original = cursor.describe(sql)
    cursor.execute(sql)
    conn.cursor().execute("DROP TABLE amounts")
    assert original == cursor.description == cursor.description
    cols = original[::-1] if reverse else original
    assert [c.name for c in cols] == ["Q"] * 4
    assert (cols[0].scale, cols[0].precision, cols[0].is_nullable) == (3, 9, False)
    assert cols[1].scale == 0
    assert cols[2].internal_size == 7 and cols[3].internal_size != 7
    row = (2.125, 1, "word", "other")
    assert cursor.fetchall() == ([] if empty else [row[::-1] if reverse else row])


def test_columns_are_read_once_per_source(conn, cursor, monkeypatch):
    cursor.execute("CREATE TABLE measurements(n NUMBER(9,3), value VARCHAR(9))")
    manager = cursor._info_schema_manager
    original = manager.get_table_columns
    reads = []

    def lookup(**kwargs):
        reads.append(kwargs)
        return original(**kwargs)

    monkeypatch.setattr(manager, "get_table_columns", lookup)
    for _ in range(3):
        cursor.execute("SELECT *, 1 AS n FROM measurements")
        cols = cursor.rowtype
        assert [x["scale"] for x in cols] == [3, None, 0]
        cols[0]["scale"] = 4
        assert cursor.description[0].scale == 3
        assert cursor.fetchall() == []
    assert len(reads) == 1
