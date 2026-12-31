import pandas as pd
import pytest
import snowflake.connector
from snowflake.connector import pandas_tools
from snowflake.connector.errors import ProgrammingError

import snowduck


def rows(db, name="t"):
    return db.cursor().execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()


def test_manual_loads(monkeypatch, tmp_path):
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(tmp_path / "stages"))
    path = tmp_path / "sample.csv"
    path.write_text("i\n2\n")
    with (
        snowduck.patch_snowflake(),
        snowflake.connector.connect(autocommit=False) as writer,
        snowflake.connector.connect() as observer,
    ):
        c = writer.cursor()
        c.execute("CREATE TABLE t(i INTEGER)")
        c.execute("CREATE STAGE fixture")
        c.execute(f"PUT 'file://{path}' @fixture AUTO_COMPRESS=FALSE")
        for load in [
            lambda: snowduck.seed_table(writer, "t", {"i": [2]}),
            lambda: pandas_tools.write_pandas(writer, pd.DataFrame({"i": [2]}), "t"),
            lambda: c.execute("COPY INTO t FROM @fixture/sample.csv"),
        ]:
            load()
            assert writer.in_transaction
            assert rows(writer) == [(2,)] and rows(observer) == []
            writer.rollback()
            assert rows(writer) == [] and rows(observer) == []
            assert (
                c.execute(
                    "SELECT view_name FROM duckdb_views() WHERE starts_with(view_name,'_fixture_')"
                ).fetchall()
                == []
            )
        snowduck.seed_table(writer, "t", {"i": [3]})
        writer.commit()
        assert rows(observer) == [(3,)]


def test_temporary_target():
    with snowduck.patch_snowflake(), snowflake.connector.connect(database="FIX") as db:
        c = db.cursor()
        c.execute("CREATE TABLE t(n INTEGER)")
        c.execute("INSERT INTO t VALUES (1)")
        c.execute("CREATE TEMP TABLE t(n INTEGER)")
        pandas_tools.write_pandas(db, pd.DataFrame({"n": [2]}), "t")
        assert rows(db) == [(2,)]
        pandas_tools.write_pandas(
            db, pd.DataFrame({"n": [4]}), "t", auto_create_table=True, overwrite=True
        )
        assert rows(db) == [(4,)]
        snowduck.seed_table(db, "fix.public.t", {"n": [3]})
        assert rows(db) == [(3,)]
        c.execute("DROP TABLE t")
        assert rows(db) == [(1,)]


def test_pandas_write_modes():
    with snowduck.patch_snowflake(), snowflake.connector.connect(database="FIX") as db:

        def load(**kwargs):
            return pandas_tools.write_pandas(
                db, pd.DataFrame({"tag": ["ok"], "n": [2]}), "t", **kwargs
            )

        db.cursor().execute("CREATE TABLE t(n INT, tag VARCHAR)")
        db.cursor().execute("INSERT INTO t VALUES (1,'old')")
        assert load(overwrite=True) == (True, 1, 1, [])
        assert rows(db) == [(2, "ok")]
        load(auto_create_table=True)
        assert rows(db) == [(2, "ok"), (2, "ok")]
        db.cursor().execute("DROP TABLE t")
        load(auto_create_table=True)
        assert rows(db) == [("ok", 2)]
        with pytest.raises(ProgrammingError):
            load(on_error="continue")
        assert rows(db) == [("ok", 2)]


@pytest.mark.parametrize(
    "bad",
    [
        "INSERT OVERWRITE INTO t BY NAME SELECT 1 AS missing",
        "INSERT OVERWRITE INTO t VALUES(2,3)",
        "ALTER TABLE t SWAP WITH absent",
    ],
)
def test_failed_replacement(bad):
    with (
        snowduck.Connector() as engine,
        engine.connect(autocommit=False) as db,
        engine.connect() as reader,
    ):
        c = db.cursor()
        c.execute("CREATE TABLE t(n INT)")
        c.execute("INSERT INTO t VALUES (1)")
        db.commit()
        c.execute("INSERT INTO t VALUES(2)")
        with pytest.raises(ProgrammingError):
            c.execute(bad)
        with pytest.raises(ProgrammingError, match="ROLLBACK"):
            db.commit()
        db.rollback()
        assert rows(reader) == [(1,)]
        assert (
            c.execute(
                "SELECT table_name FROM duckdb_tables() WHERE starts_with(table_name,'_overwrite_')"
            ).fetchall()
            == []
        )
        c.execute("INSERT INTO t VALUES(3)")
        db.commit()
        assert rows(reader) == [(1,), (3,)]


def test_values_snapshot(cursor):
    cursor.execute("CREATE TABLE t(n INTEGER)")
    cursor.execute("INSERT INTO t VALUES (5)")
    cursor.execute("INSERT OVERWRITE INTO t VALUES ((SELECT max(n) FROM t))")
    assert cursor.execute("SELECT * FROM t").fetchall() == [(5,)]


def test_fixture_flags():
    with snowduck.patch_snowflake(), snowflake.connector.connect(database="FIX") as db:
        snowduck.seed_table(db, "t", {"i": [1]})
        df = pd.DataFrame({"i": [2]})
        with pytest.raises(TypeError, match="boolean"):
            snowduck.seed_table(db, "t", df, drop_if_exists="false")
        with pytest.raises(TypeError, match="boolean"):
            pandas_tools.write_pandas(db, df, "t", overwrite="false")
        with pytest.raises(ProgrammingError, match="schema"):
            pandas_tools.write_pandas(db, df, "t", database="FIX", overwrite=True)
        assert rows(db) == [(1,)]


def test_rejected_frame_preserves_constraints():
    with (
        snowduck.patch_snowflake(),
        snowflake.connector.connect(autocommit=False) as db,
    ):
        c = db.cursor()
        c.execute("CREATE TABLE t(k INT PRIMARY KEY)")
        c.execute("INSERT INTO t VALUES (1)")
        db.commit()
        with pytest.raises(ProgrammingError, match="(?:duplicate|Duplicate) key"):
            pandas_tools.write_pandas(
                db, pd.DataFrame({"k": [2, 2]}), "t", overwrite=True
            )
        db.rollback()
        assert rows(db) == [(1,)]
        assert (
            c.execute(
                "SELECT view_name FROM duckdb_views() WHERE starts_with(view_name,'_fixture_')"
            ).fetchall()
            == []
        )
