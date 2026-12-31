import pytest
from snowflake.connector.errors import Error


def test_put_missing_file(cursor, tmp_path):
    with pytest.raises(Error):
        cursor.execute(f"PUT file://{tmp_path}/absent.csv @mystage")


@pytest.mark.parametrize("command", ["REMOVE", "RM", "LIST", "LS"])
def test_stage_selection_is_complete(cursor, tmp_path, monkeypatch, command):
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(tmp_path))
    cursor.execute("CREATE STAGE fixture")
    root = tmp_path / "FIXTURE"
    expected = {"one.csv": b"one", "keep.txt": b"two"}
    for name, data in expected.items():
        (root / name).write_bytes(data)
    for args in (
        "@fixture PATTERN='.*csv'",
        "@fixture/one.csv PATTERN='never'",
        "@fixture/one.csv @fixture/keep.txt",
        "extra @fixture",
        "@fixture/../bad",
        "@fixture/?.csv",
        "@fixture --ignored",
        '@"fixture',
    ):
        with pytest.raises(Error):
            cursor.execute(f"{command} {args}")
        assert {p.name: p.read_bytes() for p in root.glob("*")} == expected

    assert len(cursor.execute('LIST @"FIXTURE"').fetchall()) == 2
    cursor.execute("RM @fixture/one.csv;")
    assert (root / "keep.txt").read_bytes() == b"two"
    assert not (root / "one.csv").exists()


def test_stage_constraints_survive_put_copy_and_drop(cursor, tmp_path, monkeypatch):
    stage = tmp_path / "stage"
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(stage))
    src = tmp_path / "sample.csv"
    src.write_text("i\n1\n")
    cursor.execute("CREATE STAGE fixture")
    put = f"PUT 'file://{src}' @fixture AUTO_COMPRESS=FALSE"
    cursor.execute(put)
    target = stage / "FIXTURE" / src.name
    assert target.read_text() == src.read_text()
    src.write_text("i\n2\n")
    cursor.execute("CREATE TABLE sink (i INTEGER)")
    for bad in (
        put,
        put + " OVERWRITE=FALSE",
        put + " PARALLEL=2",
        "DROP STAGE db.public.fixture",
        "COPY INTO sink FROM @fixture/sample.csv PATTERN='never'",
    ):
        with pytest.raises(Error):
            cursor.execute(bad)
        assert target.read_text() == "i\n1\n"
    assert cursor.execute("SELECT * FROM sink").fetchall() == []
    cursor.execute(put + " OVERWRITE=TRUE")
    cursor.execute("COPY INTO sink FROM @fixture/sample.csv")
    assert cursor.execute("SELECT * FROM sink").fetchall() == [(2,)]


def test_quoted_stage_name(cursor, tmp_path, monkeypatch):
    monkeypatch.setenv("SNOWDUCK_STAGE_DIR", str(tmp_path / "stage"))
    src = tmp_path / "a.csv"
    src.write_text("data")
    cursor.execute('CREATE STAGE "lower"')
    cursor.execute(f'PUT file://{src} @"lower"/dir')
    assert cursor.execute('LIST @"lower"').fetchone()[0] == "lower/dir/a.csv"
    with pytest.raises(Error):
        cursor.execute('REMOVE @"lower"/dir/*')
    cursor.execute('REMOVE @"lower"/dir/a.csv')
    assert cursor.execute('LIST @"lower"').fetchall() == []
