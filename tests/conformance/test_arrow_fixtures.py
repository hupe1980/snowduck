import json
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pytest
import snowflake.connector
from snowflake.connector import pandas_tools

import snowduck


def test_nested_batch():
    amount = Decimal("9007199254740993.123400")
    data = pa.table(
        {
            "id": pa.array([42], pa.uint32()),
            "tags": pa.array([[1, 2]], pa.list_(pa.int64(), 2)),
            "profile": [{"city": "Bonn"}],
            "meta": pa.array([[("n", 3)]], pa.map_(pa.string(), pa.int64())),
            "amount": pa.array([amount], pa.decimal128(28, 6)),
        }
    )
    with (
        snowduck.Connector() as engine,
        engine.connect(database="APP") as db,
        engine.connect(database="APP") as other,
    ):
        assert snowduck.seed_table(db, "items", data) == 1
        c = other.cursor()
        i, tags, profile, meta, value = c.execute("SELECT * FROM items").fetchone()
        assert (i, json.loads(tags), json.loads(profile), json.loads(meta), value) == (
            42,
            [1, 2],
            {"city": "Bonn"},
            {"n": 3},
            amount,
        )
        assert [f["type"] for f in c.rowtype] == [
            "fixed",
            "array",
            "object",
            "object",
            "fixed",
        ]
        assert all(f["precision"] is None for f in c.rowtype[1:4])
        assert c.execute(
            "SELECT GET(tags,1)::INT,profile:city::VARCHAR FROM items"
        ).fetchone() == (2, "Bonn")
        assert list(c.execute("SELECT * FROM items").fetch_pandas_all()["AMOUNT"]) == [
            amount
        ]


def test_dataframe_load():
    with snowduck.patch_snowflake(), snowflake.connector.connect(database="APP") as db:
        frame = pd.DataFrame({"first list": [["z"]], "obj": [{"foo": True}]})
        pandas_tools.write_pandas(db, frame, "tbl", auto_create_table=True)
        pandas_tools.write_pandas(db, frame, "tbl")
        c = db.cursor()
        assert (
            c.execute('SELECT "first list",obj FROM tbl').fetchall()
            == [('["z"]', '{"foo":true}')] * 2
        )
        assert [x["type"] for x in c.rowtype] == ["array", "object"]


def test_timestamp_precision(conn):
    c = conn.cursor()
    snowduck.seed_table(conn, "events", {"n": [1]})
    with pytest.raises(ValueError, match="microsecond"):
        snowduck.seed_table(
            conn,
            "events",
            pa.table({"when": pa.array([123456789], pa.timestamp("ns", tz="UTC"))}),
        )
    assert c.execute("SELECT * FROM events").fetchone() == (1,)
    data = pa.table(
        {
            "secs": pa.array([1], pa.timestamp("s")),
            "ms": pa.array([50], pa.timestamp("ms")),
            "d": pa.array([123456000], pa.timestamp("ns", tz="UTC")),
        }
    )
    snowduck.seed_table(conn, "events", data)
    c.execute("ALTER SESSION SET TIMEZONE='Asia/Kathmandu'")
    s, ms, d = c.execute("SELECT * FROM events").fetchone()
    assert (s.second, ms.microsecond, d.microsecond, d.hour) == (1, 50000, 123456, 5)
    assert [x["type"] for x in c.rowtype] == [
        "timestamp_ntz",
        "timestamp_ntz",
        "timestamp_ltz",
    ]


def test_precise_unsigned_and_quoted_names(conn):
    data = pa.table(
        {
            'a"b': pa.array([2**64 - 1], pa.uint64()),
            "numbers": pa.array([[1]], pa.large_list(pa.int32())),
        }
    )
    snowduck.seed_table(conn, "typed", data)
    assert conn.cursor().execute('SELECT "A""B", numbers FROM typed').fetchone() == (
        Decimal("18446744073709551615"),
        "[1]",
    )
    with pytest.raises(ValueError, match="string object keys"):
        snowduck.seed_table(
            conn,
            "typed",
            pa.table({"m": pa.array([[(1, 2)]], pa.map_(pa.int64(), pa.int64()))}),
        )
    assert conn.cursor().execute("SELECT numbers FROM typed").fetchone() == ("[1]",)
