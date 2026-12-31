+++
title = "Test the Snowflake Python connector locally"
description = "Use a scoped patch, seed data from Python or Arrow and test transaction boundaries with separate sessions."
weight = 3
[extra]
label = "Python tests"
group = "Workflows"
+++

Use `patch_snowflake()` when application code calls `snowflake.connector.connect()`. It replaces that function and `snowflake.connector.pandas_tools.write_pandas` for the duration of a block.

## Test an application function

```python
import snowflake.connector
from snowduck import patch_snowflake, seed_table

def order_total():
    with snowflake.connector.connect(database="shop") as conn:
        cur = conn.cursor()
        cur.execute("SELECT SUM(price) FROM orders")
        return cur.fetchone()[0]

def test_order_total():
    with patch_snowflake():
        with snowflake.connector.connect(database="shop") as setup:
            seed_table(setup, "orders", [{"price": 7}, {"price": 5}])
        assert order_total() == 12

test_order_total()
```

The setup session and application share committed rows. Each has its own transaction, variables and temporary tables. Use `@snowduck.mock_snowflake` for a single synchronous test.

> Patching is process-wide. Import the connector module and look up `connect` on it at call time. An alias imported earlier with `from snowflake.connector import connect` will bypass the patch. Use dummy settings, and avoid concurrent patches in the same process.

## Load fixtures

`seed_table(conn, name, data)` accepts a dictionary of columns, a list of records, an Arrow table or a pandas DataFrame. It returns the number of rows written. Missing record fields become SQL NULL. Use Arrow for exact decimal and timestamp types.

The helper creates or replaces the table, including its schema. Set `drop_if_exists=False` to catch accidental replacement. For constraints or declared lengths, create the table in SQL and insert rows into it. If a temporary table shadows the target, both `seed_table` and patched `write_pandas` write to it.

### Which fixture types survive a round trip?

Use a named database to retain logical types in the catalog. Both loaders use the Arrow schema, including the schema inferred from a DataFrame. Use an explicit Arrow type when a column is empty or entirely null.

```python
import json
from decimal import Decimal
import pyarrow as pa
import snowduck

data = pa.table({
    "amount": pa.array([Decimal("9007199254740993.12")], pa.decimal128(20, 2)),
    "tags": [["blue", "blue", "red"]],
    "details": [{"city": "Bonn"}],
})

with snowduck.connect(database="SHOP") as db:
    snowduck.seed_table(db, "orders", data)
    cur = db.cursor().execute("""
        SELECT amount, ARRAY_INTERSECTION(tags, ['blue', 'blue']),
               details:city::VARCHAR FROM orders
    """)
    amount, matches, city = cur.fetchone()
    assert amount == Decimal("9007199254740993.12")
    assert json.loads(matches) == ["blue", "blue"]
    assert city == "Bonn"
```

| Top-level Arrow column | Local representation |
|---|---|
| Lists, large lists and fixed-size lists | `ARRAY` backed by JSON |
| Structs and maps with string keys | `OBJECT` backed by JSON |
| Decimal with 1 to 38 digits and a scale between 0 and its precision | Fixed-point number with the source precision and scale |
| Unsigned 64-bit integer | `NUMBER(20,0)` |
| Timestamp without a zone | `TIMESTAMP_NTZ` wall time |
| Timestamp with a zone | `TIMESTAMP_LTZ` instant displayed in the session zone |

A top-level timestamp must fit exactly in microseconds. A nonzero nanosecond remainder raises `ValueError` before replacement. Choose how to round it in the producer. Keep exact financial values in scalar decimal columns. Extracting a number from nested JSON can round it. When Arrow has already filled missing struct fields with nulls, the loader cannot recover which keys were absent.

### How does patched `write_pandas` load data?

It returns `(True, 1, row_count, [])` after loading a DataFrame as a single local batch. Columns match by name, so their order can differ from the table. Pass both `database` and `schema` when specifying a database. Set `quote_identifiers=False` to fold names to uppercase.

| Options | Effect |
|---|---|
| Defaults | Append to an existing table |
| `overwrite=True` | Replace rows and preserve the existing table definition |
| `auto_create_table=True` | Create a missing table from the DataFrame, then append |
| Both flags | Recreate the table using the DataFrame schema |

The patch rejects extra connector options such as `on_error`. Use the [Snowflake connector](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#write_pandas) to test upload settings, file chunking or stage permissions.

## Test rollback

```python
import snowduck

with snowduck.Connector() as engine:
    with engine.connect(autocommit=False) as writer, engine.connect() as reader:
        writer.cursor().execute("CREATE TABLE t (i INTEGER)")
        writer.cursor().execute("INSERT INTO t VALUES (1)")
        assert reader.cursor().execute("SELECT * FROM t").fetchall() == []
        writer.rollback()
        assert writer.cursor().execute("SELECT * FROM t").fetchall() == []
```

Keep the engine open for the entire test. Cursors on one connection share a transaction. In manual mode the first `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE`, staged `COPY INTO`, `seed_table` or patched `write_pandas` starts it. A read alone leaves `CURRENT_TRANSACTION()` at NULL.

| Action | Effect on pending writes |
|---|---|
| `commit()` or `COMMIT` | Makes changes visible to other sessions |
| `rollback()` or `ROLLBACK` | Discards changes |
| Exit a manual-mode connection context normally | Commits, then closes |
| Exit with an exception or call `close()` directly | Discards uncommitted changes |
| `autocommit(True)` or `ALTER SESSION SET AUTOCOMMIT = FALSE` | Commits the active transaction before setting the mode, even if the value is unchanged |

Autocommit defaults to on. Use `BEGIN` in either mode. A repeated `BEGIN` keeps the existing transaction.

After an aborted transaction or failed multi-step write such as `INSERT OVERWRITE` or `SWAP WITH`, call `rollback()` before continuing. This also discards earlier uncommitted changes. Staged files stay on disk.

Use one connection throughout a transaction. Each SQL API submission starts a separate session. Local DDL can roll back with an existing transaction. Check [implicit DDL commits](https://docs.snowflake.com/en/sql-reference/transactions) in Snowflake.
