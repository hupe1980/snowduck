+++
title = "Manage local data and stages"
description = "Choose in-memory or file-backed databases, reset fixtures and use local PUT, LIST, COPY INTO and REMOVE."
weight = 4
[extra]
label = "Storage and stages"
+++

A plain connection owns an in-memory DuckDB instance. Pass `db_file` to reopen data in a later process. Named Snowflake databases map to separate DuckDB catalogs so identical table names can coexist.

## Reopen a store

```python
from pathlib import Path
from tempfile import TemporaryDirectory
import snowduck

with TemporaryDirectory() as folder:
    file = str(Path(folder) / "shop.duckdb")
    with snowduck.connect(file, database="sales") as conn:
        conn.cursor().execute("CREATE TABLE orders AS SELECT 1 AS id")
    with snowduck.connect(file, database="sales") as conn:
        assert conn.cursor().execute("SELECT * FROM orders").fetchall() == [(1,)]
```

Keep `shop.duckdb` and the reserved `shop.duckdb.catalogs/` directory together. Close all writers before moving them.

## Reset a test database

`patch_snowflake("shop.duckdb", reset=True)` deletes the selected database and its managed catalog files before opening the patch. Use a dedicated test directory and close other connections first. Stage data has a separate lifetime.

## Stage local files

Set `SNOWDUCK_STAGE_DIR` to a private fixture directory. Its default is `/tmp/snowduck_stage`. For a CSV file with a header and integer IDs at `/tmp/items.csv`, run the statements on one connection.

```sql
CREATE STAGE uploads;
PUT file:///tmp/items.csv @uploads;
LIST @uploads;
CREATE TABLE items (id INTEGER);
COPY INTO items FROM @uploads/items.csv;
REMOVE @uploads/items.csv;
DROP STAGE uploads;
```

Use a single stage name and relative paths. Unquoted names fold to uppercase. `PUT` copies a regular local file without compression. A second upload to the same path fails unless you add `OVERWRITE=TRUE`. `COPY INTO` accepts one staged file without extra options.

`LIST` reports names, sizes and checksums. Inspect the results before deleting anything. `REMOVE @uploads/items.csv` removes one file. A directory target removes the entire directory recursively. `REMOVE @uploads` and `DROP STAGE uploads` remove the local stage directory. `PATTERN`, wildcards, extra targets, traversal and symlinks are unsupported.

**Stage changes survive a SQL rollback.** Use a disposable directory. Verify cloud storage, encryption and transfer options in Snowflake.
