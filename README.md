# SnowDuck

SnowDuck runs Snowflake SQL locally with DuckDB. Test Python code that uses the Snowflake connector, build dbt models or query the local SQL API without a Snowflake account.

[Documentation](https://hupe1980.github.io/snowduck/docs/) · [Compatibility](https://hupe1980.github.io/snowduck/docs/limitations/) · [Examples](https://github.com/hupe1980/snowduck/tree/main/examples) · [Changelog](https://github.com/hupe1980/snowduck/blob/main/CHANGELOG.md)

## Run a query

Install from PyPI with Python 3.11 or later.

```bash
python -m pip install snowduck
```

```python
import snowduck

with snowduck.connect() as conn:
    snowduck.seed_table(conn, "sales", {
        "city": ["Bern", "Oslo", "Bern"],
        "amount": [4, 7, 5],
    })
    cur = conn.cursor()
    cur.execute("""
        SELECT city, SUM(amount) AS total
        FROM sales
        GROUP BY city
        ORDER BY total DESC
    """)
    assert cur.fetchall() == [("Bern", 9), ("Oslo", 7)]
```

Each connection starts in memory. Use `snowduck.Connector()` to share committed data between sessions or pass `db_file="test.duckdb"` to [keep data on disk](https://hupe1980.github.io/snowduck/docs/storage/).

## Test existing Python code

Use a scoped patch when the code under test calls `snowflake.connector.connect()`.

```python
import snowflake.connector
from snowduck import patch_snowflake, seed_table

with patch_snowflake():
    with snowflake.connector.connect(database="shop") as setup:
        seed_table(setup, "orders", {"amount": [8, 12]})

    with snowflake.connector.connect(database="shop") as app:
        cur = app.cursor()
        cur.execute("SELECT SUM(amount) FROM orders")
        assert cur.fetchone() == (20,)
```

The patch affects the entire process. Look up `connect` on the module at call time. An alias imported before patching bypasses the patch.

Sessions share committed data and keep separate transactions and temporary tables. See [fixture loading and rollback](https://hupe1980.github.io/snowduck/docs/testing/) and [Snowflake SQL behavior](https://hupe1980.github.io/snowduck/docs/snowflake-semantics/).

## Test Cortex SQL with your own functions

Install `python -m pip install 'snowduck[ai]'` and pass a Python callback to an in-memory connection.

```python
import snowduck

def translate(text, source, target):
    return {("hello", "en", "de"): "Hallo"}[(text, source, target)]

with snowduck.connect(ai_functions={"AI_TRANSLATE": translate}) as db:
    sql = "SELECT AI_TRANSLATE(?, 'en', 'de')"
    assert db.cursor().execute(sql, ("hello",)).fetchone() == ("Hallo",)
```

[Cortex callbacks](https://hupe1980.github.io/snowduck/docs/ai-functions/) can return fixtures or call your own model. The [evaluation example](https://github.com/hupe1980/snowduck/blob/main/examples/ai_evaluation.py) runs offline. A remote callback can send data to a provider and incur charges.

## Connect dbt or an HTTP client

```bash
python -m pip install 'snowduck[server]'
snowduck
```

In another terminal, try a query.

```bash
curl -fsS http://127.0.0.1:8000/api/v2/statements \
  -H 'Content-Type: application/json' \
  -d '{"statement":"SELECT 6 * 7 AS answer"}'
```

The response includes `"data":[["42"]]`. See the [SQL API guide](https://hupe1980.github.io/snowduck/docs/rest-api/) or [configure dbt-snowflake](https://hupe1980.github.io/snowduck/docs/dbt/).

**Keep the server on loopback.** Use dummy credentials and trusted SQL only. Queries can access local files. Verify permissions, performance and production behavior in Snowflake.

## Develop

From a checkout, use [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/).

| Command | Purpose |
| --- | --- |
| `just install` | Sync the locked development environment |
| `just check` | Run Ruff, strict mypy and the test suite |
| `uv run --locked pytest -q tests/conformance/test_reference_replay.py` | Replay reviewed Snowflake observations offline |
| `just bench` | Measure first and repeated queries, fixture loads and fixed-point division |
| `just docs-serve` | Preview the [Zola site](https://github.com/hupe1980/snowduck/tree/main/site) |
| `just docs` | Check links, build the site and run examples |
| `uv build` | Build the source distribution and wheel |

Contributions that fix a difference in behavior should include a small query, fixture and expected result. The [conformance suite](https://github.com/hupe1980/snowduck/tree/main/tests/conformance) has examples.

[MIT license](https://github.com/hupe1980/snowduck/blob/main/LICENSE)
