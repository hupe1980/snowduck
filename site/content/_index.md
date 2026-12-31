+++
title = "Run Snowflake SQL locally with DuckDB"
description = "SnowDuck runs Snowflake SQL locally with DuckDB. Test Python connector code, dbt models and SQL API requests without a Snowflake account."

[[extra.questions]]
title = "How does SnowDuck run Snowflake SQL?"
answer = "SnowDuck translates Snowflake SQL with SQLGlot and executes it in DuckDB. It simulates session settings and database catalogs for local tests."
link = "@/docs/snowflake-semantics.md"
more = "Compare SQL behavior"
[[extra.questions]]
title = "Where does SnowDuck store my data?"
answer = "Tables live in memory by default. Pass db_file to save them on disk. Local stages store files in a separate directory."
link = "@/docs/storage.md"
more = "Manage local data"
[[extra.questions]]
title = "Which tests still need Snowflake?"
answer = "Use Snowflake to check access policies, warehouse performance, credit usage and cloud integrations. Verify any SQL edge cases your application depends on."
link = "@/docs/limitations.md"
more = "Check compatibility"
[[extra.examples]]
title = "Query from Python"
text = "Open an in-memory session."
file = "query.py"
link = "@/docs/quickstart.md"
more = "Run your first query"
code = '''
```python
import snowduck

with snowduck.connect() as conn:
    cur = conn.cursor()
    cur.execute("""
        SELECT city
        FROM (VALUES ('Oslo'), ('Bern'))
            AS cities(city)
        QUALIFY ROW_NUMBER() OVER (
            ORDER BY city
        ) = 1
    """)
    assert cur.fetchone() == ("Bern",)
```
'''
output = "One row returned · Bern"
[[extra.examples]]
title = "Test connector code"
text = "Redirect connections inside a test."
file = "test_orders.py"
link = "@/docs/testing.md"
more = "Write a fixture"
code = '''
```python
import snowflake.connector
import snowduck

with (
    snowduck.patch_snowflake(),
    snowflake.connector.connect() as db,
):
    data = {"amount": [8, 12]}
    snowduck.seed_table(db, "orders", data)
    cur = db.cursor()
    cur.execute("""
        SELECT SUM(amount) FROM orders
    """)
    assert cur.fetchone() == (20,)
```
'''
output = "Two orders · Total 20"
[[extra.examples]]
title = "Start a local server"
text = "Connect dbt or send an HTTP request."
file = "terminal"
link = "@/docs/rest-api.md"
more = "Explore the server"
code = '''
```bash
python -m pip install 'snowduck[server]'
snowduck

# In a second terminal
base=http://127.0.0.1:8000
curl "$base/api/v2/statements" \
  -H 'Content-Type: application/json' \
  -d '{"statement":"SELECT 6 * 7"}'
```
'''
output = 'Response includes "data": [["42"]]'
+++
