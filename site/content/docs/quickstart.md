+++
title = "Run your first Snowflake SQL query locally"
description = "Create a local database, load rows and use QUALIFY to find the newest order for each customer."
weight = 2
[extra]
label = "First query"
+++

Use `snowduck.connect()` to open a local session. This example runs entirely in memory. It needs no credentials, network service or external data.

## Find the latest order per customer

[Install SnowDuck](@/docs/installation.md) with `python -m pip install snowduck`. Save this as `latest.py` and run `python latest.py`.

```python
import snowduck

with snowduck.connect(database="shop") as conn:
    snowduck.seed_table(conn, "orders", {
        "customer": ["Ada", "Sam", "Ada"],
        "order_id": [101, 102, 103],
    })
    cur = conn.cursor()
    cur.execute("""
        SELECT customer, order_id
        FROM orders
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY customer ORDER BY order_id DESC
        ) = 1
        ORDER BY customer
    """)
    rows = cur.fetchall()
    print(rows)
    assert rows == [("Ada", 103), ("Sam", 102)]
```

```text
[('Ada', 103), ('Sam', 102)]
```

`ROW_NUMBER` ranks each customer's orders from highest ID to lowest. `QUALIFY` keeps rank one after the window function runs. The final `ORDER BY` makes the output stable for the assertion.

## Use bound parameters

Pass values separately from SQL. Use `%s` for the default Python connector style or select `qmark` for question marks.

```python
import snowduck

with snowduck.connect(paramstyle="qmark") as conn:
    cur = conn.cursor()
    cur.execute("SELECT UPPER(?)", ("O'Brien",))
    assert cur.fetchone() == ("O'BRIEN",)
```

## Keep or share data

The context manager closes the connection. For data that needs to survive the block, choose a [persistent store](@/docs/storage.md). To test an application that imports the Snowflake connector, [patch it in a fixture](@/docs/testing.md).
