+++
title = "Install SnowDuck"
description = "Install SnowDuck from PyPI, add the local SQL API server or Cortex callbacks, and verify your setup with a Snowflake SQL query."
weight = 1
[extra]
label = "Installation"
group = "Get started"
+++

Install [SnowDuck from PyPI](https://pypi.org/project/snowduck/) in a Python 3.11+ virtual environment. Once installed, you can run queries offline.

```bash
python -m pip install snowduck
```

## Which extras do I need?

| Task | Install |
|---|---|
| Run the [SQL API](@/docs/rest-api.md) or [connect dbt](@/docs/dbt.md) | `python -m pip install 'snowduck[server]'` |
| Register [Cortex callbacks](@/docs/ai-functions.md) | `python -m pip install 'snowduck[ai]'` |
| Load or fetch pandas DataFrames | `python -m pip install snowduck pandas` |

## Verify the install

Run this in Python. The result should be `(42,)`.

```python
import snowduck
with snowduck.connect() as conn:
    print(conn.cursor().execute("SELECT 6 * 7").fetchone())
```

For a complete example with input data, [run your first query](@/docs/quickstart.md).

## Develop with uv

```bash
git clone https://github.com/hupe1980/snowduck.git
cd snowduck
uv sync --locked
uv run --locked pytest -q tests/connector
```

To run the server from the checkout, use `uv run --locked --extra server snowduck`.
