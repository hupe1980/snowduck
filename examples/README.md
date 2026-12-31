# SnowDuck examples

## Evaluate a completion callback

Run `uv run --locked python examples/ai_evaluation.py` from the checkout. The [evaluation example](ai_evaluation.py) runs four labeled tickets through `AI_COMPLETE` with fixed answers. To try your own model, pass a function accepting `(model, prompt)` to `evaluate`. It should return `access`, `billing` or `None`. A remote callback can send ticket text to a provider and incur charges.

## Notebooks

Run `uv run --locked jupyter lab examples` from the checkout. Each notebook starts with fresh in-memory data. Run cells from top to bottom in a separate kernel for each notebook.

1. [Connect and query](01-getting-started.ipynb)
2. [Create, seed and update tables](02-data-operations.ipynb)
3. [Explore SQL functions](03-functions.ipynb)
4. [Use windows and common table expressions](04-advanced-sql.ipynb)
5. [Query JSON and arrays](05-json-arrays.ipynb)

For an application test, use a scoped [connector patch](https://hupe1980.github.io/snowduck/docs/testing/).
