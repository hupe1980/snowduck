+++
title = "SnowDuck documentation"
description = "Learn how to run Snowflake SQL locally, set up isolated tests, connect dbt and understand differences from a live warehouse."
sort_by = "weight"
template = "doc.html"
page_template = "doc.html"
[extra]
label = "Overview"
+++

SnowDuck translates Snowflake SQL with SQLGlot and runs it in DuckDB. [Install the Python package](@/docs/installation.md) and [run your first query](@/docs/quickstart.md) without a Snowflake account.

Use a [connector patch](@/docs/testing.md) for existing Python code or the [HTTP server](@/docs/rest-api.md) for dbt and SQL API clients. Check [compatibility](@/docs/limitations.md) before relying on local results.
