+++
title = "Snowflake compatibility and limits"
description = "Choose which assertions to run locally and which features need a live Snowflake account."
weight = 10
[extra]
label = "Compatibility"
+++

SnowDuck runs a subset of Snowflake SQL in DuckDB for local development and testing. Use Snowflake to verify permissions, warehouse performance and production integrations.

## What to test where

| Test goal | Use locally | Verify in Snowflake |
|---|---|---|
| Transformations | Joins, CTEs, window functions, QUALIFY and common scalar functions | Exact casts, numeric overflow, collation, timezone and regex edge cases |
| Fixtures | Local tables, views, SQL macros and simulated stages | External integrations, stored procedures and remote files |
| Session state | Autocommit, explicit transactions, session variables and named time zones | Implicit DDL commits, recovery after failed statements and cross-database writes |
| Metadata | Common SHOW, DESCRIBE and INFORMATION_SCHEMA queries | Policy visibility, complete grants and account history |
| dbt and drivers | SQL compilation, local model runs, selected driver and HTTP paths | Authentication, retries after network failure and production concurrency |
| Performance | Local test runtime and fixture size | Query plans, credits, scaling and physical storage |

## Common surprises

- DuckDB treats identifiers case-insensitively. SnowDuck folds unquoted names to uppercase. Avoid objects distinguished only by quoted case.
- Use explicit types for fixtures. Declared string lengths are metadata. DuckDB can accept longer strings. A single transaction can write to only one attached database.
- The SQL API encodes results in batches. The [cache limit](@/docs/rest-api.md#result-limits) covers retained payloads. DuckDB can buffer a full query. Python and driver cursors retain their own results so that other queries can run on the same connection.
- [Time zone conversion](@/docs/snowflake-semantics.md#time-zones) preserves the target offset on direct two-argument projections and simple named views. DuckDB stores an instant. A stored column or an intermediate expression can display it in the session zone. Test ambiguous local input times against Snowflake.
- Historical `AT`, `BEFORE` and `CHANGES` inputs fail before a write. Load a separate snapshot table for each point in time. Use `GENERATOR(ROWCOUNT => 10)` for deterministic rows. Time limits are unsupported.
- Roles, users, regions, versions and warehouses can be simulated. Changing roles does not enforce grants.

## SQL features with local behavior

| Feature | Behavior to allow for |
|---|---|
| Temporary tables and views | Names must be unique across schemas in one session. DuckDB can resolve an unqualified name to its session temporary object after a schema change. Use qualified references. |
| TRANSIENT, SECURE, CLUSTER BY and retention settings | Local tables and views have ordinary DuckDB storage and visibility. |
| Materialized views and clones | Materialized views use ordinary views. Cloning copies data eagerly. |
| ARRAY, OBJECT and VARIANT columns | Named tables retain distinct declarations over shared JSON storage. A declared type does not enforce JSON shape. The unnamed store can report VARIANT for all three. Projected JSON has only one null representation. [Array writes](@/docs/snowflake-semantics.md#can-i-store-a-sql-null-in-an-array) reject undefined elements in supported transformations. FLATTEN uses a constant SEQ. |
| Numeric input and output | Input conversion can strip decorations without validating placement. Output supports fixed-position literal masks. Dynamic, scientific, localized and `PR` output models are unsupported. |
| Division | Fixed literals, explicit NUMBER casts and simple fixed-point columns through joins and projections support exact rounding. Aggregates, set operations, untyped bindings and unresolved expressions can use floating-point division. Cast both operands to NUMBER to make precision explicit. |
| Cortex AI | [Callbacks](@/docs/ai-functions.md) supply responses. Check model behavior, costs, native VECTOR columns and managed jobs in Snowflake. |
| TIMESTAMP_LTZ and TIMESTAMP_TZ | Named and temporary table declarations distinguish LTZ from TZ. Stored instants can lose the original offset. Precision is microseconds. |
| [Derived columns](@/docs/snowflake-semantics.md#when-do-declared-types-survive-a-query) | Modified stars, ambiguous joins, expressions and set operations beyond compatible positional UNION ALL can lose logical types. |
| JavaScript and Python UDFs, XML, spatial types and multi-table INSERT | Outside the local SQL subset. |
| SHOW STAGES | Lists directories in the stage root across all databases and schemas. |

## Report a difference

[Open an issue](https://github.com/hupe1980/snowduck/issues) with a minimal table, synthetic rows, the query, expected and actual output, and your package versions. Remove tokens, real account names and customer data.
