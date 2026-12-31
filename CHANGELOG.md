# Changelog

## [0.4.0] - 2026-12-31

### Upgrading from 0.3

- **Rebuild file-backed fixtures in a fresh store.** Keep the database file and its new `<file>.catalogs/` directory together. SnowDuck leaves old sibling catalogs untouched.
- Use DuckDB 1.4.3 or later in the 1.4 series and SQLGlot 30.41.0.
- Connections isolate transactions and temporary tables. With `autocommit=False`, SQL writes, fixture loads and staged imports stay private until commit. A successful context exit commits, an exception rolls back, and setting `AUTOCOMMIT` commits any pending work.
- Submit one statement per SQL API request. Bind positions consecutively from 1. Only queued jobs can be canceled. Reusing an ID with different inputs returns 409. With `retry=true`, an unknown ID returns 404 without executing SQL.
- Unquoted stage names fold to uppercase. Replacing a file requires `OVERWRITE=TRUE`. Missing sources, filtered commands, wildcards, traversal and symlinks raise errors.
- Projected arrays return JSON text. Use `PARSE_JSON('null')` for null elements in stored arrays. Cast string arguments to VARIANT for `ARRAY_CONTAINS`.
- Supported fixed-point divisions return `Decimal`. Division by zero reports `100051`. Unsupported numeric output masks, historical reads and generator time limits raise errors.
- Patched `write_pandas` rejects unsupported options. Both fixture loaders reject sub-microsecond timestamps and maps with non-string keys before replacing a table.

### Added

- Open a session with `snowduck.connect()` or share committed data through `snowduck.Connector()`.
- Load Arrow tables, records and column dictionaries with `seed_table`. Patched `write_pandas` supports append by name, overwrite and automatic table creation.
- Register in-memory Python callbacks for [Cortex AI functions](https://hupe1980.github.io/snowduck/docs/ai-functions/) with `snowduck[ai]`. `AI_COMPLETE` accepts named arguments.
- The [SQL API](https://hupe1980.github.io/snowduck/docs/rest-api/) runs up to four jobs at once and retains 128 handles. The result cache defaults to 64 MiB. Oversized or evicted results return 410 while their handles remain available.

### Fixed

- Named catalogs retain array, object and timestamp declarations. Cursor metadata survives empty results, duplicate labels and later schema changes.
- Time zone conversions preserve target offsets on direct projections. Calendar weeks honor session settings. Numeric formats respect optional blanks and sign placement.
- Array intersection and subtraction count duplicates. Array comparisons distinguish SQL NULL from JSON null.
- Failed replacements and streaming batches preserve existing data. Roll back after a failed multi-step write in a manual transaction.
- Driver responses handle empty and multi-batch Arrow results, timestamps before 1970 and JSON time values.

## [0.3.0] - 2026-09-04

- Expanded DDL and catalog support for comments, string lengths, constraints and sequences.
- Added numeric format models, VARIANT predicates and accessors, and more session and stage commands.
- Added file-backed persistence for named databases.

## [0.2.0] - 2026-09-04

- Expanded `SHOW` commands and database-scoped `INFORMATION_SCHEMA` views for dbt discovery.
- Improved identifier case folding and dbt model lifecycle support.

## [0.1.0] - 2026-09-04

- Added SQL user-defined functions and expanded translation of arrays, regular expressions and Snowflake syntax.
- Improved driver error handling and added tests for Snowflake-specific SQL behavior.

## [0.0.5] - 2026-02-19

- Added local SQL API and Snowpipe Streaming endpoints alongside the driver API.
- Added dbt and streaming client compatibility tests.

## [0.0.4] - 2026-01-22

- Expanded numeric, conditional and SQL function coverage.
- Split the examples into five notebooks covering queries, data operations, functions, advanced SQL and JSON.

## [0.0.3] - 2026-01-22

- Clarified the development and testing scope in the README and fixed a test fixture import.

## [0.0.2] - 2026-01-22

- Provided connector patching, a test decorator and fixture loading for local Snowflake SQL tests.

[0.4.0]: https://github.com/hupe1980/snowduck/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/hupe1980/snowduck/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/hupe1980/snowduck/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/hupe1980/snowduck/compare/v0.0.5...v0.1.0
[0.0.5]: https://github.com/hupe1980/snowduck/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/hupe1980/snowduck/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/hupe1980/snowduck/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/hupe1980/snowduck/tree/v0.0.2
