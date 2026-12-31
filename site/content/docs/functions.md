+++
title = "Snowflake SQL function reference"
description = "Find local string, date, array, window and JSON functions and review differences in their supported inputs."
weight = 7
[extra]
label = "Function reference"
group = "SQL reference"
+++

SnowDuck supports the following Snowflake SQL functions for local tests. See [SQL behavior](@/docs/snowflake-semantics.md) for worked examples and [compatibility](@/docs/limitations.md) for differences from Snowflake.

## String functions

| Task | Functions |
|---|---|
| Combine text | `CONCAT`, `CONCAT_WS` |
| Count characters | `LENGTH`, `LEN`, `RTRIMMED_LENGTH` |
| Count bytes | `OCTET_LENGTH` |
| Change case | `UPPER`, `LOWER`, `INITCAP` |
| Trim or pad | `TRIM`, `LTRIM`, `RTRIM`, `LPAD`, `RPAD` |
| Extract text | `LEFT`, `RIGHT`, `SUBSTRING`, `SUBSTR`, `SPLIT_PART` |
| Split into an array or rows | `SPLIT`, `TABLE(SPLIT_TO_TABLE(...))` |
| Edit text | `INSERT`, `REPLACE`, `REVERSE`, `REPEAT`, `TRANSLATE` |
| Search | `CHARINDEX`, `POSITION`, `STARTSWITH`, `ENDSWITH`, `CONTAINS` |
| Compare strings | `SOUNDEX`, `EDITDISTANCE`, `JAROWINKLER_SIMILARITY` (0–100) |
| Parse URL components | `PARSE_URL` decodes escapes and returns `parameters` as an object |
| Set collation | `COLLATE` accepts case-insensitive specifiers (`-ci`). `COLLATION` returns NULL. |

## Regular expression functions

| Function | Notes |
|----------|-------|
| `REGEXP_LIKE` / `RLIKE` | Anchored at both ends, as in Snowflake |
| `REGEXP_REPLACE` | Replaces all occurrences by default |
| `REGEXP_SUBSTR` | Returns NULL for no match. Accepts position, occurrence and group |
| `REGEXP_SUBSTR_ALL` | Returns every match |
| `REGEXP_COUNT` | Optional start position |
| `REGEXP_INSTR` | One-based index or 0 for no match |

## Date/time functions

| Task | Functions |
|---|---|
| Read the clock | `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `GETDATE`, `SYSDATE` |
| [Work with time zones](@/docs/snowflake-semantics.md#time-zones) | `CURRENT_TIMEZONE`, `CONVERT_TIMEZONE` |
| Extract a part | `DATE_PART`, `EXTRACT`, `YEAR`, `QUARTER`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `DAYOFYEAR` |
| [Calculate calendar weeks](@/docs/snowflake-semantics.md#calendar-weeks) | `DAYOFWEEK`, `DAYOFWEEKISO`, `WEEK`, `WEEKOFYEAR`, `WEEKISO`, `YEAROFWEEK`, `YEAROFWEEKISO` |
| Add or compare intervals | `DATEADD`, `TIMESTAMPADD`, `DATEDIFF`, `TIMESTAMPDIFF`, `MONTHS_BETWEEN` |
| Find boundaries | `DATE_TRUNC`, `LAST_DAY`, `TIME_SLICE` |
| Find a weekday excluding the input date | `NEXT_DAY`, `PREVIOUS_DAY` |
| Get a three-letter name | `DAYNAME`, `MONTHNAME` |
| Convert dates and times | `TO_DATE`, `TRY_TO_DATE`, `TO_TIME`, `TO_TIMESTAMP`, `TRY_TO_TIMESTAMP`, `TO_CHAR` |

### Date literals

```sql
SELECT DATE '2024-01-15';
SELECT TIMESTAMP '2024-01-15 10:30:00';
```

## Numeric functions

| Task | Functions |
|---|---|
| Round or truncate | `CEIL`, `CEILING`, `FLOOR`, `ROUND`, `TRUNC`, `TRUNCATE` |
| Calculate | `ABS`, `SIGN`, `MOD`, `POWER`, `POW`, `SQRT`, `EXP`, `LN`, `LOG`, `LOG10` |
| Compare | `GREATEST`, `LEAST` |
| Generate and group values | `RANDOM`, `UNIFORM`, `WIDTH_BUCKET` |
| Convert zero and NULL | `NULLIFZERO`, `ZEROIFNULL` |
| [Divide by zero](@/docs/snowflake-semantics.md#division) | `DIV0` and `DIV0NULL` return zero for a zero divisor with a non-null numerator. `DIV0NULL` also handles a NULL divisor. |

## Aggregate functions

| Task | Functions |
|---|---|
| Summarize | `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `MEDIAN`, `MODE` |
| Measure spread | `STDDEV`, `STDDEV_POP`, `STDDEV_SAMP`, `VARIANCE`, `VAR_POP`, `VAR_SAMP` |
| Compare distributions | `CORR`, `COVAR_POP`, `COVAR_SAMP`, `PERCENTILE_CONT`, `PERCENTILE_DISC` |
| Combine values | `LISTAGG`, `OBJECT_AGG`, `ARRAY_AGG` |
| Count distinct values | `APPROX_COUNT_DISTINCT`, `HLL` |

`ARRAY_AGG` omits SQL NULL and returns `[]` for an empty group. Use `WITHIN GROUP (ORDER BY ...)` for reproducible order.

### HyperLogLog

`HLL_ACCUMULATE`, `HLL_COMBINE` and `HLL_ESTIMATE` store distinct values locally. Counts are exact and the sketches are incompatible with Snowflake.

## Window functions

| Task | Functions |
|---|---|
| Rank rows | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE` |
| Read other rows | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` |
| Calculate a relative position | `CUME_DIST`, `PERCENT_RANK` |

### QUALIFY clause

Use QUALIFY to filter the results of a window function.

```sql
SELECT *
FROM sales
QUALIFY ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC) = 1;
```

## JSON functions

| Task | Functions |
|---|---|
| Parse or encode | `PARSE_JSON`, `TRY_PARSE_JSON`, `TO_JSON`, `TO_VARIANT`, `TO_OBJECT` |
| Read fields | `GET`, `GET_PATH`, `JSON_EXTRACT_PATH_TEXT`, `OBJECT_KEYS` |
| Build objects | `OBJECT_CONSTRUCT` drops SQL NULL values. `OBJECT_CONSTRUCT_KEEP_NULL` retains them. |
| Edit objects | `OBJECT_INSERT`, `OBJECT_DELETE`, `OBJECT_PICK`, `MAP_CAT` |
| Expand objects or arrays | [LATERAL FLATTEN](#lateral-flatten) or `TABLE(FLATTEN(...))` |

For a nested JSON key, use `GET_PATH(data, 'customer.name')`.

## VARIANT predicates and accessors

Type checks use the stored value. For example, `AS_INTEGER(PARSE_JSON('"5"'))` returns NULL. See
[SQL behavior](@/docs/snowflake-semantics.md).

| Function | Notes |
|----------|-------|
| `IS_ARRAY` / `IS_OBJECT` | Check the JSON container type |
| `IS_NULL_VALUE` | Detects JSON null. SQL NULL propagates |
| `IS_INTEGER` / `IS_DOUBLE` / `IS_DECIMAL` / `IS_REAL` | Check the JSON numeric type |
| `IS_BOOLEAN` / `IS_VARCHAR` / `IS_CHAR` | Check boolean or text values |
| `IS_DATE` / `IS_DATE_VALUE` / `IS_TIME` | Partial. The VARIANT is a string that reads back as that type |
| `IS_TIMESTAMP_NTZ` / `IS_TIMESTAMP_LTZ` / `IS_TIMESTAMP_TZ` | Uses the string representation |
| `IS_BINARY` | Uses the string representation |
| `AS_VARCHAR` / `AS_CHAR` | Returns the string unquoted, NULL for any other type |
| `AS_INTEGER` / `AS_DOUBLE` / `AS_REAL` | NULL when the VARIANT holds another type |
| `AS_DECIMAL` / `AS_NUMBER` | Optional precision and scale are honored |
| `AS_BOOLEAN` / `AS_ARRAY` / `AS_OBJECT` | NULL when the VARIANT holds another type |
| `AS_DATE` / `AS_TIME` / `AS_BINARY` | Uses a cast because JSON has no equivalent type |
| `AS_TIMESTAMP_NTZ` / `AS_TIMESTAMP_LTZ` / `AS_TIMESTAMP_TZ` | Uses the string representation |
| `GET` | Both `GET(array, index)` and `GET(object, key)` |
| `MAP_CAT` | Right-hand object wins on a shared key |
| `TYPEOF` | Reports the value type |

## Session context functions

| Function | Notes |
|----------|-------|
| `CURRENT_ROLE` / `CURRENT_DATABASE` / `CURRENT_SCHEMA` | From the connection |
| `CURRENT_WAREHOUSE` / `CURRENT_SECONDARY_ROLES` | From the connection |
| `CURRENT_VERSION` / `CURRENT_CLIENT` | Simulated driver information |
| `CURRENT_ACCOUNT` / `CURRENT_ACCOUNT_NAME` | Fixed mock values |
| `CURRENT_REGION` / `CURRENT_IP_ADDRESS` | Fixed mock values |

## Cortex AI functions

Use [Python callbacks](@/docs/ai-functions.md) for a local implementation of `AI_COMPLETE`, `AI_CLASSIFY` and other Cortex operations. Each function requires explicit registration. Text completion accepts [named arguments](@/docs/ai-functions.md#can-i-pass-named-arguments).

## User-defined functions

| Feature | Notes |
|---------|-------|
| `CREATE FUNCTION ... AS $$ ... $$` | Compiled to a DuckDB macro |
| `CREATE FUNCTION ... AS '...'` | Quoted body |
| Table UDFs (`RETURNS TABLE`) | Called via `TABLE(fn())` |
| `DROP FUNCTION f(TYPE)` | Signature accepted and ignored |
| `LANGUAGE JAVASCRIPT` / `PYTHON` | Unsupported |

SQL UDF bodies can call other supported Snowflake functions.

```sql
CREATE OR REPLACE FUNCTION is_valid_id(id VARCHAR)
RETURNS BOOLEAN
AS $$ LENGTH(id) = 11 AND REGEXP_LIKE(id, '[0-9]+') $$;

SELECT is_valid_id('12345678901');  -- TRUE
```

## Array functions

| Function | Notes |
|----------|-------|
| `ARRAY_CONSTRUCT` | Encodes mixed types as JSON in a projection. |
| `ARRAY_SIZE` / `ARRAY_LENGTH` | Count elements. |
| `ARRAY_APPEND` / `ARRAY_PREPEND` | Add one element at the end or beginning. Scalar elements can have different types. |
| `ARRAY_REVERSE` | Reverse order, preserving scalar values. |
| `ARRAY_CAT` | Combines two arrays and preserves mixed scalar types. A missing input produces SQL NULL. |
| `ARRAY_COMPACT` | Removes SQL NULL and JSON null. |
| `ARRAY_SORT` | Numeric arrays or text arrays. Use literal booleans for ascending order and SQL NULL placement. |
| `ARRAY_SLICE` | Zero-based, exclusive end. Negative bounds count from the end. |
| `ARRAY_CONTAINS` | Cast a string search value to VARIANT. |
| `ARRAY_POSITION` | First zero-based match or SQL NULL. SQL NULL and JSON null match separately. |
| `ARRAY_DISTINCT` | Retain one copy per value. Order is unspecified. |
| `ARRAY_FLATTEN` | Combine nested arrays into one array. |
| `ARRAY_TO_STRING` | Join elements with a delimiter. |
| `ARRAYS_OVERLAP` | Match shared values, including matching null kinds. |
| `ARRAY_INTERSECTION` | Keep the smaller count of each shared value. |
| `ARRAY_EXCEPT` | Remove one copy per matching occurrence in the second array. |

See [duplicate and null handling](@/docs/snowflake-semantics.md#how-do-array-operations-handle-duplicates).

### LATERAL FLATTEN

Expand arrays or objects into rows with a lateral join.

```sql
SELECT
    f.value::string AS item
FROM my_table,
LATERAL FLATTEN(input => items) f;
```

## Conditional functions

| Task | Functions |
|---|---|
| Choose a result | `CASE`, `IFF`, `DECODE` |
| Handle NULL | `IFNULL`, `NVL`, `NVL2`, `COALESCE`, `NULLIF` |
| Compare including NULL | `EQUAL_NULL` maps to `IS NOT DISTINCT FROM` |

## Hash & encoding functions

| Task | Functions |
|---|---|
| Hash values | `MD5`, `MD5_HEX`, `MD5_BINARY`, `SHA1`, `SHA1_HEX`, `SHA2`, `SHA2_HEX`, `HASH` |
| Base64 conversion | `BASE64_ENCODE`, `BASE64_DECODE_STRING`, `BASE64_DECODE_BINARY`, `TRY_BASE64_DECODE_STRING` |
| Hex conversion | `HEX_ENCODE`, `HEX_DECODE_STRING`, `HEX_DECODE_BINARY`, `TRY_HEX_DECODE_STRING` |

## Type conversion functions

| Task | Functions |
|---|---|
| Cast values | `CAST`, `TRY_CAST` |
| Format dates and [fixed-point numbers](@/docs/snowflake-semantics.md#number-formats) | `TO_CHAR`, `TO_VARCHAR` |
| Parse numbers | `TO_NUMBER`, `TO_DECIMAL`, `TO_DOUBLE`, `TRY_TO_NUMBER`, `TRY_TO_DECIMAL`, `TRY_TO_DOUBLE` |
| Parse booleans and times | `TO_BOOLEAN`, `TRY_TO_BOOLEAN`, `TO_TIME`, `TIME` |
| Decode HEX (default), BASE64 or UTF-8 | `TO_BINARY`, `TRY_TO_BINARY` |

## System functions

| Function | Notes |
| --- | --- |
| `CURRENT_SESSION` | Numeric identifier for this connection |
| `CURRENT_TRANSACTION` | Identifier of an active explicit or manual-mode transaction, or NULL |
| `LAST_QUERY_ID` | A successful statement on this connection |
| `SYSTEM$TYPEOF` | DuckDB's physical type name |
| `GET_DDL` | Local SQL for tables, views, sequences and functions. Can return NULL for a missing object |

## Boolean functions

| Function | Notes |
|----------|-------|
| `BOOLAND` / `BOOLOR` / `BOOLXOR` / `BOOLNOT` | Numeric inputs are treated as booleans |
| `BOOLAND_AGG` / `BOOLOR_AGG` | Aggregate boolean values |

## Predicates

| Syntax | Notes |
|--------|-------|
| `LIKE ANY (...)` / `LIKE ALL (...)` | Expanded to OR / AND chains |
| `ILIKE ANY (...)` | Case-insensitive match against any pattern |
| `x REGEXP p` | Anchored, like `REGEXP_LIKE` |
