+++
title = "Snowflake SQL behavior in DuckDB"
description = "Check expected results for pattern matching, NULLs, type conversion, date arithmetic and catalog metadata."
weight = 9
[extra]
label = "SQL behavior"
+++

Use these queries to check how SnowDuck handles SQL NULL, JSON values, numeric precision, time zones and column metadata. See the [function reference](@/docs/functions.md) for supported forms.

## Regular expressions

`REGEXP_LIKE` and `RLIKE` match the whole string. Add `.*` on each side for a substring search. `REGEXP_SUBSTR` returns SQL NULL when the pattern fails.

```sql
SELECT REGEXP_LIKE('xabcx', 'a.c');       -- FALSE
SELECT REGEXP_LIKE('xabcx', '.*a.c.*');   -- TRUE
SELECT REGEXP_SUBSTR('abc', '[0-9]+');    -- NULL
```

## SQL NULL and JSON null

`OBJECT_CONSTRUCT` drops pairs with SQL NULL values. `OBJECT_CONSTRUCT_KEEP_NULL` keeps them. For the wildcard form, use a single source. Name the fields explicitly across joins.

```sql
SELECT OBJECT_CONSTRUCT('a', 1, 'b', NULL);             -- {"a":1}
SELECT OBJECT_CONSTRUCT_KEEP_NULL('a', 1, 'b', NULL);   -- {"a":1,"b":null}
SELECT IS_NULL_VALUE(PARSE_JSON('null'));                -- TRUE
SELECT IS_NULL_VALUE(NULL);                              -- NULL
SELECT CONCAT_WS(',', 'a', NULL, 'b');                   -- NULL
```

## Arrays and paths

`TO_VARIANT('null')` encodes a string. `PARSE_JSON('null')` parses a present JSON null. A missing key yields SQL NULL. `GET` and path expressions retain VARIANT values, so cast to VARCHAR to remove JSON string quotes.

Index arrays from zero. Use double quotes inside the path for keys that contain a literal dot. `FLATTEN` exposes `SEQ`, `KEY`, `PATH`, `INDEX`, `VALUE` and `THIS`. Order rows by an explicit key such as `INDEX` when comparing results.

```sql
SELECT GET(ARRAY_CONSTRUCT('a', 'b'), 1)::VARCHAR;       -- b
SELECT ARRAY_CONTAINS('two'::VARIANT, ARRAY_CONSTRUCT(1,'two')); -- TRUE
SELECT ARRAY_SLICE(ARRAY_CONSTRUCT(1,2,3,4), 1, 3);      -- [2,3]
SELECT IS_NULL_VALUE(PARSE_JSON('{}'):missing);          -- SQL NULL
SELECT JSON_EXTRACT_PATH_TEXT('{"a":{"b":1}}', 'a.b');  -- '1'
SELECT JSON_EXTRACT_PATH_TEXT('{"a.b":2}', '"a.b"');     -- '2'
```

### How do I sort or combine arrays?

`ARRAY_SORT` uses numeric order for numbers and lexical order for strings. Ascending order puts SQL NULL last by default. The third argument controls SQL NULL placement independently of JSON null. For heterogeneous elements, use `ARRAY_CAT` to concatenate them. Ordering mixed objects or arbitrary-precision decimals can differ from Snowflake.

```sql
SELECT ARRAY_SORT(PARSE_JSON('[10,2,1]'));                 -- [1,2,10]
SELECT ARRAY_COMPACT([1, NULL, PARSE_JSON('null'), 2]);   -- [1,2]
SELECT ARRAY_CAT([1], ['two']);                            -- [1,"two"]
SELECT ARRAY_AGG(n) WITHIN GROUP (ORDER BY n DESC)
FROM (VALUES (1), (NULL), (3)) t(n);                       -- [3,1]
```

Decode projected arrays with `json.loads(value)` in Python. `ARRAY_AGG` omits SQL NULL, preserves JSON null and returns `[]` if there are no values. Use an explicit ordering when comparing aggregate results.

### How do array operations handle duplicates?

[Intersection](https://docs.snowflake.com/en/sql-reference/functions/array_intersection) and [subtraction](https://docs.snowflake.com/en/sql-reference/functions/array_except) count copies. If the left array has three copies of `2` and the right has two, the intersection contains two copies and subtraction leaves one. Sort scalar results before asserting their order. `ARRAY_DISTINCT` also leaves order unspecified.

```sql
SELECT ARRAY_INTERSECTION([2,2,2,3], [2,2]);              -- [2,2]
SELECT ARRAY_SORT(ARRAY_EXCEPT([2,2,2,3], [2,2]));       -- [2,3]
SELECT ARRAY_REVERSE(ARRAY_APPEND([1,'x'], TRUE));        -- [true,"x",1]
SELECT ARRAY_POSITION(NULL, [1, PARSE_JSON('null'), NULL]); -- 2
SELECT ARRAYS_OVERLAP([NULL], [PARSE_JSON('null')]);      -- FALSE
```

Use these comparisons with scalar values. Compare fixed-point values directly. Floating-point conversions, scientific notation and differences in object key order can affect equality. The result of an array transformation is JSON text. Once encoded, JSON cannot represent an undefined element separately from JSON null.

### Can I store a SQL NULL in an array?

Snowflake distinguishes an [undefined element from JSON null](https://docs.snowflake.com/en/sql-reference/functions/array_construct). SnowDuck stores arrays as JSON. Use `PARSE_JSON('null')` for a JSON null. SQL NULL can represent a missing array.

When a constructor, slice or array transformation still contains an undefined element at the first conversion to stored JSON, the statement fails. This includes intermediate projections in a CTE or view. Apply a slice directly to the constructor if you need to remove that element before storage.

```sql
CREATE TABLE items_by_order (items ARRAY);
INSERT INTO items_by_order SELECT ARRAY_CONSTRUCT(1, PARSE_JSON('null'));
INSERT INTO items_by_order SELECT ARRAY_SLICE(ARRAY_CONSTRUCT(NULL, 2), 1, 2);
SELECT items FROM items_by_order ORDER BY ARRAY_SIZE(items); -- [2] then [1,null]
```

## Numeric conversion

`TO_NUMBER` defaults to precision 38 and scale 0. A format model describes the input spelling. Specify precision and scale to keep fractional digits. The `AS_` family checks the underlying variant type. A numeric-looking string remains a string.

```sql
SELECT TO_NUMBER('13.6');                      -- 14
SELECT TO_NUMBER('13.6', 10, 2);               -- 13.60
SELECT TRY_TO_NUMBER('missing');               -- NULL
SELECT AS_INTEGER(PARSE_JSON('"5"'));          -- NULL
```

## Number formats

For fixed-point output, `9` reserves an optional position and `0` requires a digit. Use `FM` to remove padding. A sign takes one position. Overflow replaces digit positions with hashes after rounding. Brackets make spaces visible here.

```sql
SELECT '[' || TO_CHAR(1234.5, '9999.99') || ']'; -- [ 1234.5 ]
SELECT '[' || TO_CHAR(1234.5, '9999.00') || ']'; -- [ 1234.50]
SELECT TO_CHAR(1.2, 'FM99.99');                  -- 1.2
SELECT TO_CHAR(-99.995, '99.99');                -- -##.##
```

Use a typed NULL such as `NULL::NUMBER` with a numeric model. See [Snowflake format models](https://docs.snowflake.com/en/sql-reference/sql-format-models) for the full language.

## Division

SnowDuck rounds once for fixed-point literals, explicit NUMBER casts and fixed-point columns. A direct projection, alias or plain `SELECT *` from one source carries the declaration through a CTE or subquery. Qualify columns when joining sources with shared names. Following [Snowflake's division rules](https://docs.snowflake.com/en/sql-reference/operators-arithmetic), the output gets up to six extra fractional places, up to scale twelve. Higher input scales are retained. Precision is capped at 38.

```sql
SELECT 1 / 3;                             -- 0.333333
SELECT 10::NUMBER(10,2) / 3::NUMBER(5,1); -- 3.33333333
SELECT DIV0(10, NULL);                    -- NULL
SELECT DIV0NULL(10, NULL);                -- 0.000000
SELECT DIV0NULL(NULL, 0);                 -- NULL
```

An evaluated division by zero with a non-null numerator raises error `100051`. Use `NULLIF(divisor, 0)` when a missing value is the right outcome.

### How do I avoid losing cents or large integers?

Cast both operands before dividing when using untyped bindings, aggregates or a UNION. Unknown operand types can lead to floating-point division. Casting the quotient afterward cannot restore missing digits.

```python
from decimal import Decimal
import snowduck

with snowduck.connect() as db:
    cur = db.cursor()
    cur.execute("SELECT ?::NUMBER(38,0) / ?::NUMBER(5,1)", (9007199254740993, 1))
    assert cur.fetchone() == (Decimal("9007199254740993.000000"),)
    assert cur.description[0].scale == 6
```

## Dates and timestamps

`DAYNAME` and `MONTHNAME` use three-letter abbreviations. `NEXT_DAY` and `PREVIOUS_DAY` exclude the input date. Adding a day to a DATE literal preserves its type. Smaller units or an untyped column can produce a timestamp.

```sql
SELECT DAYNAME(DATE '2024-01-15');                   -- Mon
SELECT NEXT_DAY(DATE '2024-01-15', 'Mon');           -- 2024-01-22
SELECT '2024-01-15 10:11:12 +0200'::TIMESTAMP_TZ;     -- 10:11:12 +02:00
```

### Time zones

SnowDuck starts in UTC. Pass `timezone="Europe/Berlin"` when opening a connection or use `ALTER SESSION SET TIMEZONE = 'Europe/Berlin'`. Check the current setting with `SELECT CURRENT_TIMEZONE()`. Use an IANA zone name. `ALTER SESSION UNSET TIMEZONE` restores the engine default.

[CONVERT_TIMEZONE](https://docs.snowflake.com/en/sql-reference/functions/convert_timezone) has two useful forms.

| Call | Result |
|---|---|
| `CONVERT_TIMEZONE(source, target, ts)` | A wall clock without a time zone. Bind all three arguments in that order. |
| `CONVERT_TIMEZONE('America/New_York', ts)` | An instant displayed with the target offset. A naive input uses the session zone. An aware input keeps its instant. |

```sql
SELECT CONVERT_TIMEZONE('America/New_York', t) AS local_time
FROM (VALUES ('2024-11-03 05:30'::TIMESTAMP_NTZ),
             ('2024-11-03 06:30'::TIMESTAMP_NTZ)) v(t)
ORDER BY t;
```

In a UTC session, both rows display 01:30 in New York. The first has offset −04:00 and the second −05:00. Use UTC input to test this transition unambiguously.

### Which timestamp type should I use?

| Type | Meaning and local behavior |
|---|---|
| `TIMESTAMP_NTZ` | A wall clock, such as a store opening time, without an associated zone |
| `TIMESTAMP_LTZ` | An instant displayed in the session zone. Named database tables preserve the declaration on reopen. |
| `TIMESTAMP_TZ` | An instant with an offset. Direct literal casts preserve an explicit offset such as `+02:00`. |

For a two-argument conversion, use a literal target zone in a direct projection, a simple CTE or a named view. The cursor carries that zone through Python, Arrow and JSON. A mutable table stores the instant. Keep the original offset in another column if you need it later. Temporary tables keep their declarations for the owning session. Complex expressions can lose the LTZ type hint. DuckDB resolves ambiguous or nonexistent source wall times. Check those cases in Snowflake before relying on them.

### Calendar weeks

Use `ALTER SESSION` on the connection that runs the query. The [Snowflake calendar rules](https://docs.snowflake.com/en/sql-reference/functions-date-time#calendar-weeks-and-weekdays) distinguish the start of a week from the year it belongs to.

- `WEEK_START=0` starts weeks on Monday and numbers Sunday as 0 through Saturday as 6. Values 1 through 7 select Monday through Sunday as the first day and number weekdays from 1. This also sets the boundary for `DATE_TRUNC`, `LAST_DAY` and `DATEDIFF` with the week unit.
- `WEEK_OF_YEAR_POLICY=0` assigns a week to the year containing at least four of its days. With `1`, January 1 starts week 1 and the first and last weeks can be short.
- `DAYOFWEEKISO`, `WEEKISO` and `YEAROFWEEKISO` always use Monday and the four-day rule.

```sql
ALTER SESSION SET WEEK_START = 7, WEEK_OF_YEAR_POLICY = 1;
SELECT WEEK(d), YEAROFWEEK(d), WEEKISO(d), YEAROFWEEKISO(d)
FROM (SELECT DATE '2021-01-03' AS d);
ALTER SESSION UNSET WEEK_START, WEEK_OF_YEAR_POLICY;
```

Sunday, January 3 starts week 2 of 2021 in this session. It falls in ISO week 53 of 2020. Resetting both parameters restores their defaults of 0. Use a persistent connection for this example. Each SQL API submission has its own session.

## Sessions and result metadata

`SET` evaluates the right-hand expression. The string `'001'` stays a string. `LAST_QUERY_ID()` refers to the previous successful statement on that connection. A positive argument counts from the beginning and a negative one counts back from the end.

Result metadata follows column position, even for empty results. In `SELECT amount AS n, 1 AS n FROM sales` the integer keeps its own scale. Prefer tuple rows for duplicate labels. Dictionary rows keep only one value per name. Later table changes leave a completed result’s metadata intact.

### When do declared types survive a query?

A named database distinguishes `ARRAY`, `OBJECT` and `VARIANT` in the cursor, `DESC TABLE` and `INFORMATION_SCHEMA.COLUMNS`. They share JSON storage. Direct column references in simple CTEs and derived queries keep the declaration, including `TIMESTAMP_LTZ` and string lengths. Qualify repeated names in joins. A left join can return NULL for a right-side field declared `NOT NULL`.

`UNION ALL` matches fields by position. If the branches disagree on a type or display zone, SnowDuck falls back to the physical result. Use explicit aliases for stored queries and explicit casts when a computed expression needs a specific logical type. A declared string length alone does not enforce a storage limit.

See [compatibility and limits](@/docs/limitations.md) for cases to check in Snowflake.
