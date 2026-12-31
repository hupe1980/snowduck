"""DuckDB macros to emulate Snowflake functions not native to DuckDB."""

from duckdb import DuckDBPyConnection

# SQL macros to emulate Snowflake functions not native to DuckDB
# These macros are database-scoped in DuckDB, so they need to be created in each database
# The macros are created in the 'main' schema of each database so they're accessible
# from any schema within that database.
# Operands are signed unscaled integers. Add half the positive denominator
# before integer division so ties round away from zero. The narrow path can
# use 64-bit arithmetic when both bounds fit in 19 decimal digits.
_RATIO = """CREATE OR REPLACE MACRO {schema}{name}(lhs,rhs,mode,factor) AS
    list_transform([row(lhs,rhs)], pair -> CASE
        WHEN pair[1] IS NULL THEN NULL
        WHEN pair[2] IS NULL THEN IF(mode=2,0,NULL)
        WHEN pair[2]=0 THEN IF(mode=0,error('Division by zero'),0)
        ELSE sign(pair[1])*sign(pair[2])*({body})
    END)[1]"""
_DIRECT = "(abs(pair[1])*factor + (abs(pair[2])>>1)) // abs(pair[2])"
_NARROW = """CAST((abs(pair[1])::UBIGINT*factor::UBIGINT + (abs(pair[2])::UBIGINT>>1))
    // abs(pair[2])::UBIGINT AS HUGEINT)"""
_REMAINDER = """list_transform([abs(pair[1])//abs(pair[2])], q ->
    q*factor + ((abs(pair[1])-q*abs(pair[2]))*factor + (abs(pair[2])>>1))//abs(pair[2])
)[1]"""


def _wide_ratio(chunks: int) -> str:
    """Shift the quotient and remainder by at most 18 places per step."""
    state = """list_transform([abs(pair[1])//abs(pair[2])], q ->
        row(q, abs(pair[1])-q*abs(pair[2])))[1]"""
    for index in range(chunks):
        base = "factor" if index == 0 else "1000000000000000000::HUGEINT"
        # Multiplying the remainder r by base B could overflow HUGEINT.
        # With d = |rhs|, k = ceil(d/B), t = floor(r/k), split B*r = t*d + u.
        # Now 0 <= u < d+B², so even u+floor(d/2) fits in a signed 128-bit value.
        u = f"((qr[2]-t*k)*{base} + t*({base}*k-abs(pair[2])))"
        if index + 1 == chunks:
            step = f"qr[1]*{base}+t+({u}+(abs(pair[2])>>1))//abs(pair[2])"
        else:
            step = f"""list_transform([{u}], v ->
                list_transform([v//abs(pair[2])], c ->
                    row(qr[1]*{base}+t+c, v-c*abs(pair[2])))[1])[1]"""
        state = f"""list_transform([{state}], qr ->
            list_transform([(abs(pair[2])+{base}-1)//{base}], k ->
                list_transform([qr[2]//k], t -> {step})[1])[1])[1]"""
    if chunks == 1:
        limit = f"'{10**38 - 1}'::HUGEINT//factor"
        return f"IF(abs(pair[1]) <= {limit}, {_DIRECT}, {state})"
    return state


_RATIO_BODIES = {
    "narrow": _NARROW,
    "direct": _DIRECT,
    "remainder": _REMAINDER,
    **{f"wide{i}": _wide_ratio(i) for i in range(1, 4)},
}

_MACRO_DEFINITIONS = [
    (
        "_snowduck_convert_zone",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_convert_zone(src, dst, stamp) AS
            timezone(dst::VARCHAR, timezone(src::VARCHAR, stamp::TIMESTAMP))
        """,
    ),
    # January 1 starts week 1. Count configured week boundaries since then.
    # Evaluate a volatile date or parameter only once.
    (
        "_snowduck_january_week",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_january_week(input_date, first_day) AS
          list_transform([input_date], d ->
            1 + (dayofyear(d) + 5 - (isodow(d) + 7 - first_day) % 7) // 7
          )[1]
        """,
    ),
    *[
        (
            f"_snowduck_ratio_{name}",
            _RATIO.format(schema="{schema}", name=f"_snowduck_ratio_{name}", body=body),
        )
        for name, body in _RATIO_BODIES.items()
    ],
    # Pack the operands once before CASE. Macros inline each occurrence
    # of an argument, which would otherwise repeat volatile expressions.
    (
        "_snowduck_ratio",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_ratio(lhs, rhs, mode) AS
          list_transform([row(lhs, rhs)], pair -> CASE
            WHEN pair[1] IS NULL THEN NULL
            WHEN pair[2] IS NULL THEN IF(mode=2, 0, NULL)
            WHEN pair[2]=0 THEN IF(mode=0, error('Division by zero'), 0)
            ELSE pair[1] / pair[2]
          END)[1]
        """,
    ),
    (
        "_snowduck_store_array",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_store_array(items) AS
          list_transform([items], snapshot -> IF(list_position(snapshot, NULL) IS NOT NULL,
             error('A stored ARRAY cannot preserve SQL NULL. Use PARSE_JSON(''null'') for JSON null.'),
             to_json(snapshot)))[1]
        """,
    ),
    (
        "_snowduck_cat",
        "CREATE OR REPLACE MACRO {schema}_snowduck_cat(a,b) AS a || b",
    ),
    (
        "_snowduck_compact",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_compact(items) AS
          list_filter(items, item -> item IS NOT NULL AND json_type(item) <> 'NULL')
        """,
    ),
    (
        "_snowduck_sort",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_sort(items, direction, placement) AS
          list_transform(list_sort(
            list_transform(items, item -> IF(item IS NULL, NULL,
              row(json_type(item) = 'NULL',
                  IF(json_type(item) IN ('BIGINT','UBIGINT','DOUBLE'),
                     TRY_CAST(item AS DOUBLE), NULL),
                  IF(json_type(item) IN ('BIGINT','UBIGINT'),
                     TRY_CAST(item AS HUGEINT), NULL),
                  json_extract_string(item, '$'), item))),
            direction, placement), entry -> entry[5])
        """,
    ),
    (
        "_snowduck_array_agg",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_array_agg(items) AS
          to_json(list_filter(coalesce(items, []), item -> item IS NOT NULL))
        """,
    ),
    (
        "_snowduck_slice",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_slice(items, i, j) AS
          list_transform([row(items, i, j)], data ->
            list_slice(data[1], IF(data[2] < 0, data[2], data[2] + 1),
                                IF(data[3] < 0, data[3] - 1, data[3])))[1]
        """,
    ),
    (
        "_snowduck_text",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_text(v) AS
          CASE WHEN typeof(v) = 'JSON' AND json_type(to_json(v)) = 'VARCHAR'
               THEN json_extract_string(to_json(v), '$') ELSE CAST(v AS VARCHAR) END
        """,
    ),
    (
        "_snowduck_path",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_path(p) AS
          CASE WHEN starts_with(p, '$') THEN p WHEN starts_with(p, '[') THEN '$' || p
               ELSE '$.' || p END
        """,
    ),
    (
        "_snowduck_element",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_element(items, k) AS
          IF(typeof(k) <> 'VARCHAR' AND try_cast(k AS BIGINT) >= 0,
             list_extract(items, try_cast(k AS BIGINT) + 1), NULL)::JSON
        """,
    ),
    (
        "_snowduck_get",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_get(v, k) AS
          CASE WHEN typeof(k) = 'VARCHAR' AND json_type(v) = 'OBJECT'
               THEN json_extract(v, '/' || replace(replace(k::VARCHAR, '~','~0'), '/', '~1'))
               WHEN typeof(k) <> 'VARCHAR' AND try_cast(k AS BIGINT) >= 0 AND json_type(v) = 'ARRAY'
               THEN json_extract(v, try_cast(k AS BIGINT))
          END
        """,
    ),
    # Numeric JSON spellings 1 and 1.0 compare equal. Match only a complete,
    # unquoted decimal to preserve strings and avoid floating point rounding.
    (
        "_snowduck_key",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_key(v) AS
          CASE WHEN regexp_full_match(v::VARCHAR, '-0([.]0+)?') THEN '0'
               WHEN regexp_full_match(v::VARCHAR, '-?[0-9]+[.][0-9]+')
               THEN rtrim(rtrim(v::VARCHAR,'0'),'.')
               ELSE v::VARCHAR
          END
        """,
    ),
    (
        "_snowduck_append",
        "CREATE OR REPLACE MACRO {schema}_snowduck_append(items, v) AS items || [v]",
    ),
    (
        "_snowduck_prepend",
        "CREATE OR REPLACE MACRO {schema}_snowduck_prepend(items, v) AS [v] || items",
    ),
    (
        "_snowduck_position",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_position(needle, items) AS
          list_position(list_transform(items, x -> {schema}_snowduck_key(x)),
              list_transform([to_json(needle)], v -> {schema}_snowduck_key(v))[1]) - 1
        """,
    ),
    # Wrap scalar keys so SQL NULL is a value instead of a skipped list entry.
    (
        "_snowduck_overlap",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_overlap(lhs, rhs) AS
          list_has_any(list_transform(lhs, x -> row({schema}_snowduck_key(x))),
                       list_transform(rhs, x -> row({schema}_snowduck_key(x))))
        """,
    ),
    (
        "_snowduck_distinct",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_distinct(items) AS
          list_transform(list_distinct(list_transform(items, v -> row({schema}_snowduck_key(v)))),
                         entry -> entry[1]::JSON)
        """,
    ),
    # Count (key, side) pairs once. Sorting puts each left count immediately
    # before the matching right count, avoiding one list scan per element.
    (
        "_snowduck_bag",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_bag(a,b,subtract) AS
          list_transform([list_transform(a, x -> row({schema}_snowduck_key(x), 0)) ||
                          list_transform(b, y -> row({schema}_snowduck_key(y), 1))], both_sides ->
            IF(both_sides IS NULL, NULL,
              list_transform([list_sort(map_entries(list_histogram(both_sides)))], hist ->
                flatten(list_transform(
                  list_filter(list_zip(hist, hist[2:]), pair -> pair[1].key[2] = 0),
                  p -> list_resize([]::JSON[],
                    IF(subtract, p[1].value, 0)::BIGINT + IF(subtract,-1,1) *
                      IF(p[2] IS NOT NULL AND p[2].key[1] IS NOT DISTINCT FROM p[1].key[1],
                         least(p[1].value,p[2].value), 0)::BIGINT,
                    p[1].key[1]::JSON))))
              [1]))[1]
        """,
    ),
    (
        "_snowduck_contains",
        """
        CREATE OR REPLACE MACRO {schema}_snowduck_contains(needle, items) AS
          CASE WHEN typeof(needle) IN ('VARCHAR', 'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMP WITH TIME ZONE')
               THEN error('ARRAY_CONTAINS requires a VARIANT search value. Use TO_VARIANT(value).')
               WHEN needle IS NULL THEN NULLIF(list_position(items, NULL) IS NOT NULL, FALSE)
               ELSE list_contains(list_transform(items, x -> {schema}_snowduck_key(x)), {schema}_snowduck_key(to_json(needle)))
          END
        """,
    ),
    # Test the original row so JSON null survives while SQL NULL is omitted.
    (
        "_snowduck_object",
        """
    CREATE OR REPLACE MACRO {schema}_snowduck_object(r) AS (
        to_json(map_from_entries(list_filter(
            map_entries(cast(to_json(r) as map(varchar,json))),
            pair -> cast(r as map(varchar,varchar))[pair.key] IS NOT NULL
        ))))
    """,
    ),
    # INITCAP - capitalize first letter of each word
    # Uses list_transform to process each space-separated word
    (
        "INITCAP",
        """
        CREATE OR REPLACE MACRO {schema}INITCAP(str) AS (
            list_aggregate(
                list_transform(
                    string_split(lower(str), ' '),
                    x -> upper(x[1]) || lower(x[2:])
                ),
                'string_agg',
                ' '
            )
        )
        """,
    ),
    # SOUNDEX - phonetic algorithm (simplified implementation)
    # Standard Soundex: keep first letter, map consonants to digits 1-6, remove vowels/duplicates
    (
        "SOUNDEX",
        """
        CREATE OR REPLACE MACRO {schema}SOUNDEX(str) AS (
            upper(str[1]) || 
            lpad(
                replace(replace(replace(replace(replace(replace(
                    regexp_replace(
                        regexp_replace(
                            translate(upper(str[2:]), 'AEIOUYHW', ''),
                            '([BFPV])+', '1', 'g'
                        ),
                        '([CGJKQSXZ])+', '2', 'g'
                    ),
                    'D', '3'),
                    'T', '3'),
                    'L', '4'),
                    'M', '5'),
                    'N', '5'),
                    'R', '6'
                ),
                3, '0'
            )[1:4]
        )
        """,
    ),
]


def register_macros(duck_conn: DuckDBPyConnection, database: str | None = None) -> None:
    """Register Snowflake-compatible macros in the DuckDB connection.

    Args:
        duck_conn: DuckDB connection to register macros on
        database: If provided, creates macros in the 'main' schema of this database.
                  Otherwise creates in the current schema.
    """
    schema_prefix = f"{database}.main." if database else ""

    for name, macro_template in _MACRO_DEFINITIONS:
        macro_sql = macro_template.format(schema=schema_prefix)
        try:
            duck_conn.execute(macro_sql)
        except Exception as e:
            # A broken macro definition is a bug in SnowDuck, not a user error.
            # Swallowing it silently left the function missing at query time
            # with a misleading "does not exist" error, so surface it here.
            raise RuntimeError(f"Failed to register the {name} macro: {e}") from e
