"""Compare successful execution of reviewed constant queries with stock SQLGlot.

Report differences in physical DuckDB types and wire-independent values.
Translation and execution failures are separate. A match suggests a candidate
for review. Run the full conformance suite before removing a rewrite.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys

import duckdb
import sqlglot
from snowflake.connector.errors import ProgrammingError

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from snowduck.dialect import Dialect  # noqa: E402
from snowduck.dialect.context import DialectContext  # noqa: E402
from snowduck.info_schema import InfoSchemaManager  # noqa: E402
from snowduck.macros import register_macros  # noqa: E402

CONFORMANCE = pathlib.Path(__file__).resolve().parent.parent / "tests" / "conformance"


def statements() -> list[str]:
    path = CONFORMANCE / "reference" / "scalars.json"
    return sorted({case["sql"] for case in json.loads(path.read_text())["cases"]})


def _run(connection: duckdb.DuckDBPyConnection, sql: str) -> str:
    try:
        connection.execute(sql)
        types = [str(column[1]) for column in connection.description]
        return repr((types, connection.fetchall()))
    except duckdb.Error as exc:
        return f"error: {str(exc).splitlines()[0][:70]}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true", help="list agreements")
    args = parser.parse_args()

    connection = duckdb.connect()
    register_macros(connection)
    dialect = Dialect(
        context=DialectContext(info_schema_manager=InfoSchemaManager(connection))
    )

    agree: list[str] = []
    differs: list[tuple[str, str, str]] = []
    untranslatable: list[str] = []

    for sql in statements():
        try:
            ours = sqlglot.parse_one(sql, read="snowflake").sql(dialect=dialect)
            theirs = sqlglot.transpile(sql, read="snowflake", write="duckdb")[0]
        except (
            sqlglot.errors.SqlglotError,
            ValueError,
            NotImplementedError,
            ProgrammingError,
        ):
            untranslatable.append(sql)
            continue

        ours_result = _run(connection, ours)
        theirs_result = _run(connection, theirs)
        if ours_result.startswith("error:") and theirs_result.startswith("error:"):
            untranslatable.append(sql)
        elif ours_result == theirs_result:
            agree.append(sql)
        else:
            differs.append((sql, ours_result, theirs_result))

    total = len(agree) + len(differs)
    print(f"statements compared: {total}")
    print(f"  same result as plain sqlglot : {len(agree)}")
    print(f"  SnowDuck-specific behaviour  : {len(differs)}")
    if untranslatable:
        print(f"  failed translation or both executions  : {len(untranslatable)}")

    if args.verbose and agree:
        print("\nAGREE - upstream now produces the same answer:")
        for sql in agree:
            print(f"  {sql[:100]}")

    print("\nDIFFERS - SnowDuck's own behaviour (verify each is deliberate):")
    for sql, ours_result, theirs_result in differs:
        print(f"  {sql[:96]}")
        print(f"      snowduck: {ours_result[:76]}")
        print(f"      sqlglot : {theirs_result[:76]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
