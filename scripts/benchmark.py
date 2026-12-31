"""Report first-call and warmed latency with identical, checked results."""

from collections.abc import Callable
from decimal import Decimal
from importlib.metadata import version
from statistics import median
from time import perf_counter

import snowflake.connector

from snowduck import patch_snowflake, seed_table


def measure(label: str, run: Callable[[], None], count: int = 30) -> None:
    samples = []
    for _ in range(count):
        start = perf_counter()
        run()
        samples.append((perf_counter() - start) * 1000)
    print(f"{label:26} {samples[0]:10.3f} {median(samples[1:]):10.3f} {count:6}")


def main() -> None:
    print(
        "  ".join(
            f"{name} {version(name)}" for name in ("duckdb", "sqlglot", "pyarrow")
        )
    )
    print(f"{'Operation':26} {'First ms':>10} {'Median ms':>10} {'Calls':>6}")
    with (
        patch_snowflake(),
        snowflake.connector.connect(database="LAB", schema="PUBLIC") as conn,
    ):
        cur = conn.cursor()
        data = {"id": list(range(1000)), "tag": ["value"] * 1000}
        delta = 0

        def query() -> None:
            row = cur.execute(
                "SELECT REGEXP_LIKE('xabcx','a.c'), TO_NUMBER('13.6')"
            ).fetchone()
            assert row == (False, 14)

        def seed() -> None:
            assert seed_table(conn, "items", data) == 1000
            row = cur.execute("SELECT count(*),sum(id) FROM items").fetchone()
            assert row == (1000, 499500)

        def group() -> None:
            rows = cur.execute("SELECT tag, SUM(id) FROM items GROUP BY tag").fetchall()
            assert rows == [("value", 499500)]

        def distinct() -> None:
            nonlocal delta
            delta += 1
            rows = cur.execute(
                f"SELECT tag, SUM(id)+{delta} FROM items GROUP BY tag"
            ).fetchall()
            assert rows == [("value", 499500 + delta)]

        measure("Repeated SELECT", query)
        measure("Seed + aggregate 1,000", seed, 6)
        measure("Repeated GROUP BY", group)
        measure("Distinct GROUP BY", distinct)

        cur.execute("""CREATE TABLE amounts AS
            SELECT 9007199254740993::NUMBER(38,0) AS n,
                   1::NUMBER(5,1) AS d
            FROM TABLE(GENERATOR(ROWCOUNT => 10000))""")

        def ratios() -> None:
            row = cur.execute("SELECT SUM(n/d) FROM amounts").fetchone()
            assert row == (Decimal("90071992547409930000.000000"),)

        measure("Fixed ratios 10,000", ratios, 10)


if __name__ == "__main__":
    main()
