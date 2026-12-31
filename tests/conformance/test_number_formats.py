"""Direct execution controls for the numeric format corpus in reference/."""

from decimal import Decimal

import pytest


def test_number_format_applies_to_a_column(cursor):
    cursor.execute("CREATE TABLE amounts (amount NUMBER(10, 2))")
    cursor.execute("INSERT INTO amounts VALUES (1234.5), (-7.25), (0)")
    cursor.execute("SELECT TO_CHAR(amount, '9,999.99') FROM amounts ORDER BY amount")
    assert cursor.fetchall() == [("    -7.25",), ("     0.  ",), (" 1,234.5 ",)]


def test_large_cents(cursor):
    amount = Decimal("9007199254740993.05")
    sql = "SELECT TO_CHAR(CAST(? AS NUMBER(38,2)), 'FM99999999999999999.00'), ?"
    assert cursor.execute(sql, (amount, 42)).fetchone() == (str(amount), 42)


@pytest.mark.parametrize("sign", ["", "-"])
def test_rounding_carry(cursor, sign):
    result = cursor.execute(f"SELECT TO_CHAR({sign}99.995, '99.99')").fetchone()
    assert result == ((sign or " ") + "##.##",)
