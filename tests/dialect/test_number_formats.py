import pytest
from snowflake.connector.errors import ProgrammingError


def test_invalid_model_replaces_result(cursor):
    good = "SELECT TO_CHAR(1.2, '9.99')"
    cursor.execute(good)
    for mask in ("999.99PR", "9X9", "9" * 129):
        with pytest.raises(ProgrammingError) as error:
            cursor.execute(f"SELECT TO_CHAR(1.2, '{mask}')")
        assert error.value.errno == 100138
        with pytest.raises(TypeError):
            cursor.fetchone()
        assert cursor.execute(good).fetchone() == (" 1.2 ",)


def test_other_conversions(cursor):
    assert cursor.execute("""
        SELECT TO_CHAR('2024-01-15'::DATE, 'MM/DD/YYYY'),
               TO_CHAR('2024-01-15'::TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS'),
               TO_CHAR(1234.5), TO_CHAR(1234.5,'TM9'),
               TO_CHAR(NULL::NUMBER, '999.99')
    """).fetchone() == ("01/15/2024", "2024-01-15 00:00:00", "1234.5", "1234.5", None)
