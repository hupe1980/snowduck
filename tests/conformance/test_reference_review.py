"""Review checks for the synthetic reference corpus."""

import pytest

from .reference_cases import check, differences, load_cases


def test_reject_unknown_fields_without_echoing_secrets():
    with pytest.raises(ValueError) as err:
        load_cases({"headers": {"Authorization": "private-marker"}}, {})
    assert "private-marker" not in str(err.value)


def test_type_and_whitespace_are_observable():
    for value, other in [
        ({"type": "text", "value": "1.0 "}, {"type": "text", "value": "1.0"}),
        ({"type": "text", "value": None}, {"type": "fixed", "value": None}),
        ({"type": "array", "value": "[1,2]"}, {"type": "array", "value": "[2,1]"}),
        ({"type": "variant", "value": "true"}, {"type": "variant", "value": "1"}),
        ({"type": "variant", "value": "null"}, {"type": "variant", "value": None}),
        ({"error": "001044"}, {"error": "001003"}),
    ]:
        with pytest.raises(AssertionError):
            check(value, other, None)


def test_stale_allowances_fail_separately_from_new_regressions():
    a, b = ({"type": "text", "value": v} for v in ("a", "b"))
    allowance = {"owner": "text", "reason": "sample", "observed": b}
    check(a, b, allowance)
    with pytest.raises(AssertionError, match="retire"):
        check(a, a, allowance)
    with pytest.raises(AssertionError):
        check(b, a, None)


def test_missing_or_duplicate_id():
    case = {
        "id": "dup",
        "sql": "SELECT 1",
        "reference": {"value": "1", "type": "fixed"},
    }
    fixture = {
        "interface": "SQL API",
        "date": "2026-12-31",
        "version": "1",
        "cases": [case, case],
    }
    with pytest.raises(ValueError):
        load_cases(fixture, {})
    fixture["cases"].pop()
    with pytest.raises(ValueError):
        load_cases(fixture, {"absent": {}})

    for field in ("headers", "requestId"):
        case[field] = "private-marker"
        with pytest.raises(ValueError) as err:
            load_cases(fixture, {})
        assert "private-marker" not in str(err.value)
        del case[field]
    case["sql"] = "SELECT 2"
    with pytest.raises(ValueError, match="Reference set changed"):
        load_cases(fixture, {}, reviewed="earlier")


def test_decimal_text_and_type_are_separate():
    expected = {"type": "fixed", "value": "1.00", "precision": 4, "scale": 2}
    assert differences(expected, {"type": "real", "value": "1.0"}) == [
        "wire text",
        "type",
        "precision",
        "scale",
    ]
    assert differences(expected, dict(expected, value="0.99")) == ["value", "wire text"]
    assert differences(expected, {"error": "100051"}) == ["acceptance"]
