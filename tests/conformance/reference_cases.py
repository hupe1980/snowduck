"""Offline comparisons. Only the reviewed scalar fields belong in a fixture."""

import hashlib
import json
from decimal import Decimal


def _validate(outcome):
    if (
        set(outcome) == {"error"}
        and isinstance(outcome["error"], str)
        and outcome["error"].isdigit()
    ):
        return
    if set(outcome) == {"type", "value", "precision", "scale"}:
        if outcome["type"] != "fixed" or not all(
            isinstance(outcome[k], int) for k in ("precision", "scale")
        ):
            raise ValueError("Invalid fixed point observation")
    elif set(outcome) != {"type", "value"}:
        raise ValueError("Unknown observation fields")
    if not isinstance(outcome["type"], str) or not isinstance(
        outcome["value"], (str, type(None))
    ):
        raise ValueError("Expected one typed cell or a SQL error code")


def load_cases(source, differences, *, reviewed=None):
    if (
        set(source) != {"version", "date", "interface", "cases"}
        or source["interface"] != "SQL API"
    ):
        raise ValueError("Unexpected capture metadata")
    ids = set()
    for case in source["cases"]:
        if set(case) != {"id", "sql", "reference"} or not case["sql"].startswith(
            "SELECT "
        ):
            raise ValueError("Invalid scalar observation")
        if not case["id"] or case["id"] in ids:
            raise ValueError("Missing or repeated identifier")
        ids.add(case["id"])
        _validate(case["reference"])
    if not ids or differences.keys() - ids:
        raise ValueError("Missing reference case")
    for item in differences.values():
        if (
            set(item) != {"owner", "reason", "observed"}
            or not item["owner"]
            or not item["reason"]
        ):
            raise ValueError("Unknown difference fields")
        _validate(item["observed"])
    if reviewed:
        payload = json.dumps(source, sort_keys=True).encode()
        if hashlib.sha256(payload).hexdigest() != reviewed:
            raise ValueError(
                "Reference set changed. Review the query and outcome together."
            )
    return source["cases"]


def _number(text):
    return ("number", Decimal(text))


def _normalized(cell):
    if cell.get("type") in {"object", "array", "variant"} and cell["value"] is not None:
        # Distinguish JSON numbers from booleans and SQL NULL from JSON null.
        data = json.loads(cell["value"], parse_int=_number, parse_float=_number)
        return cell["type"], data
    return cell


def differences(expected, actual):
    """Report each mismatched field even if the primary value is also wrong."""
    if "error" in expected or "error" in actual:
        if ("error" in expected) != ("error" in actual):
            return ["acceptance"]
        return [] if expected == actual else ["error code"]
    fields = []
    left, right = expected["value"], actual["value"]
    if {expected["type"], actual["type"]} <= {"fixed", "real"} and None not in (
        left,
        right,
    ):
        if Decimal(left) != Decimal(right):
            fields.append("value")
        if left != right:
            fields.append("wire text")
    elif _normalized(expected) != _normalized(actual):
        if left != right:
            fields.append("value")
    for field in ("type", "precision", "scale"):
        if expected.get(field) != actual.get(field):
            fields.append(field)
    return fields


def check(expected, actual, allowance):
    fields = differences(expected, actual)
    if fields:
        assert allowance and actual == allowance["observed"], (
            f"{', '.join(fields)} mismatch, expected {expected!r}, received {actual!r}"
        )
    else:
        assert allowance is None, "Fixed result, retire its allowance"
