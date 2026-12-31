"""Run one typed SQL API assertion per reviewed Snowflake observation."""

import json
import socket
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from snowduck.server import create_app

from .reference_cases import check, load_cases

ROOT = Path(__file__).with_name("reference")
DIFFERENCES = json.loads((ROOT / "differences.json").read_text())
REVIEWED = "595fd6a00229ea7083c4fa1e09821ece4273b5a9a7444f481d76d76cba4ee90c"
CASES = load_cases(
    json.loads((ROOT / "scalars.json").read_text()), DIFFERENCES, reviewed=REVIEWED
)


@pytest.fixture(scope="module")
def api():
    def offline(*args):
        pytest.fail("Reference replay attempted a network connection")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(socket.socket, "connect", offline)
        with TestClient(create_app()) as client:
            yield client


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_reference(api, case):
    response = api.post("/api/v2/statements", json={"statement": case["sql"]})
    data = response.json()
    if response.status_code == 422:
        actual = {"error": data["code"]}
    else:
        assert response.status_code == 200
        assert len(data["data"]) == len(data["data"][0]) == 1
        column = data["resultSetMetaData"]["rowType"][0]
        actual = {
            "type": column["type"],
            "value": data["data"][0][0],
        }
        if "precision" in case["reference"]:
            actual.update(precision=column["precision"], scale=column["scale"])
    try:
        check(case["reference"], actual, DIFFERENCES.get(case["id"]))
    except AssertionError as exc:
        pytest.fail(f"{case['id']}  {case['sql']}\n{exc}")
