from starlette.testclient import TestClient

from snowduck.server import create_app


def test_ai_http_boundary():
    def classify(text, labels):
        if text == "fail":
            raise RuntimeError("private-marker")
        return {"labels": labels[:1]}

    with TestClient(create_app(ai_functions={"AI_CLASSIFY": classify})) as http:

        def run(text):
            return http.post(
                "/api/v2/statements",
                json={
                    "statement": f"SELECT AI_CLASSIFY('{text}', ['p','q']) AS choice"
                },
            )

        failed = run("fail")
        assert failed.status_code == 422 and "private-marker" not in failed.text
        assert "AI_CLASSIFY" in failed.json()["message"]
        good = run("success").json()
        assert good["data"] == [['{"labels":["p"]}']]
        assert good["resultSetMetaData"]["rowType"][0]["type"] == "object"


def test_named_completion_http():
    calls = []

    def complete(model, prompt):
        calls.append((model, prompt))
        return "ok"

    with TestClient(create_app(ai_functions={"AI_COMPLETE": complete})) as http:
        api = "/api/v2/statements"
        rejected = http.post(
            api,
            json={
                "statement": "SELECT AI_COMPLETE(model=>'m',wrong=>'private-marker')"
            },
        )
        assert rejected.status_code == 422
        assert "private-marker" not in rejected.text
        assert not calls
        result = http.post(
            api,
            json={
                "statement": "SELECT AI_COMPLETE(prompt => ?, model => ?) AS answer",
                "bindings": {
                    "1": {"type": "TEXT", "value": "hello"},
                    "2": {"type": "TEXT", "value": "brief"},
                },
            },
        )
        assert result.json()["data"] == [["ok"]]
        assert calls == [("brief", "hello")]
