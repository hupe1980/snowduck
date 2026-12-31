from starlette.testclient import TestClient

from snowduck.server import create_app


def test_batch_atomicity_and_token_consumption():
    channel = "/databases/D/schemas/PUBLIC/pipes/ITEMS/channels/test"
    with TestClient(create_app()) as client:

        def send(token, rows):
            return client.post(
                "/v2/streaming/data" + channel + "/rows",
                params={"continuationToken": token},
                content=rows,
            )

        start = client.put("/v2/streaming" + channel).json()["next_continuation_token"]
        token = send(start, '{"n":1}').json()["next_continuation_token"]
        assert send(start, '{"n":1}').status_code == 400
        for bad in ['{"n":2}\n{"n":"bad"}', '{"n":2}\n{"x":3}', "null", "[]", "{}"]:
            assert send(token, bad).status_code == 400
        assert send(token, '{"n":4}').status_code == 200
        result = client.post(
            "/api/v2/statements",
            json={"statement": "SELECT n FROM d.public.items ORDER BY n"},
        )
        assert result.json()["data"] == [["1"], ["4"]]
