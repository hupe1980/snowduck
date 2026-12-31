"""Offline application-provided AI functions. No provider SDK required."""

import json

import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError

import snowduck


def test_ai_isolation(tmp_path):
    query = "SELECT AI_FILTER('row')"
    with snowduck.connect() as default:
        with pytest.raises(ProgrammingError):
            default.cursor().execute(query)
    callbacks = {"ai_filter": lambda value: True}
    with (
        snowduck.Connector(ai_functions=callbacks) as first,
        snowduck.connect(ai_functions={"AI_FILTER": lambda value: False}) as second,
    ):
        callbacks.clear()
        with first.connect() as a, first.connect() as b:
            assert a.cursor().execute(query).fetchone() == (True,)
            assert second.cursor().execute(query).fetchone() == (False,)
            assert b.cursor().execute(query).fetchone() == (True,)
            with pytest.raises(ProgrammingError):
                b.cursor().execute("SELECT AI_COMPLETE('model','text')")
    store = tmp_path / "store.duckdb"
    bad = {"AI_FILTER": bool}
    with pytest.raises(ValueError, match="memory"):
        snowduck.connect(db_file=str(store), ai_functions=bad)
    assert not store.exists()
    store.write_bytes(b"untouched")
    with (
        pytest.raises(ValueError, match="memory"),
        snowduck.patch_snowflake(str(store), reset=True, ai_functions=bad),
    ):
        pass
    assert store.read_bytes() == b"untouched"


def test_ai_invocations():
    calls = []

    def answer(value):
        calls.append(value)
        if value == "fail":
            raise RuntimeError("private-marker")
        return value == "ok"

    with snowduck.connect(ai_functions={"AI_FILTER": answer}) as conn:
        cur = conn.cursor()
        cur.describe("SELECT AI_FILTER('describe')")
        cur.execute("SELECT AI_FILTER('no') WHERE FALSE")
        assert cur.execute("SELECT AI_FILTER(NULL)").fetchone() == (None,)
        assert calls == []
        assert cur.execute(
            "SELECT item FROM (VALUES ('ok'),('bad'),(NULL)) t(item) WHERE AI_FILTER(item)"
        ).fetchall() == [("ok",)]
        assert sorted(calls) == ["bad", "ok"]
        with pytest.raises(ProgrammingError, match="AI_FILTER") as err:
            cur.execute("SELECT AI_FILTER('fail')")
        assert "private-marker" not in str(err.value)
        assert calls.count("fail") == 1
        assert cur.execute("SELECT AI_FILTER('ok')").fetchone() == (True,)


def test_all_ai_families():
    refs = []

    def read(file):
        refs.append(file)
        return {"content": "hi", "metadata": {"pageCount": 1}}

    funcs = {
        "AI_COMPLETE": lambda model, message: model + "/" + message,
        "AI_FILTER": lambda predicate: predicate == "yes",
        "AI_CLASSIFY": lambda text, labels: {"labels": labels[:1]},
        "AI_EXTRACT": lambda text, fields: {"response": {fields[0]: text}},
        "AI_EMBED": lambda model, text: [0.25, 0.75],
        "AI_MULTI_EMBED": lambda model, text: {"value": [{"embedding": [1, 2]}]},
        "AI_SIMILARITY": lambda a, b: 0.75,
        "AI_REDACT": lambda text: "[name]",
        "AI_SENTIMENT": lambda text: {
            "categories": [{"name": "overall", "sentiment": "positive"}]
        },
        "AI_TRANSLATE": lambda text, source, target: "Hallo",
        "AI_TRANSCRIBE": lambda file: {"text": "words"},
        "AI_PARSE_DOCUMENT": read,
    }
    with snowduck.connect(ai_functions=funcs) as conn:
        c = conn.cursor()
        c.execute(
            """SELECT AI_COMPLETE(?,?), AI_FILTER('yes'), AI_EMBED('model','x'),
                    AI_SIMILARITY('x','y'), AI_REDACT('name'), AI_TRANSLATE('hello','','de')""",
            ("model", "here's ?"),
        )
        assert c.fetchone() == (
            "model/here's ?",
            True,
            [0.25, 0.75],
            0.75,
            "[name]",
            "Hallo",
        )
        c.execute("""SELECT AI_CLASSIFY('a',['cat','dog']), AI_EXTRACT('Alice',['name']),
                    AI_MULTI_EMBED('model','a'), AI_SENTIMENT('yes')""")
        assert [x["type"] for x in c.rowtype] == ["object"] * 4
        assert list(map(json.loads, c.fetchone())) == [
            {"labels": ["cat"]},
            {"response": {"name": "Alice"}},
            {"value": [{"embedding": [1, 2]}]},
            {"categories": [{"name": "overall", "sentiment": "positive"}]},
        ]
        c.execute("""SELECT AI_PARSE_DOCUMENT(TO_FILE('@sandbox','missing.pdf')),
                            AI_TRANSCRIBE(TO_FILE('@sandbox','missing.wav'))""")
        assert [x["type"] for x in c.rowtype] == ["text", "text"]
        assert [json.loads(v) for v in c.fetchone()] == [
            {"content": "hi", "metadata": {"pageCount": 1}},
            {"text": "words"},
        ]
        assert refs == [{"stage": "@sandbox", "path": "missing.pdf"}]


def test_ai_output_is_data():
    values = iter(["'; DROP TABLE orders; --", "second"])
    with (
        snowduck.patch_snowflake(ai_functions={"ai_note": lambda val: next(values)}),
        snowflake.connector.connect() as conn,
    ):
        c = conn.cursor()
        c.execute("CREATE TABLE orders(i INTEGER)")
        assert c.execute("SELECT AI_NOTE(1)").fetchone() == (
            "'; DROP TABLE orders; --",
        )
        assert c.execute("SELECT AI_NOTE(1)").fetchone() == ("second",)
        assert c.execute("SELECT * FROM orders").fetchall() == []


@pytest.mark.parametrize(
    "expr, bad",
    [
        ("AI_FILTER('a')", "false"),
        ("AI_EMBED('model','text')", [float("nan")]),
        ("AI_SIMILARITY('a','b')", 2),
        ("AI_CLASSIFY('a',['x','y'])", "xyz"),
        ("AI_COMPLETE('m','text')", {"secret": 1}),
    ],
)
def test_bad_ai_result(expr, bad):
    name = expr.split("(")[0]
    with snowduck.connect(ai_functions={name: lambda *args: bad}) as conn:
        with pytest.raises(ProgrammingError, match=name):
            conn.cursor().execute(f"SELECT {expr}")


@pytest.mark.parametrize(
    "registry",
    [
        {"lower": str},
        {"AI_X; SELECT": str},
        {"AI_EMPTY": None},
        {"ai_x": str, "AI_X": str},
    ],
)
def test_registration_errors(registry):
    with pytest.raises(ValueError):
        snowduck.connect(ai_functions=registry)


def test_ai_missing_optional_dependency(monkeypatch):
    monkeypatch.setattr("snowduck.ai.find_spec", lambda name: None)
    with pytest.raises(ImportError, match="snowduck.*ai"):
        snowduck.connect(ai_functions={"AI_FILTER": bool})
    with snowduck.connect() as conn:
        assert conn.cursor().execute("SELECT 1").fetchone() == (1,)


def test_named_completion():
    calls = []

    def answer(*args):
        calls.append(args)
        return args[1]

    with snowduck.connect(
        database="DB", schema="PUBLIC", ai_functions={"AI_COMPLETE": answer}
    ) as db:
        cur = db.cursor()
        sql = "SELECT ?, AI_COMPLETE(PROMPT => concat(?,?), model => ?), ?"
        assert cur.execute(sql, (1, "a?", "b", "brief", 2)).fetchone() == (1, "a?b", 2)
        assert calls == [("brief", "a?b")]
        cur.execute(
            """SELECT AI_COMPLETE(model_parameters => {'max_tokens': ?, 'temperature': 0},
                                     prompt => ?, model => ?)""",
            (8, "abc", "local"),
        )
        assert cur.fetchone() == ("abc",)
        model, prompt, options = calls[-1]
        assert (model, prompt) == ("local", "abc")
        assert json.loads(options) == {"max_tokens": 8, "temperature": 0}
        cur.describe("SELECT AI_COMPLETE(model=>'x',prompt=>'p')")
        assert cur.execute(
            "SELECT AI_COMPLETE(prompt => NULL, model => 'x')"
        ).fetchone() == (None,)
        assert len(calls) == 2


def test_reject_ai_arguments():
    calls = []

    def answer(*args):
        calls.append(args)
        return "ok"

    with snowduck.connect(
        ai_functions={"AI_COMPLETE": answer, "AI_CLASSIFY": answer}
    ) as db:
        cur = db.cursor()
        for args in [
            "prompt=>'a',wrong=>'b'",
            "model=>'a',MODEL=>'b'",
            "model=>'a'",
            "'a',prompt=>'b'",
            "model=>'a',prompt=>'b',show_details=>TRUE",
            "model=>'a',prompt=>'b',model_parameters=>123",
            "'a','b',[1,2]",
            "123,'x'",
        ]:
            with pytest.raises(ProgrammingError):
                cur.execute(f"SELECT AI_COMPLETE({args})")
            assert calls == []
        with pytest.raises(ProgrammingError):
            cur.execute("SELECT AI_CLASSIFY(categories=>['a','b'],input=>'a')")
        assert calls == []
        assert cur.execute("SELECT AI_COMPLETE('x','p')").fetchone() == ("ok",)
        assert calls == [("x", "p")]
