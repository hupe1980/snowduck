import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError

import snowduck


def mode(cur):
    return cur.execute("SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION").fetchone()[1]


def test_pending_writes():
    with (
        snowduck.Connector() as engine,
        engine.connect(autocommit=False) as a,
        engine.connect() as b,
    ):
        x, y = a.cursor(), b.cursor()
        x.execute("CREATE TABLE tx(n INTEGER PRIMARY KEY)")
        assert mode(x) == "false" and mode(y) == "true"
        assert x.execute("SELECT CURRENT_TRANSACTION()").fetchone() == (None,)
        x.execute("INSERT INTO tx VALUES (1)")
        assert a.cursor().execute("SELECT * FROM tx").fetchall() == [(1,)]
        assert x.execute("SELECT CURRENT_TRANSACTION()").fetchone()[0] is not None
        assert y.execute("SELECT * FROM tx").fetchall() == []
        a.rollback()
        assert y.execute("SELECT * FROM tx").fetchall() == []
        x.execute("INSERT INTO tx VALUES (2)")
        a.commit()
        assert y.execute("SELECT * FROM tx").fetchall() == [(2,)]
        for sql in (
            "UPDATE tx SET n=3",
            "DELETE FROM tx",
            "TRUNCATE TABLE tx",
            "INSERT OVERWRITE INTO tx VALUES(4)",
            "MERGE INTO tx USING (SELECT 2 AS n) s ON tx.n=s.n WHEN MATCHED THEN DELETE",
        ):
            x.execute(sql)
            assert a.in_transaction
            assert y.execute("SELECT * FROM tx").fetchall() == [(2,)]
            a.rollback()
            assert x.execute("SELECT * FROM tx").fetchall() == [(2,)]


def test_transaction_failure():
    with snowduck.connect(autocommit=False) as conn:
        c = conn.cursor()
        c.execute("CREATE TABLE tx(n INT PRIMARY KEY)")
        c.execute("INSERT INTO tx VALUES(1)")
        with pytest.raises(ProgrammingError):
            c.execute("INSERT INTO tx VALUES(2),(1)")
        with pytest.raises(ProgrammingError, match="ROLLBACK"):
            conn.commit()
        conn.rollback()
        assert c.execute("SELECT * FROM tx").fetchall() == []
        c.execute("INSERT INTO tx VALUES(3)")
        with pytest.raises(ProgrammingError):
            c.execute("SELECT missing FROM tx")
        conn.commit()
        assert c.execute("SELECT * FROM tx").fetchall() == [(3,)]


def test_mode_switch():
    with (
        snowduck.Connector() as engine,
        engine.connect() as db,
        engine.connect() as reader,
    ):
        c = db.cursor()
        c.execute("CREATE TABLE tx(n INT)")
        db.autocommit(False)
        c.execute("INSERT INTO tx VALUES(1)")
        for sql in ["AUTOCOMMIT='invalid'", "AUTOCOMMIT=TRUE, WEEK_START=8"]:
            with pytest.raises(ProgrammingError):
                c.execute(f"ALTER SESSION SET {sql}")
            assert mode(c) == "false"
            assert reader.cursor().execute("SELECT * FROM tx").fetchall() == []
        c.execute("ALTER SESSION SET AUTOCOMMIT=FALSE")
        assert reader.cursor().execute("SELECT * FROM tx").fetchall() == [(1,)]
        c.execute("ALTER SESSION UNSET AUTOCOMMIT")
        assert mode(c) == "true"
        c.execute("BEGIN")
        c.execute("INSERT INTO tx VALUES(2)")
        before = db.transaction_id
        c.execute("BEGIN")
        assert db.transaction_id == before
        db.rollback()
        assert c.execute("SELECT * FROM tx").fetchall() == [(1,)]


def test_manual_exit():
    with snowduck.Connector() as engine, engine.connect() as read:
        c = read.cursor()
        c.execute("CREATE TABLE tx(n INT)")
        with engine.connect(autocommit=False) as ok:
            ok.cursor().execute("INSERT INTO tx VALUES (1)")
        with pytest.raises(RuntimeError), engine.connect(autocommit=False) as err:
            err.cursor().execute("INSERT INTO tx VALUES (2)")
            raise RuntimeError()
        raw = engine.connect(session_parameters={"AUTOCOMMIT": False})
        raw.cursor().execute("INSERT INTO tx VALUES (3)")
        raw.close()
        assert c.execute("SELECT * FROM tx").fetchall() == [(1,)]


def test_driver_mode(server):
    def driver(**options):
        return snowflake.connector.connect(**server, network_timeout=10, **options)

    with driver() as read:
        c = read.cursor()
        c.execute("CREATE OR REPLACE TABLE tx_driver(n INT)")
        with driver(autocommit=False) as writer:
            w = writer.cursor()
            assert mode(w) == "false"
            w.execute("INSERT INTO tx_driver VALUES (1)")
            assert c.execute("SELECT * FROM tx_driver").fetchall() == []
            writer.rollback()
            w.execute("INSERT INTO tx_driver VALUES (2)")
        with pytest.raises(RuntimeError), driver() as writer:
            writer.autocommit(False)
            assert mode(writer.cursor()) == "false"
            writer.cursor().execute("INSERT INTO tx_driver VALUES (3)")
            raise RuntimeError()
        assert c.execute("SELECT * FROM tx_driver").fetchall() == [(2,)]


def test_parameter_group():
    from starlette.testclient import TestClient

    from snowduck.server import create_app

    with TestClient(create_app()) as client:
        auth = client.post(
            "/session/v1/login-request",
            json={"data": {"SESSION_PARAMETERS": {"AUTOCOMMIT": False}}},
        ).json()
        token = auth["data"]["token"]
        headers = {"Authorization": f'Snowflake Token="{token}"'}

        def execute(sql):
            return client.post(
                "/queries/v1/query-request",
                headers=headers,
                json={"sqlText": sql, "queryResultFormat": "json"},
            ).json()

        def apply(**kwargs):
            return client.post(
                "/session/parameters",
                headers=headers,
                json={
                    "parameters": [{"name": k, "value": v} for k, v in kwargs.items()]
                },
            ).json()["success"]

        assert execute("CREATE TABLE example(n INT)")["success"]
        assert execute("INSERT INTO example VALUES(1)")["success"]
        assert not apply(AUTOCOMMIT=True, WEEK_START=8)
        assert not apply(AUTOCOMMIT=True, TIMEZONE="Not/AZone")
        assert execute("ROLLBACK")["success"]
        assert execute("SELECT * FROM example")["data"]["rowset"] == []
        assert apply(AUTOCOMMIT=True, WEEK_START=7)
        assert (
            execute("SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION")["data"]["rowset"][
                0
            ][1]
            == "true"
        )
