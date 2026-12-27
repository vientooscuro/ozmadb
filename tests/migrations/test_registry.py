import os
import subprocess

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5099")
DATABASE_URL = os.environ.get(
    "OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb_worker_test:ozmadb_worker_test@localhost:55439/ozmadb_worker_test"
)
RESTART = os.environ.get("OZMADB_TEST_RESTART")

# Names, signatures and DDL which used to work, together with calls which prove that they still do.
LEGACY = [
    ("reg_named", "(p_user int)", "create function public.reg_named(p_user int) returns int language sql as 'select 1'"),
    ("reg_default", "()", "create function public.reg_default(a int) returns int language sql as 'select a + 2'"),
    ("reg_quoted", "()", "create function public.reg_quoted(a int) returns text language sql as 'select ''x'''"),
    ("reg_out", "(a int, out b int)", "create function public.reg_out(a int, out b int) language sql as 'select 3'"),
    ("reg_many", "(variadic int[])", "create function public.reg_many(variadic int[]) returns int language sql as 'select 4'"),
    ("reg_text", "see ((docs", "create function public.reg_text() returns int language sql as 'select 5'"),
    ("reg_proc", "(int)", "create procedure public.reg_proc(int) language sql as 'select 6'"),
    ("reg_agg", "(int)", "create aggregate public.reg_agg(int) (sfunc = int4pl, stype = int)"),
]


def transaction(api, *operations):
    return api.post("/transaction/", json={"operations": operations})


def registered(api, name, signature, ddl, enabled=True):
    query = "select id from public.schemas where name = 'public'"
    body = api.get("/views/anonymous/entries", params={"__query": query}).json()
    schema_id = body["result"]["rows"][0]["values"][0]["value"]
    return {
        "type": "insert",
        "entity": {"schema": "public", "name": "user_functions"},
        "fields": {"schema_id": schema_id, "name": name, "signature": signature, "ddl": ddl, "enabled": enabled},
    }


def cleanup(db):
    db.execute("delete from public.user_functions where name like 'reg\\_%'")
    found = db.execute("select oid::regprocedure from pg_proc where proname like 'reg\\_%'").fetchall()
    for (name,) in found:
        db.execute(f"drop routine {name}")


@pytest.fixture
def db():
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        cleanup(conn)
        yield conn
        cleanup(conn)


@pytest.fixture
def api():
    with httpx.Client(base_url=BASE_URL, timeout=120) as client:
        yield client


@pytest.mark.parametrize(
    "signature",
    [
        "(p_user int)",
        "(a int default 5)",
        "(int, out int)",
        "(variadic int[])",
        "int",
        "",
        "(int",
        "(int,)",
        "(int); drop table x",
        "(double int)",
    ],
)
def test_invalid_signature_is_rejected(api, db, signature):
    resp = transaction(api, registered(api, "reg_new", signature, "select 1", enabled=False))
    assert resp.status_code >= 400
    assert "reg_new" in resp.text


@pytest.mark.parametrize(
    "signature",
    [
        "()",
        " ( ) ",
        "(int, text)",
        "(numeric(10, 2), varchar(5)[])",
        "(double precision, character varying(3), timestamp(3) with time zone, TIME without time zone)",
        '(pg_catalog.int4, public."My type"[][3])',
        "(interval day to second, bit varying, тип)",
    ],
)
def test_valid_signature_is_accepted(api, db, signature):
    resp = transaction(api, registered(api, "reg_new", signature, "select 1", enabled=False))
    assert resp.status_code == 200, resp.text


def test_ddl_must_create_the_function(api, db):
    resp = transaction(api, registered(api, "reg_new", "()", "select 1"))
    assert resp.status_code >= 400
    assert "doesn't create it" in resp.text


@pytest.mark.skipif(not RESTART, reason="OZMADB_TEST_RESTART is not set")
def test_legacy_rows_do_not_stop_startup(api, db):
    def restart():
        subprocess.run(RESTART, shell=True, check=True, stdout=subprocess.DEVNULL)
        resp = api.get("/views/anonymous/entries", params={"__query": "select id from public.schemas"})
        assert resp.status_code == 200, resp.text
        return db.execute("select value from public.state where name = 'version'").fetchone()

    def functions():
        return db.execute(
            "select oid, oid::regprocedure::text from pg_proc where proname like 'reg\\_%' order by 1"
        ).fetchall()

    def register(name, signature, ddl):
        db.execute(
            "insert into public.user_functions (schema_id, name, signature, ddl)"
            " select id, %s, %s, %s from public.schemas where name = 'public'",
            (name, signature, ddl),
        )

    initial = restart()
    for name, signature, ddl in LEGACY:
        db.execute(ddl)
        register(name, signature, ddl)
    before = functions()
    assert len(before) == len(LEGACY)
    assert restart() == initial, "Nothing is missing, so the start must not migrate"
    assert functions() == before

    # Legacy rows must not block later migrations either.
    resp = transaction(api, registered(api, "reg_new", "()", "create or replace function public.reg_new() returns int language sql as 'select 7'"))
    assert resp.status_code == 200, resp.text
    assert db.execute("select reg_new(), reg_named(0), reg_default(0), reg_text()").fetchone() == (7, 1, 2, 5)

    # An overload with another body doesn't replace the registered function.
    db.execute("drop function reg_new()")
    db.execute("create function reg_new(text) returns int language sql as 'select 8'")
    restart()
    assert db.execute("select reg_new(), reg_new('')").fetchone() == (7, 8)


@pytest.mark.skipif(not RESTART, reason="OZMADB_TEST_RESTART is not set")
def test_startup_stops_when_ddl_does_not_create_the_function(api, db):
    db.execute(
        "insert into public.user_functions (schema_id, name, signature, ddl)"
        " select id, 'reg_broken', '()', 'select 1' from public.schemas where name = 'public'"
    )
    subprocess.run(RESTART, shell=True, check=True, stdout=subprocess.DEVNULL)
    params = {"__query": "select id from public.schemas"}
    assert api.get("/views/anonymous/entries", params=params).status_code == 500
    cleanup(db)
    assert api.get("/views/anonymous/entries", params=params).status_code == 200
