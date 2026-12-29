import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import psycopg
import pytest
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5099")
DATABASE_URL = os.environ.get(
    "OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb_worker_test:ozmadb_worker_test@localhost:55439/ozmadb_worker_test"
)
SCHEMA = "rtt_" + uuid4().hex[:12]
STUDENTS = f"{SCHEMA}.students"


def check(resp):
    assert resp.status_code == 200, f"{resp.status_code} {resp.text}"
    return resp.json()


def tx(api, *ops):
    return check(api.post("/transaction/", json={"operations": ops}))["results"]


def insert(table, schema=SCHEMA, **fields):
    return {"type": "insert", "entity": {"schema": schema, "name": table}, "fields": fields}


def update(table, key, **fields):
    return {"type": "update", "entity": {"schema": SCHEMA, "name": table}, "id": key, "fields": fields}


def entries(api, query):
    return check(api.post("/views/anonymous/entries", json={"query": query, "realtimeRows": True}))


def open_socket(api):
    ticket = check(api.post("/views/realtime-ticket"))["ticket"]
    ws = connect(BASE_URL.replace("http:", "ws:") + "/views/realtime", close_timeout=1)
    ws.send(ticket)
    return ws


def subscribe(ws, *views):
    """Topics are replied at once, so every later frame is caused by a later change."""
    topics = {t for v in views for t in v["realtime"]["topics"]}
    ws.send(json.dumps({"topics": list(topics), "cursors": [v["realtime"]["cursor"] for v in views]}))
    return receive(ws)


def receive(ws):
    return json.loads(ws.recv(timeout=10))


def receive_refreshes(ws, count):
    frames = {}
    while len(frames) < count:
        frame = receive(ws)
        if "fallback" in frame:
            frames[frame["fallback"]] = None
        elif "patch" in frame:
            frames[frame["cursor"]] = frame["patch"]
    return frames


@pytest.fixture(scope="module")
def api():
    with httpx.Client(base_url=BASE_URL, timeout=60) as client:
        yield client


@pytest.fixture(scope="module")
def students(api):
    schema_id = tx(api, insert("schemas", "public", name=SCHEMA))[0]["id"]
    try:
        entity_id = tx(api, insert("entities", "public", name="students", schema_id=schema_id))[0]["id"]
        tx(
            api,
            insert("column_fields", "public", entity_id=entity_id, name="name", type="string"),
            insert("column_fields", "public", entity_id=entity_id, name="score", type="int", default="1"),
            insert(
                "unique_constraints",
                "public",
                entity_id=entity_id,
                name="by_name",
                columns=["name"],
                is_alternate_key=True,
            ),
        )
        tx(
            api,
            {
                "type": "update",
                "entity": {"schema": "public", "name": "entities"},
                "id": entity_id,
                "fields": {"save_restore_key": "by_name"},
            },
        )
        yield [row["id"] for row in tx(api, insert("students", name="a"), insert("students", name="b"))]
    finally:
        tx(api, {"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": schema_id})


@pytest.mark.skipif(os.getenv("OZMADB_TEST_RECONCILE") != "1", reason="requires ReconcileSeconds=2")
def test_external_sql_requests_http_recheck(api, students):
    a, _ = students
    query = f"select id, score from {STUDENTS} order by id"
    view = entries(api, query)
    source = view["realtime"]
    with psycopg.connect(DATABASE_URL, autocommit=True) as db, open_socket(api) as ws:
        assert subscribe(ws, view)["topics"] == source["topics"]
        db.execute(f"update {STUDENTS} set score = 541 where id = %s", (a,))
        # Topic-only and cursor clients both get a signal. Only one fallback per
        # cursor is sent until the client has installed another snapshot.
        expired = dict.fromkeys(source["topics"], -1)
        assert receive(ws)["topics"] == expired
        assert receive(ws) == {"fallback": source["cursor"]}
        assert receive(ws)["topics"] == expired
        assert receive(ws)["topics"] == expired
        fresh = entries(api, query)
        assert fresh["realtime"]["topics"] == source["topics"]
        assert fresh["result"]["rows"][0]["values"][1]["value"] == 541


def test_custom_entities_restore_refreshes_views(api, students):
    dump = check(api.get("/layouts", params={"schema": SCHEMA}, headers={"Accept": "application/json"}))["schemas"]
    rows = dump[SCHEMA]["customEntities"][SCHEMA]["students"]
    rows[0]["score"] = 77

    view = entries(api, f"select id, score from {STUDENTS} order by id")
    with open_socket(api) as ws:
        hello = subscribe(ws, view)
        check(api.put("/layouts", json=dump))
        [patch] = receive_refreshes(ws, 1).values()
        assert [row["row"]["values"][1]["value"] for row in patch["rows"]] == [77]
        # Otherwise clients would have been notified by a schema change.
        assert entries(api, f"select id from {STUDENTS}")["realtime"]["schema"] == hello["schema"]


def test_failed_refresh_only_falls_back_its_own_cursor(api, students):
    a, _ = students
    tx(api, update("students", a, score=5))
    good = [
        entries(api, f"select id, name, score, {i} as n from {STUDENTS} order by id") for i in range(4)
    ]
    bad = entries(api, f"select id, 100 / score as share from {STUDENTS} order by id")
    with open_socket(api) as ws:
        subscribe(ws, bad, *good)
        tx(api, update("students", a, score=0))
        frames = receive_refreshes(ws, 5)
        assert frames.pop(bad["realtime"]["cursor"]) is None
        assert set(frames) == {v["realtime"]["cursor"] for v in good}
        assert all(patch and len(patch["rows"]) == 1 for patch in frames.values())

        tx(api, update("students", a, score=5))
        again = entries(api, f"select id, name from {STUDENTS} order by id")
        subscribe(ws, again)
        tx(api, update("students", a, name="still alive"))
        assert receive_refreshes(ws, 1)[again["realtime"]["cursor"]]


def test_unexpected_refresh_error_keeps_the_socket(api, students):
    a, _ = students
    broken = entries(api, f"select id, name, score from {STUDENTS} order by id")
    good = entries(api, f"select id, score from {STUDENTS} order by id")
    with psycopg.connect(DATABASE_URL, autocommit=True) as db, open_socket(api) as ws:
        subscribe(ws, broken, good)
        db.execute(f"alter table {STUDENTS} rename column name to hidden")
        try:
            tx(api, update("students", a, score=31))
            frames = receive_refreshes(ws, 2)
        finally:
            db.execute(f"alter table {STUDENTS} rename column hidden to name")
        assert frames[broken["realtime"]["cursor"]] is None
        assert frames[good["realtime"]["cursor"]]


def test_stale_cursors_share_one_context(api, students):
    a, _ = students
    views = [
        entries(api, f"select id, name, $$transaction_time as at, {i} as n from {STUDENTS} order by id")
        for i in range(5)
    ]
    with open_socket(api) as ws:
        subscribe(ws, *views)
        tx(api, update("students", a, name="batched"))
        patches = receive_refreshes(ws, 5).values()
        times = {row["row"]["values"][2]["value"] for patch in patches for row in patch["rows"]}
        assert len(times) == 1


def test_unknown_cursor_falls_back(api, students):
    with open_socket(api) as ws:
        cursor = "0" * 32
        ws.send(json.dumps({"topics": [], "cursors": [cursor]}))
        assert receive_refreshes(ws, 1) == {cursor: None}


@pytest.mark.parametrize("message", ["not json", '{"topics":[1],"cursors":null}', "[[]]", b"binary", "x" * 80000])
def test_invalid_subscription_gets_close_frame(api, message):
    with open_socket(api) as ws:
        ws.send(message)
        with pytest.raises(ConnectionClosed):
            ws.recv(timeout=10)
        assert ws.close_code == 1008


def test_invalid_ticket_gets_close_frame():
    with connect(BASE_URL.replace("http:", "ws:") + "/views/realtime", close_timeout=1) as ws:
        ws.send("0" * 32)
        with pytest.raises(ConnectionClosed):
            ws.recv(timeout=10)
        assert ws.close_code == 1008


def test_client_close_is_answered(api):
    ws = open_socket(api)
    ws.send("[]")
    receive(ws)
    ws.close()
    assert ws.close_code == 1000


def test_full_ticket_store_is_an_error(api):
    def issue(_):
        return api.post("/views/realtime-ticket")

    with ThreadPoolExecutor(8) as pool:
        responses = list(pool.map(issue, range(1100)))

    refused = [r for r in responses if r.status_code != 200]
    assert refused and {r.status_code for r in refused} == {429}
    assert refused[0].json()["error"] == "rateExceeded"

    # Using a ticket or its expiration makes room again.
    issued = next(r.json()["ticket"] for r in reversed(responses) if r.status_code == 200)
    with connect(BASE_URL.replace("http:", "ws:") + "/views/realtime", close_timeout=1) as ws:
        ws.send(issued)
        ws.send("[]")
        receive(ws)
        check(issue(None))
    time.sleep(31)
    for i in range(100):
        check(issue(i))
