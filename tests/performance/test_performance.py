import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5099")
REPLICA_URL = os.environ.get("OZMADB_TEST_REPLICA_URL")
DATABASE_URL = os.environ.get("OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb_worker_test:ozmadb_worker_test@localhost:55439/ozmadb_worker_test")
SCHEMA = "performance_test"
ITEMS = 7


def check(resp):
    assert resp.status_code == 200, f"{resp.status_code} {resp.text}"
    return resp.json()


def entries(client, query, **body):
    return check(client.post("/views/anonymous/entries", json={"query": query, **body}))


def rows(client, query):
    return [[v["value"] for v in row["values"]] for row in entries(client, query)["result"]["rows"]]


def insert_op(schema, name, /, **fields):
    return {"type": "insert", "entity": {"schema": schema, "name": name}, "fields": fields}


def transaction(client, *operations):
    return check(client.post("/transaction/", json={"operations": list(operations)}))["results"]


def insert(client, schema, name, /, **fields):
    return transaction(client, insert_op(schema, name, **fields))[0]["id"]


def add_entity(client, name, /, **columns):
    schema_id = rows(client, f"select id from public.schemas where name = '{SCHEMA}'")[0][0]
    id = insert(client, "public", "entities", schema_id=schema_id, name=name)
    for column, type in columns.items():
        insert(client, "public", "column_fields", entity_id=id, name=column, type=type, is_nullable=True)
    return id


def domain(client, entity, field, **body):
    resp = check(client.post(f"/domains/{SCHEMA}/{entity}/{field}/entries", json=body))
    return sorted(v["value"] for v in resp["values"])


@pytest.fixture(scope="module")
def client():
    client = httpx.Client(base_url=BASE_URL, timeout=60)
    for (id,) in rows(client, f"select id from public.schemas where name = '{SCHEMA}'"):
        op = {"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": id}
        transaction(client, op)

    insert(client, "public", "schemas", name=SCHEMA)
    add_entity(client, "items", name="string")
    transaction(client, *(insert_op(SCHEMA, "items", name=f"item {i}") for i in range(ITEMS)))
    yield client
    client.close()


def terminate_backends():
    with psycopg.connect(DATABASE_URL) as conn:
        return conn.execute(
            "select count(pg_terminate_backend(pid)) from pg_stat_activity"
            " where datname = current_database() and usename = current_user and pid <> pg_backend_pid()"
        ).fetchone()[0]


# The first delay lands inside the default version check interval, the second one outside of it.
@pytest.mark.parametrize("delay", [0, 1])
def test_terminated_connections_are_replaced(client, delay):
    def request(_):
        return client.post("/views/anonymous/entries", json={"query": f"select name from {SCHEMA}.items"}).status_code

    with ThreadPoolExecutor(16) as pool:
        for _ in range(10):
            assert set(pool.map(request, range(64))) == {200}
            assert terminate_backends() > 1
            time.sleep(delay)
            assert set(pool.map(request, range(64))) == {200}


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("request_lines_number()", (ITEMS, None)),
        ("to_char(request_lines_number(), '999')", (f"{ITEMS:4}", None)),
        ("request_lines_number() is not null", (True, False)),
        ("request_lines_number() + 1", (ITEMS + 1, None)),
    ],
)
def test_deferred_count(client, expression, expected):
    query = f"select @total = {expression}, name from {SCHEMA}.items order by name"
    chunk = {"limit": 3}
    counted = entries(client, query, chunk=chunk)["result"]
    deferred = entries(client, query, chunk=chunk, deferRequestLinesNumber=True)["result"]
    assert (counted["attributes"]["total"], deferred["attributes"]["total"]) == expected
    assert counted["rows"] == deferred["rows"]
    assert len(counted["rows"]) == 3


def test_anonymous_view_cache_metric(client):
    def counts():
        text = client.get("/metrics").text
        return {
            result: float(value)
            for result, value in re.findall(r'^ozmadb_anonymous_view_cache_total{result="(\w+)"} (\S+)', text, re.M)
        }

    query = f"select name, '{time.time_ns()}' as marker from {SCHEMA}.items"
    before = counts()
    entries(client, query)
    entries(client, query)
    after = counts()
    # Other clients of the same instance may add to the counters.
    assert after["miss"] >= before.get("miss", 0) + 1
    assert after["hit"] >= before.get("hit", 0) + 1


def test_array_of_references_domain(client):
    tags = [t["id"] for t in transaction(client, *(insert_op(SCHEMA, "items", name=f"tag {i}") for i in range(2)))]
    id = add_entity(
        client,
        "tagged",
        main_tag=f"reference({SCHEMA}.items)",
        tags=f"array(reference({SCHEMA}.items))",
    )
    insert(client, "public", "check_constraints", entity_id=id, name="main_in_tags", expression="main_tag = any (tags)")
    row_id = insert(client, SCHEMA, "tagged", main_tag=tags[0], tags=tags)

    everything = sorted(id for (id,) in rows(client, f"select id from {SCHEMA}.items"))
    assert domain(client, "tagged", "tags") == everything
    assert domain(client, "tagged", "tags", rowId=row_id) == everything
    assert domain(client, "tagged", "main_tag", rowId=row_id) == tags


def test_array_of_references_is_not_save_restored(client):
    schema_ref = "reference(public.schemas)"
    id = add_entity(client, "saved", owner_id=schema_ref, name="string")
    for (field_id,) in rows(client, f"select id from public.column_fields where entity_id = {id}"):
        op = {"type": "update", "entity": {"schema": "public", "name": "column_fields"}, "id": field_id}
        transaction(client, {**op, "fields": {"is_nullable": False}})
    transaction(
        client,
        insert_op(
            "public", "unique_constraints", entity_id=id, name="key", columns=["owner_id", "name"], is_alternate_key=True
        ),
        {
            "type": "update",
            "entity": {"schema": "public", "name": "entities"},
            "id": id,
            "fields": {"save_restore_key": "key"},
        },
    )

    op = insert_op(
        "public", "column_fields", entity_id=id, name="refs", type=f"array({schema_ref})", is_nullable=True
    )
    resp = client.post("/transaction/", json={"operations": [op]})
    assert resp.status_code != 200
    assert "save-restored" in resp.text

    # Arrays of plain values are saved as they are.
    insert(client, "public", "column_fields", entity_id=id, name="labels", type="array(string)", is_nullable=True)


@pytest.mark.skipif(REPLICA_URL is None, reason="OZMADB_TEST_REPLICA_URL is not set")
def test_migration_with_stale_state(client):
    """The replica must not plan DDL from a state it has not re-checked."""
    with httpx.Client(base_url=REPLICA_URL, timeout=60) as replica:
        id = add_entity(client, "migrated")
        for i in range(3):
            rows(replica, "select id from public.schemas")
            insert(client, "public", "column_fields", entity_id=id, name=f"main_{i}", type="int", is_nullable=True)
            insert(replica, "public", "column_fields", entity_id=id, name=f"replica_{i}", type="int", is_nullable=True)

        names = [f"{side}_{i}" for i in range(3) for side in ("main", "replica")]
        assert rows(client, f"select {', '.join(names)} from {SCHEMA}.migrated") == []
        assert rows(replica, f"select {', '.join(names)} from {SCHEMA}.migrated") == []
