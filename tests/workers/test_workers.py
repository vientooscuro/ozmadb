import gzip
import os
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5099")
DATABASE_URL = os.environ.get("OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb_worker_test:ozmadb_worker_test@localhost:55439/ozmadb_worker_test")
SCHEMA = "worker_test"

# Instances of dev/config.worker-test.json: one that never answers and one that belongs to another region.
CUSTOM_SERVER = "OZMADB_TEST_URL" in os.environ
SLOW_PORT = int(os.environ.get("OZMADB_TEST_SLOW_PORT", 0 if CUSTOM_SERVER else 55441))
FOREIGN_PORT = int(os.environ.get("OZMADB_TEST_FOREIGN_PORT", 0 if CUSTOM_SERVER else 55442))


def check(resp):
    assert resp.status_code == 200, f"{resp.status_code} {resp.text}"
    return resp.json()


def rows(client, query):
    body = check(client.get("/views/anonymous/entries", params={"__query": query}))
    return [[v["value"] for v in row["values"]] for row in body["result"]["rows"]]


def queue_rows(query):
    """Queue tables are not visible from OzmaQL."""
    with psycopg.connect(DATABASE_URL) as conn:
        return [list(row) for row in conn.execute(query).fetchall()]


def queue_execute(query):
    with psycopg.connect(DATABASE_URL) as conn:
        conn.execute(query)


def transaction(client, *operations):
    return check(client.post("/transaction/", json={"operations": list(operations)}))["results"]


def insert(client, schema, name, /, **fields):
    op = {"type": "insert", "entity": {"schema": schema, "name": name}, "fields": fields}
    return transaction(client, op)[0]["id"]


def update(client, name, id, /, **fields):
    transaction(client, {"type": "update", "entity": {"schema": SCHEMA, "name": name}, "id": id, "fields": fields})


def run_command(client, command):
    transaction(client, {"type": "command", "command": command, "arguments": {}})


def run_action(client, name, /, **args):
    return client.post(f"/actions/{SCHEMA}/{name}/run", json=args)


def wait_for(condition, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return
        time.sleep(0.1)
    raise AssertionError("Timed out")


def instant(minutes):
    return (datetime.now(timezone.utc) + timedelta(minutes=minutes)).isoformat()


@pytest.fixture(scope="module")
def receiver():
    requests = []
    huge_body = gzip.compress(b"0" * (64 * 1024 * 1024))

    class Handler(BaseHTTPRequestHandler):
        def handle_any(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
            requests.append((self.command, self.path, body))
            time.sleep(0.3)
            self.send_response(422 if self.path == "/invalid" else 500 if self.path.startswith("/fail") else 200)
            if self.path.startswith("/huge"):
                self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            bodies = {"/huge": huge_body, "/huge-outbox": huge_body, "/nul": b"a\0b"}
            try:
                self.wfile.write(bodies.get(self.path, b"{}"))
            except OSError:
                pass  # OzmaDB closes the connection when the body is too large.

        do_GET = do_POST = do_PUT = handle_any

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", requests
    server.shutdown()


@pytest.fixture(scope="module")
def client():
    client = httpx.Client(base_url=BASE_URL, timeout=60)
    for (id,) in rows(client, f"select id from public.schemas where name = '{SCHEMA}'"):
        op = {"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": id}
        transaction(client, op)

    schema_id = insert(client, "public", "schemas", name=SCHEMA)

    def entity(name, /, parent_id=None, **columns):
        id = insert(client, "public", "entities", schema_id=schema_id, name=name, parent_id=parent_id)
        for column, type in columns.items():
            insert(client, "public", "column_fields", entity_id=id, name=column, type=type, is_nullable=True)
        return id

    def action(name, body):
        function = "export default async function handler(args) {\n" + body + "\n}\n"
        insert(client, "public", "actions", schema_id=schema_id, name=name, function=function)

    events_id = entity("events", start_at="datetime", end_at="datetime", title="string")
    entity("log", field="string")
    entity("owners", name="string")
    tasks_id = entity("tasks", due="datetime", owner=f"reference({SCHEMA}.owners) on delete cascade")
    entity("sub_tasks", parent_id=tasks_id, note="string")
    entity("counter", value="int")
    secrets_id = entity("secrets", name="string", owner="string")

    insert(
        client,
        "public",
        "triggers",
        schema_id=schema_id,
        trigger_entity_id=events_id,
        name="on_time",
        time="AFTER",
        on_time_fields=["start_at", "end_at"],
        procedure=f"""export default async function handler(event) {{
    await OzmaDB.insertEntry({{ schema: '{SCHEMA}', name: 'log' }}, {{ field: JSON.stringify(event) }});
}}""",
    )

    insert(
        client,
        "public",
        "triggers",
        schema_id=schema_id,
        trigger_entity_id=tasks_id,
        name="on_due",
        time="AFTER",
        on_time_fields=["due"],
        on_time_offset_value=1,
        on_time_offset_unit="HOURS",
        procedure="export default async function handler(event) {}",
    )

    entity_ref = f"{{ schema: '{SCHEMA}', name: 'counter' }}"
    increment = f"""
    const rows = (await OzmaDB.getUserView({{ type: 'anonymous', query: 'select id, value from {SCHEMA}.counter' }})).result.rows;
    const [id, value] = rows[0].values.map(v => v.value);
    await OzmaDB.updateEntry({entity_ref}, id, {{ value: value + 1 }});
"""
    action("request_and_increment", "await OzmaDB.httpRequest({ method: args.method, url: args.url, retries: 0 });" + increment)
    action("enqueue", "await OzmaDB.enqueueHttpRequest({ url: args.url, body: args.body, maxRetries: args.maxRetries });")
    failing_id = entity("failing", start_at="datetime")
    insert(
        client,
        "public",
        "triggers",
        schema_id=schema_id,
        trigger_entity_id=failing_id,
        name="always_fails",
        time="AFTER",
        on_time_fields=["start_at"],
        procedure="export default async function handler(event) { throw new Error('Expected failure'); }",
    )

    action("request", "return await OzmaDB.httpRequest(args);")
    action("fail", "throw new Error('Expected failure');")
    # The request gives the test time to make a conflicting change.
    action(
        "conflicting_increment",
        f"""OzmaDB.writeEvent({{ marker: args.marker }});
    const rows = (await OzmaDB.getUserView({{ type: 'anonymous', query: 'select id, value from {SCHEMA}.counter' }})).result.rows;
    const [id, value] = rows[0].values.map(v => v.value);
    await OzmaDB.httpRequest({{ url: args.gate }});
    await OzmaDB.updateEntry({entity_ref}, id, {{ value: value + 1 }});""",
    )
    action(
        "enqueue_with_callback",
        f"""await OzmaDB.enqueueHttpRequest({{
        url: args.url, onResponse: {{ schema: '{SCHEMA}', name: args.callback, args: args.args }} }});""",
    )
    log_ref = f"{{ schema: '{SCHEMA}', name: 'log' }}"
    action(
        "insert_and_fail",
        f"await OzmaDB.insertEntry({log_ref}, {{ field: 'partial' }}); throw new Error('Expected failure');",
    )
    action(
        "insert_and_abort",
        f"""await OzmaDB.insertEntry({log_ref}, {{ field: 'partial' }});
    try {{ await OzmaDB.runCommand('update {SCHEMA}.counter set value = 1 / (value - value)'); }} catch (e) {{ }}""",
    )
    action("hang_in_loop", f"await OzmaDB.insertEntry({log_ref}, {{ field: 'partial' }}); for (;;) {{}}")
    action("hang_at_once", "for (;;) {}")
    action(
        "hang_after_error",
        """for (;;) { try { await OzmaDB.httpRequest({ url: args.url + '-loop' }); } catch (e) { for (;;) {} } }""",
    )
    action("finish_with_warning", "OzmaDB.finishWith('warning', null, 'Expected warning');")
    action("mute", "OzmaDB.muteEvents(); return { muted: true };")
    action("write_event_and_fail", "OzmaDB.writeEvent({ marker: args.marker }); throw new Error('Expected failure');")
    action("write_event", "OzmaDB.writeEvent({ marker: args.marker });")

    role_id = insert(client, "public", "roles", schema_id=schema_id, name="limited")
    role_entity_id = insert(
        client, "public", "role_entities", role_id=role_id, entity_id=secrets_id, select="owner = 'me'"
    )
    for field in ("name", "owner"):
        insert(
            client, "public", "role_column_fields", role_entity_id=role_entity_id, column_name=field, select="true"
        )

    def view(name, query):
        insert(client, "public", "user_views", schema_id=schema_id, name=name, query=query)

    view("restricted", f"select name from {SCHEMA}.secrets")
    view("superuser", f"select name from {SCHEMA}.secrets with superuser role")
    view(
        "mixed",
        f"select name, (select count(1) from {SCHEMA}.secrets with superuser role) as total from {SCHEMA}.secrets",
    )
    action(
        "read_view",
        f"""return await OzmaDB.pretendRole({{ schema: '{SCHEMA}', name: 'limited' }}, async () => {{
    const view = await OzmaDB.getUserView({{ type: 'named', ref: {{ schema: '{SCHEMA}', name: args.name }} }});
    return {{ rows: view.result.rows.map(row => row.values.map(v => v.value)) }};
}});""",
    )
    insert(client, SCHEMA, "secrets", name="mine", owner="me")
    insert(client, SCHEMA, "secrets", name="foreign", owner="other")

    yield client
    client.close()


def test_outbox_delivers_once_under_concurrent_enqueues(client, receiver):
    url, requests = receiver
    count = 12
    with ThreadPoolExecutor(6) as pool:
        for resp in pool.map(lambda i: run_action(client, "enqueue", url=f"{url}/once", body=str(i)), range(count)):
            check(resp)

    pending = "select id from public.outbox_messages where completed_at is null"
    wait_for(lambda: not queue_rows(pending), timeout=30)
    bodies = sorted(int(body) for _, path, body in requests if path == "/once")
    assert bodies == list(range(count))


def test_outbox_reports_failure_after_retries(client, receiver):
    url, requests = receiver
    check(run_action(client, "enqueue", url=f"{url}/fail", body="x", maxRetries=0))
    query = f"select last_status_code, attempts from public.outbox_messages where url = '{url}/fail' and completed_at is not null"
    wait_for(lambda: queue_rows(query))
    assert queue_rows(query) == [[500, 1]]
    assert len([r for r in requests if r[1] == "/fail"]) == 1


def test_updating_one_time_field_does_not_refire_another(client):
    count = f"select count(1) as c from {SCHEMA}.log"
    id = insert(client, SCHEMA, "events", start_at=instant(-5), end_at=instant(60))
    wait_for(lambda: rows(client, count) == [["1"]])

    update(client, "events", id, end_at=instant(120))
    update(client, "events", id, title="changed")
    # Longer than the maximum idle delay of the workers.
    time.sleep(6)
    assert rows(client, count) == [["1"]]

    tasks = f"select field_name from public.time_trigger_tasks where row_id = {id}"
    assert queue_rows(tasks) == [["end_at"]]

    update(client, "events", id, start_at=instant(-1))
    wait_for(lambda: rows(client, count) == [["2"]])

    transaction(client, {"type": "delete", "entity": {"schema": SCHEMA, "name": "events"}, "id": id})
    assert queue_rows(tasks) == []


def task_queue(kind="tasks"):
    """Row id, event entity and minutes left for every task."""
    table = {"tasks": "time_trigger_tasks", "fired": "time_trigger_fired_rows"}[kind]
    return queue_rows(
        f"select row_id, event_entity_name, round(extract(epoch from due_at - now()) / 60)::int"
        f" from public.{table} where root_entity_name = 'tasks' order by row_id"
    )


@pytest.fixture
def clean_tasks(client):
    run_command(client, f"delete from {SCHEMA}.tasks")
    assert task_queue() == []


def test_commands_schedule_time_triggers(client, clean_tasks):
    run_command(client, f"insert into {SCHEMA}.tasks (due) values ('{instant(180)}'::datetime), (null)")
    run_command(client, f"insert into {SCHEMA}.sub_tasks (due, note) values ('{instant(240)}'::datetime, 'a')")
    (first, second) = task_queue()
    assert first[1:] == ["tasks", 120]
    assert second[1:] == ["sub_tasks", 180]

    run_command(client, f"update {SCHEMA}.tasks set due = '{instant(360)}'::datetime where id = {first[0]}")
    assert task_queue() == [[first[0], "tasks", 300], second]

    # Other changes don't touch the queue.
    ids = queue_rows("select id from public.time_trigger_tasks order by id")
    run_command(client, f"update {SCHEMA}.sub_tasks set note = 'b'")
    assert queue_rows("select id from public.time_trigger_tasks order by id") == ids

    run_command(client, f"update {SCHEMA}.tasks set due = null where id = {first[0]}")
    assert task_queue() == [second]
    run_command(client, f"delete from {SCHEMA}.tasks")
    assert task_queue() == []


def test_cascade_deletes_remove_tasks(client, clean_tasks):
    owner = insert(client, SCHEMA, "owners", name="a")
    insert(client, SCHEMA, "tasks", owner=owner, due=instant(180))
    insert(client, SCHEMA, "sub_tasks", owner=owner, due=instant(-180))
    assert len(task_queue()) >= 1
    wait_for(lambda: len(task_queue("fired")) == 1)

    run_command(client, f"delete from {SCHEMA}.owners where id = {owner}")
    assert task_queue() == []
    assert task_queue("fired") == []


def test_same_value_does_not_refire(client, clean_tasks):
    due = instant(-180)
    id = insert(client, SCHEMA, "tasks", due=due)
    wait_for(lambda: len(task_queue("fired")) == 1)
    update(client, "tasks", id, due=due)
    assert task_queue() == []


def test_rolled_back_changes_are_not_scheduled(client, clean_tasks):
    failing = [
        {"type": "insert", "entity": {"schema": SCHEMA, "name": "tasks"}, "fields": {"due": instant(180)}},
        {"type": "insert", "entity": {"schema": SCHEMA, "name": "no_such_entity"}, "fields": {}},
    ]
    assert client.post("/transaction/", json={"operations": failing}).status_code != 200
    assert task_queue() == []


def change_trigger(client, id, **fields):
    entity = {"schema": "public", "name": "triggers"}
    transaction(client, {"type": "update", "entity": entity, "id": id, "fields": fields})


@pytest.fixture
def on_due(client):
    """Id of the trigger on tasks. Its settings are restored after the test."""
    ((id,),) = rows(client, "select id from public.triggers where name = 'on_due'")
    yield id
    change_trigger(client, id, name="on_due", on_time_fields=["due"], on_time_offset_value=1)


def test_changing_a_trigger_updates_the_queue(client, clean_tasks, on_due):
    future = insert(client, SCHEMA, "tasks", due=instant(300))
    # Fires at once because of the offset, although its time is still ahead.
    fired = insert(client, SCHEMA, "tasks", due=instant(30))
    wait_for(lambda: [row[0] for row in task_queue("fired")] == [fired])

    change_trigger(client, on_due, on_time_offset_value=2)
    assert task_queue() == [[future, "tasks", 180]]

    # Without the trigger nothing is scheduled. When it is back, only future rows are.
    change_trigger(client, on_due, on_time_fields=[])
    assert task_queue() == []
    insert(client, SCHEMA, "tasks", due=instant(-60))
    change_trigger(client, on_due, on_time_fields=["due"], on_time_offset_value=1)
    assert task_queue() == [[future, "tasks", 240]]

    # Without the offset the fired row is due in the future, but it must not run twice.
    change_trigger(client, on_due, on_time_fields=[])
    change_trigger(client, on_due, on_time_fields=["due"], on_time_offset_value=0)
    assert task_queue() == [[future, "tasks", 300]]


def test_renaming_a_trigger_moves_future_tasks(client, clean_tasks, on_due):
    future = insert(client, SCHEMA, "tasks", due=instant(300))
    insert(client, SCHEMA, "tasks", due=instant(-300))
    wait_for(lambda: len(task_queue("fired")) == 1)

    change_trigger(client, on_due, name="on_due_renamed")
    assert task_queue() == [[future, "tasks", 240]]
    names = "select distinct trigger_name from public.time_trigger_tasks where root_entity_name = 'tasks'"
    assert queue_rows(names) == [["on_due_renamed"]]
    assert task_queue("fired") == []


def test_several_triggers_on_one_field(client, clean_tasks, on_due):
    task = insert(client, SCHEMA, "tasks", due=instant(300))
    sub_task = insert(client, SCHEMA, "sub_tasks", due=instant(400))
    columns = ("schema_id", "trigger_entity_id", "time", "procedure")
    ((*values,),) = rows(client, f"select {', '.join(columns)} from public.triggers where id = {on_due}")
    fields = dict(zip(columns, values))
    second = insert(
        client, "public", "triggers", name="on_due_later", on_time_fields=["due"], on_time_offset_value=30, **fields
    )
    try:
        assert sorted(task_queue()) == [
            [task, "tasks", 240],
            [task, "tasks", 270],
            [sub_task, "sub_tasks", 340],
            [sub_task, "sub_tasks", 370],
        ]
        change_trigger(client, on_due, on_time_offset_value=2)
        assert sorted(task_queue())[:2] == [[task, "tasks", 180], [task, "tasks", 270]]
    finally:
        transaction(client, {"type": "delete", "entity": {"schema": "public", "name": "triggers"}, "id": second})
    assert sorted(task_queue()) == [[task, "tasks", 180], [sub_task, "sub_tasks", 280]]


def test_changing_a_trigger_does_not_sync_other_tables(client, clean_tasks, on_due):
    id = insert(client, SCHEMA, "events", start_at=instant(300))
    query = f"select field_name from public.time_trigger_tasks where event_entity_name = 'events' and row_id = {id}"
    assert queue_rows(query) == [["start_at"]]
    with psycopg.connect(DATABASE_URL) as conn:
        conn.execute(f"delete from public.time_trigger_tasks where event_entity_name = 'events' and row_id = {id}")

    change_trigger(client, on_due, on_time_offset_value=2)
    assert queue_rows(query) == []
    transaction(client, {"type": "delete", "entity": {"schema": SCHEMA, "name": "events"}, "id": id})


def test_truncate_clears_the_queue(client, clean_tasks):
    insert(client, SCHEMA, "tasks", due=instant(300))
    insert(client, SCHEMA, "sub_tasks", due=instant(-300))
    wait_for(lambda: len(task_queue("fired")) == 1)
    assert len(task_queue()) == 1

    with psycopg.connect(DATABASE_URL) as conn:
        conn.execute(f"truncate {SCHEMA}.tasks")
    assert task_queue() == []
    assert task_queue("fired") == []


def test_time_fields_of_system_entities_are_refused(client):
    ((schema_id,),) = rows(client, f"select id from public.schemas where name = '{SCHEMA}'")
    ((entity_id,),) = rows(
        client, "select id from public.entities where name = 'action_schedules' and schema_id=>name = 'public'"
    )
    fields = {
        "schema_id": schema_id,
        "trigger_entity_id": entity_id,
        "name": "on_schedule",
        "time": "AFTER",
        "on_time_fields": ["run_at"],
        "procedure": "export default async function handler(event) {}",
    }
    op = {"type": "insert", "entity": {"schema": "public", "name": "triggers"}, "fields": fields}
    resp = client.post("/transaction/", json={"operations": [op]})
    assert resp.status_code != 200
    assert "not supported for system entities" in resp.text

    # It can still be saved as broken, and does nothing then.
    trigger = insert(client, "public", "triggers", allow_broken=True, **fields)
    try:
        schedule = insert(
            client,
            "public",
            "action_schedules",
            schema_id=schema_id,
            name="never",
            action_name="mute",
            schedule_type="ONCE",
            run_at=instant(6000),
        )
        assert queue_rows("select id from public.time_trigger_tasks where root_entity_schema = 'public'") == []
        transaction(client, {"type": "delete", "entity": {"schema": "public", "name": "action_schedules"}, "id": schedule})
    finally:
        transaction(client, {"type": "delete", "entity": {"schema": "public", "name": "triggers"}, "id": trigger})


@pytest.mark.parametrize("method", ["GET", "POST"])
def test_conflicts_do_not_repeat_unsafe_requests(client, receiver, method):
    url, requests = receiver
    reset_counter(client)

    path = f"/conflict-{method}"
    count = 4
    with ThreadPoolExecutor(count) as pool:
        call = lambda _: run_action(client, "request_and_increment", url=url + path, method=method)
        codes = [resp.status_code for resp in pool.map(call, range(count))]

    sent = len([r for r in requests if r[1] == path])
    value = rows(client, f"select value from {SCHEMA}.counter")[0][0]
    assert value == codes.count(200)
    if method == "GET":
        assert codes == [200] * count
        assert sent > count
    else:
        assert 503 in codes
        assert sent == count


def reset_counter(client):
    for (id,) in rows(client, f"select id from {SCHEMA}.counter"):
        transaction(client, {"type": "delete", "entity": {"schema": SCHEMA, "name": "counter"}, "id": id})
    return insert(client, SCHEMA, "counter", value=0)


@pytest.mark.parametrize("method, retries, sent", [("POST", None, 1), ("PUT", None, 1), ("POST", 1, 2), ("GET", None, 3)])
def test_unsafe_requests_are_retried_only_on_demand(client, receiver, method, retries, sent):
    url, requests = receiver
    path = f"/fail-{method}-{retries}"
    args = {"url": url + path, "method": method}
    if retries is not None:
        args["retries"] = retries
    assert check(run_action(client, "request", **args))["result"]["status"] == 500
    assert len([r for r in requests if r[1] == path]) == sent


def test_huge_responses_are_rejected(client, receiver):
    url, requests = receiver
    resp = run_action(client, "request", url=f"{url}/huge")
    assert resp.status_code == 500
    assert "too large" in resp.text
    assert len([r for r in requests if r[1] == "/huge"]) == 1


@pytest.mark.parametrize("path", ["/huge-outbox", "/nul"])
def test_outbox_does_not_resend_because_of_the_response(client, receiver, path):
    url, requests = receiver
    check(run_action(client, "enqueue", url=url + path, body="x"))
    query = f"select last_status_code, attempts from public.outbox_messages where url = '{url}{path}' and completed_at is not null"
    wait_for(lambda: queue_rows(query))
    assert queue_rows(query) == [[200, 1]]
    assert len([r for r in requests if r[1] == path]) == 1


def callback_result(url):
    query = f"select callback_error from public.outbox_messages where url = '{url}' and callback_completed_at is not null"
    wait_for(lambda: queue_rows(query))
    return queue_rows(query)[0][0]


@pytest.mark.parametrize("callback", ["insert_and_fail", "insert_and_abort"])
def test_failed_callbacks_are_rolled_back(client, receiver, callback):
    url = f"{receiver[0]}/{callback}"
    reset_counter(client)
    check(run_action(client, "enqueue_with_callback", url=url, callback=callback))
    assert callback_result(url)
    assert rows(client, f"select count(1) as c from {SCHEMA}.log where field = 'partial'") == [["0"]]


@pytest.mark.skipif(not SLOW_PORT, reason="Needs callbackMaxRunTime from dev/config.worker-test.json")
@pytest.mark.parametrize("callback", ["hang_in_loop", "hang_at_once", "hang_after_error"])
def test_hanging_callbacks_are_cancelled(client, receiver, callback):
    url, requests = receiver
    check(run_action(client, "enqueue_with_callback", url=f"{url}/{callback}", callback=callback))
    assert "Cancelled after 00:00:03" in callback_result(f"{url}/{callback}")
    assert rows(client, f"select count(1) as c from {SCHEMA}.log where field = 'partial'") == [["0"]]

    # The queue goes on, and the request is not sent again.
    check(run_action(client, "enqueue", url=f"{url}/after-{callback}", body="x"))
    wait_for(lambda: any(r[1] == f"/after-{callback}" for r in requests))
    assert len([r for r in requests if r[1] == f"/{callback}"]) == 1
    # Runtimes are reused, so make sure that none of them is stuck or interrupted.
    for _ in range(20):
        check(run_action(client, "mute"))


def test_callbacks_are_retried_after_conflicts(client, receiver):
    url, requests = receiver
    id = reset_counter(client)
    gate = "/callback-gate"
    args = {"gate": url + gate, "marker": "callback"}
    check(run_action(client, "enqueue_with_callback", url=f"{url}/retry", callback="conflicting_increment", args=args))
    wait_for(lambda: any(r[1] == gate for r in requests))
    update(client, "counter", id, value=10)
    assert callback_result(f"{url}/retry") is None
    assert rows(client, f"select value from {SCHEMA}.counter") == [[11]]


def test_retried_requests_log_events_once(client, receiver):
    url, requests = receiver
    id = reset_counter(client)
    gate = "/event-gate"
    # Events outlive the test schema.
    marker = str(uuid.uuid4())
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(run_action, client, "conflicting_increment", gate=url + gate, marker=marker)
        wait_for(lambda: any(r[1] == gate for r in requests))
        update(client, "counter", id, value=10)
        check(future.result())
    assert len([r for r in requests if r[1] == gate]) == 2

    query = f"select id from public.events where type = 'writeEvent' and request::text like '%{marker}%'"
    wait_for(lambda: queue_rows(query))
    time.sleep(1)
    assert len(queue_rows(query)) == 1


def test_invalid_events_do_not_drop_others(client):
    marker = str(uuid.uuid4())
    # PostgreSQL can't store NUL characters in jsonb, so the event about the failure itself is lost.
    assert run_action(client, "write_event_and_fail", marker=marker, payload="\0").status_code == 500
    query = f"select id from public.events where type = 'writeEvent' and request::text like '%{marker}%'"
    wait_for(lambda: queue_rows(query))


def test_events_with_huge_requests_are_logged(client):
    assert run_action(client, "fail", payload='"' * 50000).status_code == 500
    query = "select request->>'truncated', length(request->>'value') from public.events where type = 'runAction' and request->>'truncated' is not null"
    wait_for(lambda: queue_rows(query))
    assert ["true", 16384] in queue_rows(query)


def test_time_triggers_stop_after_max_attempts(client):
    id = insert(client, SCHEMA, "failing", start_at=instant(-5))
    query = f"select attempts, last_error from public.time_trigger_tasks where root_entity_name = 'failing' and row_id = {id}"
    wait_for(lambda: queue_rows(query)[0][1])

    times = (f"select due_at, locked_until from public.time_trigger_tasks "
             f"where root_entity_name = 'failing' and row_id = {id}")
    ((due, retry),) = queue_rows(times)
    assert retry > due

    def make_due(extra=""):
        queue_execute(
            f"update public.time_trigger_tasks set locked_until = now() - interval '1 minute' {extra}"
            f" where root_entity_name = 'failing' and row_id = {id}"
        )

    make_due(", attempts = 99")
    wait_for(lambda: queue_rows(query)[0][0] == 100)
    time.sleep(1)
    make_due()
    time.sleep(6)
    ((attempts, error),) = queue_rows(query)
    assert attempts == 100
    assert queue_rows(times)[0][0] == due
    assert "Expected failure" in error

    # A new time starts from the beginning.
    update(client, "failing", id, start_at=instant(-3))
    wait_for(lambda: queue_rows(query)[0][0] == 1)
    transaction(client, {"type": "delete", "entity": {"schema": SCHEMA, "name": "failing"}, "id": id})
    assert queue_rows(query) == []


def test_cancel_after_claim(client):
    # A test-only AFTER trigger changes the event after RETURNING has captured the
    # claim, but before the worker can open the transaction that runs its script.
    event = insert(client, SCHEMA, "events", start_at=instant(300))
    count = f"select count(*) from {SCHEMA}.log"
    before = queue_rows(count)
    queue_execute(f"""
        create or replace function public.worker_test_cancel() returns trigger language plpgsql as $$
        begin
          update {SCHEMA}.events set start_at = null where id = new.row_id;
          return null;
        end $$;
        create trigger worker_test_cancel after update of locked_until on public.time_trigger_tasks
        for each row when (new.root_entity_name = 'events' and new.row_id = {event})
        execute function public.worker_test_cancel()
    """)
    try:
        # The second event is a barrier: the worker has finished handling the first one.
        with psycopg.connect(DATABASE_URL) as conn:
            conn.execute(f"update {SCHEMA}.events set start_at = now() where id = {event}")
            barrier = conn.execute(f"insert into {SCHEMA}.events (start_at) values (now()) returning id").fetchone()[0]
        wait_for(lambda: not queue_rows(
            "select id from public.time_trigger_tasks where root_entity_name = 'events' and due_at <= now()"
        ))
        assert queue_rows(count) == [[before[0][0] + 1]]
        queue_execute(f"delete from {SCHEMA}.events where id in ({event}, {barrier})")
    finally:
        queue_execute("drop function public.worker_test_cancel() cascade")


def test_schedule_runs_during_trigger_backlog(client, clean_tasks):
    ((schema_id,),) = rows(client, f"select id from public.schemas where name = '{SCHEMA}'")
    schedule = insert(client, "public", "action_schedules", schema_id=schema_id, name="fairness",
                      action_name="mute", schedule_type="ONCE", run_at=instant(300))
    try:
        backlog = [
            {"type": "insert", "entity": {"schema": SCHEMA, "name": "tasks"}, "fields": {"due": instant(-5)}}
            for _ in range(16)
        ]
        transaction(client, *backlog, {
            "type": "update", "entity": {"schema": "public", "name": "action_schedules"},
            "id": schedule, "fields": {"run_at": instant(-5)},
        })
        wait_for(lambda: len(task_queue("fired")) == 16)
        wait_for(lambda: queue_rows(f"select last_run_at from public.action_schedules where id = {schedule}")[0][0])
        # Each job commits in its own transaction on the single test worker.
        ((earlier,),) = queue_rows(f"""
            select count(*) from public.time_trigger_fired_rows f, public.action_schedules s
            where s.id = {schedule} and f.root_entity_name = 'tasks'
              and f.xmin::text::bigint < s.xmin::text::bigint
        """)
        assert earlier <= 8
    finally:
        transaction(client, {"type": "delete", "entity": {"schema": "public", "name": "action_schedules"}, "id": schedule})


def test_schedules_stop_after_max_attempts(client):
    ((schema_id,),) = rows(client, f"select id from public.schemas where name = '{SCHEMA}'")

    def schedule(name, **fields):
        return insert(client, "public", "action_schedules", schema_id=schema_id, name=name, **fields)

    def state(id):
        query = f"select is_enabled, last_run_at is not null, attempts, last_error from public.action_schedules where id = {id}"
        return queue_rows(query)[0]

    once = schedule("once", action_name="fail", schedule_type="ONCE", run_at=instant(-5), attempts=99)
    daily = schedule("daily", action_name="fail", schedule_type="DAILY", hour=0, minute=0, attempts=99)
    wait_for(lambda: state(once)[0] is False)
    wait_for(lambda: state(daily)[1])
    assert state(once)[1:3] == [False, 0]
    assert "Expected failure" in state(once)[3]
    assert state(daily)[:3] == [True, True, 0]
    assert "Expected failure" in state(daily)[3]

    # The next day it runs again.
    queue_execute(f"update public.action_schedules set last_run_at = last_run_at - interval '1 day' where id = {daily}")
    wait_for(lambda: state(daily)[2] == 1)
    # An enabled one-time schedule runs again too.
    transaction(
        client,
        {"type": "update", "entity": {"schema": "public", "name": "action_schedules"}, "id": once, "fields": {"is_enabled": True}},
    )
    wait_for(lambda: state(once)[2] == 1)

    warning = schedule("warning", action_name="finish_with_warning", schedule_type="ONCE", run_at=instant(-5))
    wait_for(lambda: state(warning)[1])
    events = "select id from public.events where type = 'runAction' and response::text like '%Expected warning%'"
    assert len(queue_rows(events)) >= 1

    for id in (once, daily, warning):
        transaction(client, {"type": "delete", "entity": {"schema": "public", "name": "action_schedules"}, "id": id})


@pytest.mark.skipif(not SLOW_PORT, reason="Needs the instances from dev/config.worker-test.json")
def test_slow_and_foreign_instances(client, receiver):
    url, requests = receiver
    # Connections are accepted by the kernel and never answered.
    with socket.create_server(("127.0.0.1", SLOW_PORT)) as slow, socket.create_server(("127.0.0.1", FOREIGN_PORT)) as foreign:
        # The delay after a failed connection grows up to a minute.
        slow.settimeout(70)
        # One from each worker.
        connections = [slow.accept()[0], slow.accept()[0]]
        try:
            check(run_action(client, "enqueue", url=f"{url}/not-stalled", body="x"))
            wait_for(lambda: any(r[1] == "/not-stalled" for r in requests), timeout=7)
        finally:
            for connection in connections:
                connection.close()

        foreign.settimeout(0.1)
        with pytest.raises(TimeoutError):
            foreign.accept()


def test_superuser_reads_do_not_lift_other_restrictions(client):
    def read(name):
        return check(run_action(client, "read_view", name=name))["result"]["rows"]

    assert read("restricted") == [["mine"]]
    assert sorted(read("superuser")) == [["foreign"], ["mine"]]
    assert read("mixed") == [["mine", "2"]]


def test_muted_events_do_not_leak_into_other_requests(client):
    for _ in range(20):
        check(run_action(client, "mute"))
    for i in range(20):
        check(run_action(client, "write_event", marker=f"marker-{i}"))

    query = "select id from public.events where type = 'writeEvent'"
    wait_for(lambda: len(rows(client, query)) >= 20)


def read_query(client, query, **chunk):
    """Runs a query as the limited role. Queries from actions are trusted, so it has to come from the HTTP API."""
    role = {"schema": SCHEMA, "name": "limited"}
    body = {"query": query, "args": {}, "chunk": chunk, "pretendRole": role}
    return client.post("/views/anonymous/entries", json=body)


def result_rows(resp):
    return [[v["value"] for v in row["values"]] for row in check(resp)["result"]["rows"]]


@pytest.mark.parametrize(
    "call",
    [
        "schema_to_xml('worker_test', true, false, '')::string",
        "table_to_xml('worker_test.secrets', true, false, '')::string",
        "query_to_xml('select 1', true, false, '')::string",
        "pg_read_file('PG_VERSION')",
        "current_setting('server_version')",
        "no_such_function(1)",
    ],
)
def test_roles_cannot_call_unsafe_functions(client, call):
    query = f"select {call} as x"
    # The compiled query must not be reused from an earlier privileged request.
    client.get("/views/anonymous/entries", params={"__query": query})
    resp = read_query(client, query)
    assert resp.status_code != 200
    assert "not allowed" in resp.text or "privileged" in resp.text

    where = {"arguments": {}, "expression": f"{call} is not null"}
    resp = read_query(client, f"select name from {SCHEMA}.secrets", where=where)
    assert resp.status_code != 200


def test_roles_can_call_safe_functions(client):
    query = "select md5('a') as a, concat('a', 'b') as b, coalesce(null, trim(' c ')) as c, upper('d') as d"
    assert result_rows(read_query(client, query))[0][1:] == ["ab", "c", "D"]


def test_single_row_attributes_respect_permissions(client):
    query = f"with a as (select name from {SCHEMA}.secrets) select @total = (select count(1) from a), name from a"
    resp = read_query(client, query, limit=1)
    assert result_rows(resp) == [["mine"]]
    assert str(resp.json()["result"]["attributes"]["total"]) == "1"


def test_outbox_permanent_client_error(client, receiver):
    url, requests = receiver
    check(run_action(client, "enqueue", url=url + "/invalid", body="x", maxRetries=2))
    query = f"select last_status_code, attempts from public.outbox_messages where url = '{url}/invalid' and completed_at is not null"
    wait_for(lambda: queue_rows(query))
    assert queue_rows(query) == [[422, 1]]
    assert len([r for r in requests if r[1] == "/invalid"]) == 1


def test_outbox_recovers_expired_callback_without_delivery(client, receiver):
    url, requests = receiver
    target = url + "/expired"
    check(run_action(client, "enqueue", url=target, body="x"))
    where = f"url = '{target}' and completed_at is not null"
    wait_for(lambda: queue_rows(f"select id from public.outbox_messages where {where}"))
    # Simulate the durable state after a process died while holding the callback lease.
    queue_execute(f"""update public.outbox_messages set callback_schema = '{SCHEMA}', callback_name = 'mute',
                      locked_until = now() - interval '1 minute' where {where}""")
    assert callback_result(target) is None
    assert queue_rows(f"select locked_until, attempts from public.outbox_messages where {where}") == [[None, 1]]
    assert len([r for r in requests if r[1] == "/expired"]) == 1
