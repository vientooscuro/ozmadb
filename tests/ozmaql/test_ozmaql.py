import os
import re
import uuid

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5000")
DATABASE_URL = os.environ.get("OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb:ozmadb@localhost:5432/ozmadb")
MAIN_FIELD_INDEXES = os.environ.get("OZMADB_TEST_MAIN_FIELD_INDEXES") == "1"
SCHEMA = "ozmaql_test"


def check(resp):
    assert resp.status_code == 200, f"{resp.status_code} {resp.text}"
    return resp.json()


def post_view(client, query, chunk=None, args=None):
    body = {"query": query, "args": args or {}, "chunk": chunk}
    return client.post("/views/anonymous/entries", json=body)


def result(client, query, chunk=None, args=None):
    return check(post_view(client, query, chunk, args))["result"]


def rows(client, query, chunk=None, args=None):
    def plain(value):
        # `bigint` values are returned as strings.
        return int(value) if isinstance(value, str) and value.isdigit() else value

    return [[plain(v["value"]) for v in row["values"]] for row in result(client, query, chunk, args)["rows"]]


def search(text):
    return {"search": text}


def transaction(client, *operations):
    return client.post("/transaction/", json={"operations": list(operations)})


def insert_op(schema, name, /, **fields):
    return {"type": "insert", "entity": {"schema": schema, "name": name}, "fields": fields}


def insert(client, schema, name, /, **fields):
    return check(transaction(client, insert_op(schema, name, **fields)))["results"][0]["id"]


def run_action(client, name, /, **args):
    return client.post(f"/actions/{SCHEMA}/{name}/run", json=args)


def explained_sql(client, query, chunk=None):
    resp = client.post("/views/anonymous/explain", json={"query": query, "chunk": chunk})
    return check(resp)["rows"]["query"]


@pytest.fixture(scope="module")
def client():
    client = httpx.Client(base_url=BASE_URL, timeout=60)
    for (id,) in rows(client, f"select id from public.schemas where name = '{SCHEMA}'"):
        op = {"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": id}
        check(transaction(client, op))

    schema_id = insert(client, "public", "schemas", name=SCHEMA)
    client.schema_id = schema_id

    def entity(name, /, main_field="id", **columns):
        id = insert(client, "public", "entities", schema_id=schema_id, name=name)
        for column, type in columns.items():
            insert(client, "public", "column_fields", entity_id=id, name=column, type=type, is_nullable=True)
        update = {"type": "update", "entity": {"schema": "public", "name": "entities"}, "id": id}
        check(transaction(client, {**update, "fields": {"main_field": main_field}}))
        return id

    entity("items", main_field="name", name="string", kind="string", amount="int")
    entity("words", filter="string", partition="string", over="int", exists="bool", between="int", cross="int")

    def action(name, body):
        function = "export default async function handler(args) {\n" + body + "\n}\n"
        insert(client, "public", "actions", schema_id=schema_id, name=name, function=function)

    action(
        "read",
        """const view = await OzmaDB.getUserView({ type: 'anonymous', query: args.query });
    return { rows: view.result.rows.map(row => row.values.map(v => v.value)) };""",
    )
    action("command", "await OzmaDB.runCommand(args.command, {}); return {};")

    for name, kind, amount in [("alpha", "a", 1), ("beta", "a", 2), ("gamma", "b", 3), ("delta", "b", 4)]:
        insert(client, SCHEMA, "items", name=name, kind=kind, amount=amount)
    insert(
        client, SCHEMA, "words", **{"filter": "f", "partition": "p", "over": 1, "exists": True, "between": 5, "cross": 6}
    )

    yield client
    client.close()


# Privileged cache


def test_cached_privileged_view_is_not_served_to_requests(client):
    marker = uuid.uuid4().hex
    query = f"select current_setting('server_version') as x, '{marker}' as marker"
    assert post_view(client, query).status_code != 200
    assert check(run_action(client, "read", query=query))["result"]["rows"][0][1] == marker
    resp = post_view(client, query)
    assert resp.status_code != 200, resp.text
    assert "not allowed in non-privileged queries" in resp.text


def test_cached_privileged_argument_attribute_is_not_served_to_requests(client):
    marker = uuid.uuid4().hex
    query = f"{{ $d string null @{{ hint = current_setting('server_version') }} }}: select '{marker}' as marker"
    assert check(run_action(client, "read", query=query))["result"]["rows"] == [[marker]]
    resp = post_view(client, query)
    assert resp.status_code != 200, resp.text


def test_cached_privileged_command_is_not_served_to_requests(client):
    marker = uuid.uuid4().hex
    command = (
        f"update {SCHEMA}.items set kind = '{marker}' "
        f"where name = 'nobody' and current_setting('server_version') = '{marker}'"
    )
    check(run_action(client, "command", command=command))
    resp = transaction(client, {"type": "command", "command": command, "arguments": {}})
    assert resp.status_code != 200, resp.text
    assert "not allowed in non-privileged queries" in resp.text


DANGEROUS_FAMILIES = """
    ^(query|cursor|table|schema|database)_to_xml | ^ts_stat$ | ^ts_rewrite$ | ^lo_ | ^loread$ | ^lowrite$
    | ^pg_(try_)?advisory_ | ^pg_(ls|read|logical|replication|backup|control|log)_ | ^pg_wal_replay_ | ^pg_sleep
    | replication_slots?$ | ^pg_(promote|switch_wal|create_restore_point|reload_conf|stat_file)$ | ^set_config$
    | ^pg_(cancel|terminate)_backend$ | ^pg_stat_reset | ^binary_upgrade_
"""
# Only show the state of slots.
HARMLESS = {"pg_get_replication_slots", "pg_stat_get_replication_slot"}


def test_dangerous_families_are_never_callable(client):
    with psycopg.connect(DATABASE_URL) as conn:
        query = """select distinct proname from pg_proc
            where pronamespace = 'pg_catalog'::regnamespace and proname ~ %s"""
        names = {name for (name,) in conn.execute(query, ("(?x)" + DANGEROUS_FAMILIES,))} - HARMLESS
    assert len(names) > 80
    allowed = []
    for name in sorted(names):
        resp = run_action(client, "read", query=f"select {name}() as x")
        if resp.status_code == 200 or not re.search(rf"Function {name} is not allowed(?! in)", resp.text):
            allowed.append((name, resp.text[:200]))
    assert not allowed


@pytest.mark.parametrize(
    "query",
    [
        "select PG_SLEEP(0)::string as x",
        'select "pg_sleep"(0)::string as x',
        'select "PG_SLEEP"(0)::string as x',
        "select t.x from pg_ls_dir('.') as t (x)",
        "select pg_advisory_lock(1) over () as x",
        "select 1 as x, @y = set_config('a.b', 'c', false)",
        "{ $a string null @{ hint = set_config('a.b', 'c', false) } }: select 1 as x",
        "select name from public.schemas limit length(query_to_xml('select 1', true, false, '')::string)",
        "select name from public.schemas offset length(pg_read_file('PG_VERSION'))",
    ],
)
def test_dangerous_functions_in_any_position(client, query):
    resp = run_action(client, "read", query=query)
    assert resp.status_code != 200
    assert "is not allowed" in resp.text and "non-privileged" not in resp.text


@pytest.mark.parametrize("clause", ["limit", "offset"])
def test_limit_checks_functions(client, clause):
    query = f"select name from public.schemas {clause} length(current_setting('server_version'))"
    resp = post_view(client, query)
    assert resp.status_code == 422
    assert "not allowed in non-privileged queries" in resp.text
    check(run_action(client, "read", query=query))
    check(post_view(client, f"select name from public.schemas {clause} length('ab') + 1"))


def test_registered_function_does_not_unlock_dangerous_one(client):
    ddl = f"create or replace function {SCHEMA}.pg_sleep() returns int language sql as $$ select 1 $$"
    check(transaction(client, function_op(client, "pg_sleep", ddl)))
    for resp in (run_action(client, "read", query="select pg_sleep() as x"), post_view(client, "select pg_sleep() as x")):
        assert resp.status_code != 200
        assert "is not allowed" in resp.text


@pytest.mark.parametrize(
    "expression",
    [
        "current_setting('server_version_num')::int > 100000",
        "pg_typeof(1)::string = 'integer'",
        "jsonb_typeof('1'::json) = 'number'",
        "pg_backend_pid() > 0",
        "pg_table_size('public.schemas') > 0",
        "plainto_tsquery('word') is not null",
        "xmlcomment('a')::string = '<!--a-->'",
        "log(10) = 1",
        "pg_get_userbyid(10) is not null",
    ],
)
def test_ordinary_functions_stay_callable(client, expression):
    resp = run_action(client, "read", query=f"select {expression} as x")
    assert check(resp)["result"]["rows"] == [[True]]


# Chunks


def test_search_keeps_window_function_results(client):
    query = f"select name, row_number() over (order by amount) as pos from {SCHEMA}.items order by amount"
    assert rows(client, query, search("gamma")) == [["gamma", 3]]
    assert rows(client, query, search("4")) == [["delta", 4]]


def test_search_filters_aggregate_row(client):
    query = f"select 'Total' as label, sum(amount) as total from {SCHEMA}.items"
    assert rows(client, query, search("tot")) == [["Total", 10]]
    assert rows(client, query, search("missing")) == []


def test_search_with_offset_and_limit(client):
    query = f"select name, amount from {SCHEMA}.items order by amount desc"
    assert rows(client, query, {"search": "a", "limit": 2, "offset": 1}) == [["gamma", 3], ["beta", 2]]
    assert rows(client, query + " limit 2", {"search": "a"}) == [["delta", 4], ["gamma", 3]]


COUNTED = [
    ("select name%s from {0}.items", 4),
    ("select distinct t.x%s from (values (1), (1), (2)) as t (x)", 2),
    ("select count(1) as total%s from {0}.items", 1),
    ("select kind, count(1) as total%s from {0}.items group by kind", 2),
    ("select name%s from {0}.items order by amount limit 3", 3),
]


@pytest.mark.parametrize("query, expected", COUNTED)
@pytest.mark.parametrize("offset", [0, 100])
def test_request_lines_number_does_not_depend_on_page(client, query, expected, offset):
    query = query.format(SCHEMA)
    counted = query % ", @total = request_lines_number()"
    assert len(rows(client, query % "")) == expected
    assert result(client, counted, {"offset": offset, "limit": 2})["attributes"]["total"] == expected


def test_request_lines_number_counts_searched_rows(client):
    query = f"select name, @total = single request_lines_number() from {SCHEMA}.items order by name"
    res = result(client, query, {"search": "eta", "limit": 1})
    assert res["attributes"]["total"] == 1
    assert len(res["rows"]) == 1


def test_request_lines_number_respects_permissions(client):
    role_id = insert(client, "public", "roles", schema_id=client.schema_id, name="limited")
    entity_id = rows(
        client, f"select id from public.entities where name = 'items' and schema_id = {client.schema_id}"
    )[0][0]
    role_entity_id = insert(
        client, "public", "role_entities", role_id=role_id, entity_id=entity_id, select="kind = 'a'"
    )
    for field in ("name", "kind"):
        insert(
            client, "public", "role_column_fields", role_entity_id=role_entity_id, column_name=field, select="true"
        )

    query = f"select name, @total = request_lines_number() from {SCHEMA}.items"
    body = {
        "query": query,
        "args": {},
        "chunk": {"limit": 1},
        "pretendRole": {"schema": SCHEMA, "name": "limited"},
    }
    res = check(client.post("/views/anonymous/entries", json=body))["result"]
    assert len(res["rows"]) == 1
    assert res["attributes"]["total"] == 2


def test_request_lines_number_in_subquery(client):
    query = f"select name, @total = single (select request_lines_number()) from {SCHEMA}.items"
    assert result(client, query, {"limit": 1})["attributes"]["total"] == 4


def test_request_lines_number_on_column_attribute(client):
    query = f"select name @{{ total = single request_lines_number() + 1 }} from {SCHEMA}.items"
    assert result(client, query, {"limit": 1})["columnAttributes"][0]["total"] == 5


@pytest.mark.parametrize(
    "query",
    [
        f"select request_lines_number() as x from {SCHEMA}.items",
        f"select (select request_lines_number()) as x from {SCHEMA}.items",
        f"select name from {SCHEMA}.items where amount < request_lines_number()",
        f"select name, @total = request_lines_number() + amount from {SCHEMA}.items",
        f"select name, @total = request_lines_number() from {SCHEMA}.items union select kind from {SCHEMA}.items",
        f"select t.name from (select name, @total = request_lines_number() from {SCHEMA}.items) as t",
    ],
)
def test_request_lines_number_is_rejected_per_row(client, query):
    resp = post_view(client, query)
    assert resp.status_code != 200
    assert "request_lines_number() can only be used in" in resp.text


# Syntax


def test_non_reserved_keywords_as_names(client):
    query = f"select filter, partition, over, exists, between, cross from {SCHEMA}.words"
    assert rows(client, query) == [["f", "p", 1, True, 5, 6]]
    query = f"select sum(amount) filter (where amount + 1 between 3 and 4) as total from {SCHEMA}.items"
    assert rows(client, query) == [[5]]
    query = f"select w.filter as filter from {SCHEMA}.words as w where between between 1 and 5 and not exists = false"
    assert rows(client, query) == [["f"]]


def test_keywords_keep_their_meaning(client):
    query = f"""select
        sum(amount) filter (where kind = 'a') as filtered,
        exists (select id from {SCHEMA}.items where amount between 2 and 3) as found
    from {SCHEMA}.items"""
    assert rows(client, query) == [[3, True]]
    query = f"""select name, row_number() over (partition by kind order by amount desc nulls last) as pos
    from {SCHEMA}.items order by amount"""
    assert rows(client, query) == [["alpha", 2], ["beta", 1], ["gamma", 2], ["delta", 1]]


def test_aggregate_order(client):
    query = f"select string_agg(name, ',' order by amount desc) as names from {SCHEMA}.items"
    assert rows(client, query) == [["delta,gamma,beta,alpha"]]


def test_now_and_theme(client):
    query = "select now() = $$transaction_time as same_time, current_theme() is not distinct from $$theme as same_theme"
    assert rows(client, query) == [[True, True]]
    assert post_view(client, "select now(1) as x").status_code != 200


def test_table_functions_see_previous_from_items(client):
    expected = [["alpha", 1], ["beta", 1], ["beta", 2]]
    source = f"select i.name, s.n from {SCHEMA}.items as i"
    tail = "where i.amount < 3 order by i.name, s.n"
    for join in (
        "cross join (select generate_series(1, i.amount) as n) as s",
        "cross join generate_series(1, i.amount) as s (n)",
        "join generate_series(1, i.amount) as s (n) on true",
        "cross join lateral (select generate_series(1, i.amount) as n) as s",
    ):
        assert rows(client, f"{source} {join} {tail}") == expected


def test_table_function_column_name(client):
    assert rows(client, "select t.generate_series from generate_series(1, 2) as t") == [[1], [2]]
    assert rows(client, "select v from unnest(array['a', 'b']) as t (v)") == [["a"], ["b"]]


def test_subqueries_need_explicit_lateral(client):
    query = f"select i.name, s.n from {SCHEMA}.items as i cross join %s (select i.amount + 1 as n) as s order by s.n"
    assert rows(client, query % "lateral")[0] == ["alpha", 2]
    resp = post_view(client, query % "")
    assert resp.status_code != 200
    assert "Unknown field" in resp.text


def test_common_table_expressions_are_inlined_by_default(client):
    query = f"with x as %s (select name from {SCHEMA}.items) select a.name from x as a inner join x as b on a.name = b.name"
    assert "AS NOT MATERIALIZED" in explained_sql(client, query % "")
    assert "AS MATERIALIZED" in explained_sql(client, query % "materialized")


def test_argument_attributes_of_named_views_can_call_any_function(client):
    query = "{ $d string null @{ hint = current_setting('server_version_num') } }: select 1 as one"
    insert(client, "public", "user_views", schema_id=client.schema_id, name="arg_attributes", query=query)
    info = check(client.get(f"/views/by_name/{SCHEMA}/arg_attributes/entries"))
    assert int(info["result"]["argumentAttributes"]["d"]["hint"]) > 100000


def test_id_pun_is_explicit(client):
    query = f"select id @{{ link = &{SCHEMA}.arg_attributes%s }} from {SCHEMA}.items where name = 'alpha'"
    assert "pun" not in result(client, query % "")["rows"][0]["values"][0]
    assert result(client, query % ", main_pun = true")["rows"][0]["values"][0]["pun"] == "alpha"
    assert "pun" not in result(client, query % ", main_pun = false")["rows"][0]["values"][0]


def test_attributes_are_not_duplicated(client):
    query = f"select name @{{ view_reference = &{SCHEMA}.arg_attributes }} from {SCHEMA}.items limit 1"
    res = result(client, query)
    names = set(res["rows"][0]["values"][0].get("attributes", {})) | set(res["columnAttributes"][0])
    assert "view_reference" in names and "link" not in names


# Database objects


def indexes(name):
    with psycopg.connect(DATABASE_URL) as conn:
        query = "select indexname, indexdef from pg_indexes where schemaname = %s and tablename = %s"
        return [row for row in conn.execute(query, (SCHEMA, name)).fetchall() if "gin_trgm_ops" in row[1]]


def test_main_field_index_is_opt_in(client):
    assert bool(indexes("items")) == MAIN_FIELD_INDEXES


def test_explicit_trigram_index(client):
    id = insert(client, "public", "entities", schema_id=client.schema_id, name="searchable")
    insert(client, "public", "column_fields", entity_id=id, name="title", type="string", is_nullable=True)
    insert(client, "public", "indexes", entity_id=id, name="by_title", type="gin", expressions=['"title" trgm'])
    assert len(indexes("searchable")) == 1


def function_op(client, name, ddl, signature="()"):
    fields = {"schema_id": client.schema_id, "name": name, "signature": signature, "ddl": ddl}
    return insert_op("public", "user_functions", **fields)


def call(name):
    with psycopg.connect(DATABASE_URL) as conn:
        return conn.execute(f'select "{SCHEMA}".{name}()').fetchone()[0]


def test_function_can_use_entity_from_the_same_save(client):
    ddl = f"create or replace function {SCHEMA}.total() returns bigint language sql as $$ select count(*) from {SCHEMA}.fresh $$"
    ops = [
        insert_op("public", "entities", schema_id=client.schema_id, name="fresh"),
        function_op(client, "total", ddl),
    ]
    check(transaction(client, *ops))
    assert call("total") == 0


def test_function_edit_is_applied(client):
    ddl = f"create or replace function {SCHEMA}.version() returns int language sql as $$ select %i $$"
    id = check(transaction(client, function_op(client, "version", ddl % 1)))["results"][0]["id"]
    op = {"type": "update", "entity": {"schema": "public", "name": "user_functions"}, "id": id}
    check(transaction(client, {**op, "fields": {"ddl": ddl % 2}}))
    assert call("version") == 2


def test_duplicate_object_does_not_block_other_changes(client):
    ddl = f"create function {SCHEMA}.once() returns int language sql as $$ select %i $$"
    id = check(transaction(client, function_op(client, "once", ddl % 1)))["results"][0]["id"]
    op = {"type": "update", "entity": {"schema": "public", "name": "user_functions"}, "id": id}
    check(transaction(client, {**op, "fields": {"ddl": ddl % 2}}))
    assert call("once") == 1


def test_broken_function_is_rejected(client):
    ddl = f"create or replace function {SCHEMA}.broken() returns int language sql as $$ select nothing from nowhere $$"
    resp = transaction(client, function_op(client, "broken", ddl))
    assert resp.status_code != 200
    assert "post-migration" in resp.text
