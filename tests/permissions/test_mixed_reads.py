"""The same entity read both with a superuser role and with permissions of the current role."""

import pytest

from conftest import SCHEMA, check, make_api

X = f"{SCHEMA}.x_public"
Y = f"{SCHEMA}.y_secret"
PARENT = f"{SCHEMA}.z_parent"
CHILD = f"{SCHEMA}.a_child"
ROOT_Y = f"{Y} with superuser role as r"


@pytest.fixture(scope="module")
def narrow_schema(client):
    """A role that can use only some fields of the entities."""
    with make_api(client) as api:
        changes = {"update": "true", "check": "true"}

        def allow(role, entity, fields, select="true"):
            id = api.insert("role_entities", role_id=role, entity_id=api.entities[entity], select=select, **changes)
            for field in fields:
                api.insert("role_column_fields", role_entity_id=id, column_name=field, select="true", **changes)

        for name, materialized in [("virtual_code", False), ("stored_code", True)]:
            api.insert(
                "computed_fields",
                entity_id=api.entities["y_secret"],
                name=name,
                expression="code || ''",
                is_materialized=materialized,
            )
        role = api.role("narrow")
        allow(role, "x_public", ["title", "secret"])
        allow(role, "y_secret", ["name"], select="name <> 'closed'")
        allow(role, "z_parent", ["name"])
        allow(role, "a_child", [])
        # Can't read `y_secret` at all.
        allow(api.role("outsider"), "x_public", ["title", "secret"])
        allow(api.role("hidden"), "x_public", ["title", "secret"], select="title <> 'public'")
        remover = api.insert(
            "role_entities",
            role_id=api.role("remover"),
            entity_id=api.entities["y_secret"],
            allow_all_fields=True,
            select="true",
            delete="true",
        )
        api.insert("role_column_fields", role_entity_id=remover, column_name="name", select="name <> 'closed'")
        yield api


@pytest.fixture
def narrow(narrow_schema):
    api = narrow_schema
    for entity in [X, Y, CHILD]:
        api.transaction({"type": "command", "command": f"delete from {entity}", "arguments": {}})
    secret = api.insert("y_secret", SCHEMA, name="open", code="1234")
    api.insert("y_secret", SCHEMA, name="closed", code="5678")
    api.x_id = api.insert("x_public", SCHEMA, title="public", secret=secret)
    api.insert("a_child", SCHEMA, name="child", hidden="1234", extra="1234")

    def read(query, role="narrow", args=None):
        """Rows of a privileged named view, or `None` if the access is denied."""
        id = api.insert("user_views", schema_id=api.schema_id, name="test", query=query)
        try:
            resp = api.view_as(role, f"{SCHEMA}.test", args)
        finally:
            api.transaction(api.delete_op("user_views", id))
        if resp.status_code == 403:
            return None
        return [[v["value"] for v in row["values"]] for row in check(resp)["result"]["rows"]]

    api.read = read
    api.command = lambda command: api.call_as("narrow", "runCommand", command, {})
    return api


DENIED_READS = {
    "column": f"select n.code as a from {Y} as n cross join {ROOT_Y}",
    "column before": f"select n.code as a from {ROOT_Y} cross join {Y} as n",
    "virtual field": f"select n.virtual_code as a from {Y} as n cross join {ROOT_Y}",
    "materialized field": f"select n.stored_code as a from {Y} as n cross join {ROOT_Y}",
    "where": f"select n.name as a from {Y} as n cross join {ROOT_Y} where n.code = '1234'",
    "order": f"select n.name as a from {Y} as n cross join {ROOT_Y} order by n.code",
    "group": f"select count(*) as a from {Y} as n cross join {ROOT_Y} group by n.code",
    "join condition": f"select n.name as a from {ROOT_Y} join {Y} as n on n.code = r.code",
    "outer join": f"select n.code as a from {ROOT_Y} left join {Y} as n on true",
    "arrow": f"select x.secret=>code as a from {X} as x cross join {ROOT_Y}",
    "arrow to virtual field": f"select x.secret=>virtual_code as a from {X} as x cross join {ROOT_Y}",
    "both arrows": f"select x.secret!=>code as a, x.secret=>code as b from {X} as x",
    "both arrows in where": f"select x.secret!=>code as a from {X} as x where x.secret=>code = '1234'",
    "inherited field": f"select c.hidden as a from {CHILD} as c cross join {PARENT} with superuser role as r",
    "narrowed field": f"select case when {PARENT}.sub_entity inherited from {CHILD} then {PARENT}.extra end as a"
    f" from {PARENT} cross join {CHILD} with superuser role as r",
    "union": f"select code as a from {ROOT_Y} union all select code as a from {Y} as n",
    "subquery": f"select s.a as a from {ROOT_Y} cross join (select code as a from {Y} as n) as s",
    "shadowed in subquery": f"select r.name as a, (select max(r.code) from {Y} as r) as b from {ROOT_Y}",
    "shadowed in from": f"select (select max(l.a) from {Y} as r cross join lateral (select r.code as a) as l) as a"
    f" from {ROOT_Y}",
    "cte": f"with r as (select code from {ROOT_Y}) select r.code as a, (select max(r.code) from {Y} as r) as b from r",
}


@pytest.mark.parametrize("query", DENIED_READS.values(), ids=DENIED_READS.keys())
def test_ordinary_reads_stay_restricted(narrow, query):
    assert narrow.read(query) is None


@pytest.mark.parametrize("column", ["n.id", "n.name", "count(*)", "n.stored_code"])
def test_entity_without_access_stays_restricted(narrow, column):
    query = f"select {column} as a from {Y} as n cross join {ROOT_Y}"
    assert narrow.read(query, role="outsider") is None


BOTH = [["1234"], ["5678"]]
ALLOWED_READS = {
    "both tables": (
        f"select r.code as a, n.name as b from {ROOT_Y} cross join {Y} as n order by r.code",
        [["1234", "open"], ["5678", "open"]],
    ),
    "virtual field": (f"select r.virtual_code as a from {ROOT_Y} order by r.id", BOTH),
    "materialized field": (f"select r.stored_code as a from {ROOT_Y} order by r.id", BOTH),
    "arrows": (f"select x.secret!=>code as a, x.secret=>name as b from {X} as x", [["1234", "open"]]),
    "arrow to virtual field": (f"select x.secret!=>virtual_code as a from {X} as x", [["1234"]]),
    "clauses": (
        f"select r.code as a from {ROOT_Y} join {X} as x on x.secret = r.id and r.code <> ''"
        " where r.code <> '' group by r.code order by r.code",
        [["1234"]],
    ),
    "subquery": (f"select s.a as a from (select code as a from {ROOT_Y}) as s where s.a <> '' order by s.a", BOTH),
    "cte": (f"with s as (select code as a from {ROOT_Y}) select s.a as a from s order by s.a", BOTH),
    "union": (
        f"select code as a from {ROOT_Y} where code = '1234' union all select code as a from {ROOT_Y}"
        " where code = '5678'",
        BOTH,
    ),
    "outer table in subquery": (f"select (select r.code) as a from {ROOT_Y} order by r.code", BOTH),
    "lateral": (f"select l.a as a from {ROOT_Y} cross join lateral (select r.code as a) as l order by l.a", BOTH),
    "narrowed field": (
        f"select case when sub_entity inherited from {CHILD} then extra end as a"
        f" from {PARENT} with superuser role",
        [["1234"]],
    ),
    "inherited field": (f"select c.hidden as a from {CHILD} with superuser role as c", [["1234"]]),
}


@pytest.mark.parametrize("query,rows", ALLOWED_READS.values(), ids=ALLOWED_READS.keys())
def test_superuser_reads_are_not_restricted(narrow, query, rows):
    assert narrow.read(query) == rows


def test_superuser_argument(narrow):
    argument = f"{{ $id reference({X}) }}: select "
    args = {"id": narrow.x_id}
    assert narrow.read(argument + "$id!=>secret!=>code as a, $id=>secret=>name as b", args=args) == [["1234", "open"]]
    assert narrow.read(argument + "$id!=>secret!=>code as a, $id=>secret=>code as b", args=args) is None


def codes(api):
    return api.rows(f"select name, code from {Y} order by code")


DENIED_COMMANDS = {
    "update column": f"update {Y} set code = 'x' from {ROOT_Y} where r.code = '1234'",
    "update superuser target": f"update {Y} with superuser role set code = 'x'",
    "update where": f"update {Y} as n set name = 'x' from {ROOT_Y} where n.code = '1234'",
    "update value": f"update {Y} as n set name = n.code from {ROOT_Y} where r.id = n.id",
    "update virtual field": f"update {Y} as n set name = 'x' from {ROOT_Y} where n.virtual_code = '1234'",
    "update materialized field": f"update {Y} as n set name = 'x' from {ROOT_Y} where n.stored_code = '1234'",
    "update from": f"update {Y} as n set name = o.code from {ROOT_Y} cross join {Y} as o where r.id = n.id",
    "update inherited field": f"update {CHILD} as n set hidden = 'x' from {PARENT} with superuser role as r",
    "delete": f"delete from {Y} as n using {ROOT_Y} where r.code = '1234'",
    "delete superuser target": f"delete from {Y} with superuser role",
}


@pytest.mark.parametrize("command", DENIED_COMMANDS.values(), ids=DENIED_COMMANDS.keys())
def test_changes_stay_restricted(narrow, command):
    before = codes(narrow)
    resp = narrow.command(command)
    assert resp.status_code != 200 and "ccess denied" in resp.text, resp.text
    assert codes(narrow) == before


def test_superuser_reads_in_delete(narrow):
    narrow.transaction({"type": "command", "command": f"delete from {X}", "arguments": {}})
    before = codes(narrow)
    command = f"delete from {Y} as n using {ROOT_Y} where r.id = n.id and n.name <> '' and r.code <> ''"
    check(narrow.call_as("remover", "runCommand", command, {}))
    # The restriction of the field hides the closed row from the role.
    assert codes(narrow) == [row for row in before if row[0] == "closed"]


def test_superuser_reads_in_update(narrow):
    check(narrow.command(f"update {Y} as n set name = r.code from {ROOT_Y} where r.id = n.id and r.code <> ''"))
    # The closed row is not visible to the role.
    assert codes(narrow) == [["1234", "1234"], ["closed", "5678"]]


UNPRIVILEGED = {
    "from": f"select r.code as a from {ROOT_Y}",
    "argument": "select $id!=>title as a",
    "first arrow of argument": "select $id=>secret!=>code as a",
    "column": f"select x.secret!=>code as a from {X} as x",
    "argument column": "select s.r=>secret!=>code as a from (select $id as r) as s",
    "unbound column": f"select s.r=>secret!=>code as a from (select $id as r union all select $id as r) as s",
    "unbound column, own arrow": f"select s.r!=>title as a from (select $id as r union all select $id as r) as s",
}


@pytest.mark.parametrize("query", UNPRIVILEGED.values(), ids=UNPRIVILEGED.keys())
def test_users_cannot_send_superuser_queries(narrow, query):
    query = f"{{ $id reference({X}) }}: {query}"
    args = {"id": narrow.x_id}

    def assert_rejected():
        resp = narrow.anonymous_as("narrow", query, args)
        assert resp.status_code != 200 and "Cannot specify roles" in resp.text, resp.text

    assert_rejected()
    # The same query in a privileged context must not make it available through the cache.
    source = {"type": "anonymous", "query": query}
    check(narrow.call_as("narrow", "getUserView", source, args))
    assert_rejected()


def test_users_cannot_send_superuser_commands(narrow):
    command = f"update {Y} as n set name = 'x' from {ROOT_Y} where r.code = '1234'"

    def assert_rejected():
        resp = narrow.raw_transaction({"type": "command", "command": command, "arguments": {}})
        assert resp.status_code != 200 and "Cannot specify roles" in resp.text, resp.text

    assert_rejected()
    check(narrow.command(command))
    assert_rejected()


@pytest.fixture
def default_attribute(narrow):
    ids = []

    def add(entity, field, attributes):
        fields = {"schema_id": narrow.schema_id, "field_entity_id": narrow.entities[entity], "field_name": field}
        ids.append(narrow.insert("fields_attributes", attributes=attributes, **fields))

    yield add
    narrow.transaction(*(narrow.delete_op("fields_attributes", id) for id in ids))


def test_default_attributes(narrow, default_attribute):
    """Default attributes of a field read other fields of the same row, in the same way as the field itself."""
    default_attribute("y_secret", "name", "@{ hint = code }")
    assert narrow.read(f"select r.name as a from {ROOT_Y} where r.code = '1234'") == [["open"]]
    assert narrow.read(f"select x.secret!=>name as a from {X} as x") == [["open"]]
    assert narrow.read(f"select n.name as a from {Y} as n cross join {ROOT_Y}") is None
    assert narrow.read(f"select x.secret=>name as a from {X} as x cross join {ROOT_Y}") is None


def test_superuser_arrow_in_default_attribute(narrow, default_attribute):
    """An arrow in an attribute must not elevate the arrows before it."""
    default_attribute("x_public", "title", "@{ hint = secret!=>code }")
    query = f"{{ $id reference({X}) }}: select $id=>title as a"
    api_args = {"id": narrow.x_id}
    # `secret` of this row is not visible to the second role, so its attribute can't be read either.
    for role, title, hint in [("narrow", "public", "1234"), ("hidden", None, None)]:
        ((value,),) = [row["values"] for row in check(narrow.anonymous_as(role, query, api_args))["result"]["rows"]]
        assert value["value"] == title
        assert (value.get("attributes") or {}).get("hint") == hint
