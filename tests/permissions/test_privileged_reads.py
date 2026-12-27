import pytest

from conftest import SCHEMA, check


@pytest.fixture
def views(api):
    """A role that can only read `x_public`, which refers to `y_secret`."""
    role = api.role("reader")
    api.insert(
        "role_entities", role_id=role, entity_id=api.entities["x_public"], allow_all_fields=True, select="true"
    )
    secret = api.insert("y_secret", SCHEMA, name="secret")
    api.public_id = api.insert("x_public", SCHEMA, title="public", secret=secret)

    def read(query, args=None):
        for (id,) in api.rows(
            f"select id from public.user_views where name = 'test' and schema_id=>name = '{SCHEMA}'"
        ):
            api.transaction(api.delete_op("user_views", id))
        api.insert("user_views", schema_id=api.schema_id, name="test", query=query)
        resp = api.view_as("reader", f"{SCHEMA}.test", args)
        if resp.status_code != 200:
            assert resp.status_code == 403, resp.text
            return None
        return [[v["value"] for v in row["values"]] for row in resp.json()["result"]["rows"]]

    api.read = read
    return api


def test_superuser_arrow(views):
    assert views.read(f"select secret=>name from {SCHEMA}.x_public") is None
    assert views.read(f"select secret!=>name from {SCHEMA}.x_public") == [["secret"]]


def test_superuser_from(views):
    assert views.read(f"select name from {SCHEMA}.y_secret") is None
    assert views.read(f"select name from {SCHEMA}.y_secret with superuser role") == [["secret"]]
    # An ordinary read of the same entity is still checked.
    query = f"select s.name as a, x.secret=>name as b from {SCHEMA}.y_secret with superuser role as s cross join {SCHEMA}.x_public as x"
    assert views.read(query) is None


def test_superuser_arrow_covers_only_its_own_step(views):
    argument = f"{{ $id reference({SCHEMA}.x_public) }}: "
    args = {"id": views.public_id}
    assert views.read(argument + "select $id=>title as value", args) == [["public"]]
    assert views.read(argument + "select $id!=>title as value", args) == [["public"]]
    assert views.read(argument + "select $id=>secret!=>name as value", args) == [["secret"]]
    assert views.read(argument + "select $id!=>secret=>name as value", args) is None


@pytest.mark.parametrize("is_materialized", [False, True])
def test_superuser_arrow_in_computed_field(views, is_materialized):
    views.insert(
        "computed_fields",
        entity_id=views.entities["x_public"],
        name="secret_name",
        expression="secret!=>name",
        is_materialized=is_materialized,
    )
    assert views.read(f"select secret_name from {SCHEMA}.x_public") == [["secret"]]
    assert views.read(f"select secret_name, secret=>name as plain from {SCHEMA}.x_public") is None


@pytest.mark.parametrize("command", ["update {} with superuser role set title = 'two'", "delete from {} with superuser role"])
def test_superuser_role_does_not_unlock_changes(views, command):
    resp = views.call_as("reader", "runCommand", command.format(f"{SCHEMA}.x_public"), {})
    assert "ccess denied" in resp.text
    assert views.rows(f"select title from {SCHEMA}.x_public") == [["public"]]


def test_denied_view_hides_only_the_named_view(views):
    query = f"select title from {SCHEMA}.x_public"
    assert views.read(query) == [["public"]]
    ((role,),) = views.rows(f"select id from public.roles where name = 'reader' and schema_id=>name = '{SCHEMA}'")
    views.insert("role_denied_user_views", role_id=role, user_view_schema_id=views.schema_id, user_view_name="test")
    assert views.view_as("reader", f"{SCHEMA}.test").status_code == 403
    anonymous = {"type": "anonymous", "query": query}
    check(views.call_as("reader", "getUserView", anonymous, {}))
