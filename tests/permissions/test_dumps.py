import pytest

from conftest import GENERATED, SCHEMA, check

GRANTS = ["privilegedActions", "privilegedTriggers", "deniedUserViews"]
NOOP = "export default async function () {}"


@pytest.fixture
def grants(api):
    role = api.role("privileged", allow_all_actions_for_schemas=[SCHEMA], allow_all_triggers_for_schemas=[SCHEMA])
    action = api.insert("actions", schema_id=api.schema_id, name="granted", function=NOOP)
    trigger = api.insert(
        "triggers",
        schema_id=api.schema_id,
        trigger_entity_id=api.entities["x_public"],
        name="granted",
        time="AFTER",
        on_insert=True,
        procedure=NOOP,
    )
    api.insert("role_allowed_actions", role_id=role, action_id=action)
    api.insert("role_allowed_triggers", role_id=role, trigger_id=trigger)
    api.role("all_privileges", allow_all_actions=True, allow_all_triggers=True)
    api.role("no_privileges")
    api.grants = lambda: {
        name: {key: role.get(key) for key in GRANTS} for name, role in api.dump()[SCHEMA]["roles"].items()
    }
    return api


def revoke_all(api):
    api.transaction(
        *(
            api.delete_op("roles", id)
            for (id,) in api.rows(f"select id from public.roles where schema_id=>name = '{SCHEMA}'")
        )
    )
    assert api.dump()[SCHEMA]["roles"] == {}


def test_zip_round_trip(grants):
    before = grants.grants()
    assert before["all_privileges"]["privilegedActions"]["all"]
    assert before["privileged"]["privilegedActions"] == {
        "all": False,
        "schemas": [SCHEMA],
        "refs": [{"schema": SCHEMA, "name": "granted"}],
    }
    files = grants.dump_zip()
    revoke_all(grants)
    check(grants.restore_zip(files))
    assert grants.grants() == before
    assert grants.dump_zip() == files


def test_json_round_trip(grants):
    before = grants.grants()
    dump = grants.dump()
    revoke_all(grants)
    check(grants.restore(dump))
    assert grants.grants() == before


def test_older_dumps(grants):
    """Grants used to be a list of cases. Zip archives could only have empty ones."""
    before = grants.grants()
    dump = grants.dump()
    roles = dump[SCHEMA]["roles"]
    action = {"schema": SCHEMA, "name": "granted"}
    trigger = {"schema": SCHEMA, "entity": {"schema": SCHEMA, "name": "x_public"}, "name": "granted"}
    roles["all_privileges"].update(privilegedActions=[["SPAAll"]], privilegedTriggers=[["SPTAll"]])
    roles["no_privileges"].update(privilegedActions=[], privilegedTriggers=[])
    roles["privileged"].update(
        privilegedActions=[["SPASchema", SCHEMA], ["SPAAction", action]],
        privilegedTriggers=[["SPTSchema", SCHEMA], ["SPTTrigger", trigger]],
    )
    revoke_all(grants)
    check(grants.restore(dump))
    assert grants.grants() == before

    files = grants.dump_zip()
    path = f"{SCHEMA}/roles/no_privileges.yaml"
    assert "privileged" not in files[path]
    files[path] += "privilegedActions: []\nprivilegedTriggers: []\n"
    check(grants.restore_zip(files))
    assert grants.grants() == before


@pytest.fixture
def denies(api, generated):
    api.role_id = api.role("limited")
    api.insert(
        "role_denied_user_views", role_id=api.role_id, user_view_schema_id=generated, user_view_name="listing"
    )
    return api


def assert_denied(api):
    resp = api.view_as("limited", f"{GENERATED}.listing")
    assert resp.status_code == 403, resp.text
    check(api.view_as("limited", f"{GENERATED}.other"))


def test_denied_generated_view_survives_restore(denies):
    assert_denied(denies)
    files = {**denies.dump_zip(), **denies.dump_zip(GENERATED)}
    dump = {**denies.dump(), **denies.dump(GENERATED)}

    for restore in [lambda: denies.restore_zip(files), lambda: denies.restore(dump)]:
        check(restore())
        assert_denied(denies)
        # Now without these schemas.
        denies.drop_schemas(SCHEMA, GENERATED)
        check(restore())
        assert_denied(denies)


def test_denied_view_survives_broken_generator(denies):
    ((id,),) = denies.rows(f"select id from public.user_view_generators where schema_id=>name = '{GENERATED}'")
    script = denies.dump(GENERATED)[GENERATED]["userViewsGeneratorScript"]["script"]
    broken = "export default function () { return {}; }"
    denies.transaction(denies.update_op("user_view_generators", id, script=broken))
    assert denies.rows(f"select id from public.user_views where schema_id=>name = '{GENERATED}'") == []
    denies.transaction(denies.update_op("user_view_generators", id, script=script))
    assert_denied(denies)


def test_unknown_denied_view_is_rejected(api):
    role = api.role("limited")
    deny = dict(role_id=role, user_view_schema_id=api.schema_id, user_view_name="secrets")
    resp = api.raw_transaction(api.insert_op("role_denied_user_views", **deny))
    assert resp.status_code != 200
    assert "secrets" in resp.text and "does not exist" in resp.text

    view = api.insert("user_views", schema_id=api.schema_id, name="secrets", query="select 1 as one")
    api.insert("role_denied_user_views", **deny)
    # Otherwise the renamed view would silently become visible.
    assert api.raw_transaction(api.update_op("user_views", view, name="renamed")).status_code != 200
    assert api.view_as("limited", f"{SCHEMA}.secrets").status_code == 403


def test_upgrade_keeps_denied_views(denies):
    old_table = [
        "alter table public.role_denied_user_views add column user_view_id integer"
        " references public.user_views on delete cascade deferrable",
        "update public.role_denied_user_views as d set user_view_id = uv.id from public.user_views as uv"
        " where uv.schema_id = d.user_view_schema_id and uv.name = d.user_view_name",
        "alter table public.role_denied_user_views alter column user_view_id set not null,"
        " drop column user_view_schema_id, drop column user_view_name",
    ]
    check(denies.cold_start(*old_table))
    assert_denied(denies)
    query = (
        "select user_view_schema_id=>name, user_view_name from public.role_denied_user_views"
        f" where role_id=>schema_id=>name = '{SCHEMA}'"
    )
    assert denies.rows(query) == [[GENERATED, "listing"]]
