from conftest import SCHEMA, check

ALLOW_ALL = {"allow_all_entities": True, "allow_all_insert": True, "allow_all_update": True, "allow_all_delete": True}


def test_allow_all_covers_children_and_abstract_parents(api):
    api.role("everything", **ALLOW_ALL)

    child = check(api.insert_as("everything", "a_child", {"name": "one", "extra": "two"}))
    concrete = check(api.insert_as("everything", "b_concrete", {"name": "three"}))
    assert api.rows(f"select name, extra from {SCHEMA}.a_child") == [["one", "two"]]

    for entity, entry in [("a_child", child), ("b_concrete", concrete)]:
        id = entry["result"]["value"]["id"]
        check(api.call_as("everything", "updateEntry", {"schema": SCHEMA, "name": entity}, id, {"name": "four"}))
        check(api.call_as("everything", "deleteEntry", {"schema": SCHEMA, "name": entity}, id))
        assert api.rows(f"select id from {SCHEMA}.{entity}") == []


def test_cold_start_with_allow_all(api):
    api.role("everything", **ALLOW_ALL)
    check(api.cold_start())
    check(api.insert_as("everything", "a_child", {"name": "one"}))
    check(api.insert_as("everything", "b_concrete", {"name": "one"}))


def test_allow_all_respects_explicit_parent(api):
    role = api.role("almost_everything", **ALLOW_ALL)
    parent = api.entities["z_parent"]
    api.insert("role_entities", role_id=role, entity_id=parent, allow_all_fields=True, select="true")

    for response in [api.client.get("/permissions"), api.cold_start()]:
        check(response)
        assert "ccess denied" in api.insert_as("almost_everything", "a_child", {"name": "one"}).text
        assert "ccess denied" in api.insert_as("almost_everything", "z_parent", {"name": "one"}).text
        check(api.insert_as("almost_everything", "x_public", {"title": "one"}))


def test_explicit_child_of_automatic_parent(api):
    role = api.role("child", **ALLOW_ALL)
    api.insert(
        "role_entities",
        role_id=role,
        entity_id=api.entities["a_child"],
        allow_all_fields=True,
        insert=True,
        check="true",
    )
    check(api.insert_as("child", "a_child", {"name": "one"}))
    # A row without `select` still hides the entity.
    api.insert("user_views", schema_id=api.schema_id, name="children", query=f"select extra from {SCHEMA}.a_child")
    assert api.view_as("child", f"{SCHEMA}.children").status_code == 403


def test_allow_all_does_not_cover_system_schemas(api):
    api.role("everything", **ALLOW_ALL)
    api.insert("user_views", schema_id=api.schema_id, name="users", query="select name from public.users")
    assert api.view_as("everything", f"{SCHEMA}.users").status_code == 403


def test_privileged_grants(api):
    """Grants are inherited, and elevate only the action or trigger they are given for."""
    add_secret = f"""export default async function () {{
  await OzmaDB.insertEntry({{ schema: '{SCHEMA}', name: 'y_secret' }}, {{ name: 'one' }});
}}"""
    action = api.insert("actions", schema_id=api.schema_id, name="add_secret", function=add_secret)
    trigger = api.insert(
        "triggers",
        schema_id=api.schema_id,
        trigger_entity_id=api.entities["x_public"],
        name="add_secret",
        time="AFTER",
        on_insert=True,
        procedure=add_secret,
    )
    granted = api.role("granted_parent")
    action_grant = api.insert("role_allowed_actions", role_id=granted, action_id=action)
    trigger_grant = api.insert("role_allowed_triggers", role_id=granted, trigger_id=trigger)
    for name in ["granted", "not_granted"]:
        role = api.role(name)
        api.insert(
            "role_entities",
            role_id=role,
            entity_id=api.entities["x_public"],
            allow_all_fields=True,
            insert=True,
            check="true",
            select="true",
        )
        if name == "granted":
            api.insert("role_parents", role_id=role, parent_id=granted)

    assert "ccess denied" in api.insert_as("not_granted", "x_public", {"title": "one"}).text
    check(api.insert_as("granted", "x_public", {"title": "one"}))
    assert api.rows(f"select name from {SCHEMA}.y_secret") == [["one"]]
    assert "ccess denied" in api.insert_as("granted", "y_secret", {"name": "two"}).text

    # Both inherited grants must disappear on the next request.
    api.transaction(
        api.delete_op("role_allowed_actions", action_grant),
        api.delete_op("role_allowed_triggers", trigger_grant),
    )
    assert "ccess denied" in api.insert_as("granted", "x_public", {"title": "two"}).text
    assert api.rows(f"select name from {SCHEMA}.y_secret") == [["one"]]


def test_changes_are_restricted_through_references(api):
    role = api.role("editor")
    restriction = "secret=>name = 'open'"
    api.insert(
        "role_entities",
        role_id=role,
        entity_id=api.entities["x_public"],
        allow_all_fields=True,
        select=restriction,
        update="true",
        delete="true",
        check="true",
    )
    names = ["open", "closed"]
    secrets = {name: api.insert("y_secret", SCHEMA, name=name) for name in names}
    for name in names:
        api.insert("x_public", SCHEMA, title=name, secret=secrets[name])

    where = f"from {SCHEMA}.z_parent where title <> 'nothing'"
    api.insert("role_entities", role_id=role, entity_id=api.entities["z_parent"], select="true")
    api.insert("z_parent", SCHEMA, name="one")
    check(api.call_as("editor", "runCommand", f"update {SCHEMA}.x_public set title = 'changed' {where}", {}))
    titles = f"select title from {SCHEMA}.x_public order by title"
    assert api.rows(titles) == [["changed"], ["closed"]]
    check(api.call_as("editor", "runCommand", f"delete from {SCHEMA}.x_public where title <> 'nothing'", {}))
    assert api.rows(titles) == [["closed"]]
