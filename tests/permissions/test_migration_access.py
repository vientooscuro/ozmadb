"""Role grants across committed migrations and root-only migration previews."""

from conftest import SCHEMA, check


def preview(api, operation):
    body = check(api.client.post("/introspection/dry_run", json={"operations": [operation], "mode": "plan"}))
    assert body["ok"], body
    report = body["permissionChanges"]
    assert not report["truncated"]
    return [
        change for change in report["changes"]
        if change["role"]["schema"] == SCHEMA and change["entity"]["schema"] == SCHEMA
    ]


def test_new_column_reports_inherited_and_automatic_access(api):
    api.role("automatic", allow_all_entities=True)
    reader = api.role("reader")
    api.insert("role_entities", role_id=reader, entity_id=api.entities["x_public"], allow_all_fields=True, select="true")
    api.insert("role_parents", role_id=api.role("child"), parent_id=reader)
    api.role("empty")
    column = api.insert_op(
        "column_fields", entity_id=api.entities["x_public"], name="new_title", type="string", is_nullable=True
    )
    changes = preview(api, column)
    assert sorted(c["role"]["name"] for c in changes) == ["automatic", "child", "reader"]
    for change in changes:
        assert change["entity"]["name"] == "x_public"
        assert change["field"] == "new_title"
        assert change["before"] == []
        assert change["after"] == ["select"]
    # A plan does not commit its schema change.
    assert preview(api, column) == changes


def test_warm_named_view_tracks_same_role_revocation_and_regrant(api):
    role = api.role("reader", allow_all_entities=True)
    api.insert("user_views", schema_id=api.schema_id, name="listing", query=f"select title from {SCHEMA}.x_public")
    view = f"{SCHEMA}.listing"
    for _ in range(2):
        check(api.view_as("reader", view))

    revoke = api.update_op("roles", role, allow_all_entities=False)
    assert any(
        c["entity"]["name"] == "x_public" and c.get("field") == "title"
        and c["before"] == ["select"] and c["after"] == []
        for c in preview(api, revoke)
    )
    check(api.view_as("reader", view))
    api.transaction(revoke)
    assert api.view_as("reader", view).status_code == 403
    api.transaction(api.update_op("roles", role, allow_all_entities=True))
    check(api.view_as("reader", view))
