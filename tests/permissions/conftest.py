import io
import os
import zipfile
from contextlib import contextmanager

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5000")
DATABASE_URL = os.environ.get("OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb:ozmadb@localhost:5432/ozmadb")
SCHEMA = "perm_test"
GENERATED = "perm_test_generated"

GENERATOR = "export default function () { return { listing: 'select 1 as one', other: 'select 2 as two' }; }"

AS_ROLE = """export default async function ({ role, op, args }) {
  return { value: await OzmaDB.pretendRole({ schema: '%s', name: role }, () => OzmaDB[op](...args)) };
}""" % SCHEMA


def check(resp):
    assert resp.status_code == 200, f"{resp.request.method} {resp.request.url}: {resp.status_code} {resp.text}"
    return resp.json() if resp.content else None


class Api:
    def __init__(self, client):
        self.client = client

    def raw_transaction(self, *operations):
        return self.client.post("/transaction/", json={"operations": list(operations)})

    def transaction(self, *operations):
        return check(self.raw_transaction(*operations))["results"]

    @staticmethod
    def insert_op(name, schema="public", /, **fields):
        return {"type": "insert", "entity": {"schema": schema, "name": name}, "fields": fields}

    @staticmethod
    def update_op(name, id, /, **fields):
        return {"type": "update", "entity": {"schema": "public", "name": name}, "id": id, "fields": fields}

    @staticmethod
    def delete_op(name, id):
        return {"type": "delete", "entity": {"schema": "public", "name": name}, "id": id}

    def insert(self, name, schema="public", /, **fields):
        return self.transaction(self.insert_op(name, schema, **fields))[0]["id"]

    def rows(self, query):
        body = check(self.client.get("/views/anonymous/entries", params={"__query": query}))
        return [[v["value"] for v in row["values"]] for row in body["result"]["rows"]]

    def view_as(self, role, view, args=None):
        """Response of a named view, read with permissions of the role."""
        body = {"args": args or {}, "pretendRole": {"schema": SCHEMA, "name": role}}
        return self.client.post(f"/views/by_name/{view.replace('.', '/')}/entries", json=body)

    def anonymous_as(self, role, query, args=None):
        """Response of an anonymous query sent by a user, which can't use superuser roles."""
        body = {"query": query, "args": args or {}, "pretendRole": {"schema": SCHEMA, "name": role}}
        return self.client.post("/views/anonymous/entries", json=body)

    def call_as(self, role, op, *args):
        """Response of an action that makes a single API call with permissions of the role."""
        body = {"role": role, "op": op, "args": args}
        return self.client.post(f"/actions/{SCHEMA}/as_role/run", json=body)

    def insert_as(self, role, entity, fields):
        return self.call_as(role, "insertEntry", {"schema": SCHEMA, "name": entity}, fields)

    def dump(self, schema=SCHEMA):
        resp = self.client.get("/layouts", params={"schema": schema}, headers={"Accept": "application/json"})
        return check(resp)["schemas"]

    def restore(self, dump, **params):
        return self.client.put("/layouts", params=params, json=dump)

    def dump_zip(self, schema=SCHEMA):
        resp = self.client.get("/layouts", params={"schema": schema}, headers={"Accept": "application/zip"})
        assert resp.status_code == 200, resp.text
        with zipfile.ZipFile(io.BytesIO(resp.content)) as archive:
            return {name: archive.read(name).decode() for name in archive.namelist()}

    def restore_zip(self, files):
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            for name, content in files.items():
                archive.writestr(name, content)
        return self.client.put("/layouts", content=stream.getvalue(), headers={"Content-Type": "application/zip"})

    def role(self, name, **fields):
        return self.insert("roles", schema_id=self.schema_id, name=name, **fields)

    def drop_schemas(self, *names):
        for name in names:
            for (id,) in self.rows(f"select id from public.schemas where name = '{name}'"):
                self.transaction(
                    {"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": id}
                )

    def cold_start(self, *statements):
        """Runs the statements, and makes the server load the instance as if it was just upgraded."""
        with psycopg.connect(DATABASE_URL) as conn:
            for statement in statements:
                conn.execute(statement)
            conn.execute("delete from public.state where name = 'StateVersion'")
        return self.client.get("/permissions")


@pytest.fixture(scope="session")
def client():
    with httpx.Client(base_url=BASE_URL, timeout=120) as client:
        yield client


@contextmanager
def make_api(client):
    api = Api(client)
    api.drop_schemas(SCHEMA, GENERATED)
    api.schema_id = api.insert("schemas", name=SCHEMA)
    api.insert("actions", schema_id=api.schema_id, name="as_role", function=AS_ROLE)

    def entity(name, /, parent_id=None, is_abstract=False, **columns):
        id = api.insert(
            "entities", schema_id=api.schema_id, name=name, parent_id=parent_id, is_abstract=is_abstract
        )
        for column, type in columns.items():
            api.insert("column_fields", entity_id=id, name=column, type=type, is_nullable=True)
        return id

    api.entities = {}
    api.entities["y_secret"] = entity("y_secret", name="string", code="string")
    api.entities["x_public"] = entity("x_public", title="string", secret=f"reference({SCHEMA}.y_secret)")
    # Children are sorted before their parents.
    api.entities["z_parent"] = entity("z_parent", name="string", hidden="string")
    api.entities["a_child"] = entity("a_child", parent_id=api.entities["z_parent"], extra="string")
    api.entities["n_abstract"] = entity("n_abstract", is_abstract=True, name="string")
    api.entities["b_concrete"] = entity("b_concrete", parent_id=api.entities["n_abstract"], extra="string")
    yield api
    api.drop_schemas(SCHEMA, GENERATED)


@pytest.fixture
def api(client):
    with make_api(client) as api:
        yield api


@pytest.fixture
def generated(api):
    """A schema where all user views are generated."""
    id = api.insert("schemas", name=GENERATED)
    api.insert("user_view_generators", schema_id=id, script=GENERATOR)
    return id
