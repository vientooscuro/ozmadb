"""Checks which need tokens. The tests act as the token issuer of dev/config.realtime-auth-test.json."""

import base64
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

BASE_URL = os.environ.get("OZMADB_TEST_AUTH_URL")
ISSUER_PORT = 5097

pytestmark = pytest.mark.skipif(not BASE_URL, reason="OZMADB_TEST_AUTH_URL is not set")


@pytest.fixture(scope="module")
def key():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    numbers = key.public_key().public_numbers()

    def encode(value):
        raw = value.to_bytes((value.bit_length() + 7) // 8, "big")
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

    jwk = {"kty": "RSA", "use": "sig", "alg": "RS256", "kid": "test", "n": encode(numbers.n), "e": encode(numbers.e)}
    issuer = f"http://127.0.0.1:{ISSUER_PORT}"
    documents = {
        "/.well-known/openid-configuration": {"issuer": issuer, "jwks_uri": f"{issuer}/jwks"},
        "/jwks": {"keys": [jwk]},
    }

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps(documents[self.path]).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", ISSUER_PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield key
    server.shutdown()


@pytest.fixture
def client(key):
    clients = []

    def make(instance=None, lifetime=600):
        claims = {"sub": uuid4().hex, "azp": "test", "email": "owner@example.com", "exp": int(time.time()) + lifetime}
        token = jwt.encode(claims, key, algorithm="RS256", headers={"kid": "test"})
        headers = {"Authorization": f"Bearer {token}"}
        if instance:
            headers["X-OzmaDB-Instance"] = instance
        clients.append(httpx.Client(base_url=BASE_URL, headers=headers, timeout=60))
        return clients[-1]

    yield make
    for c in clients:
        c.close()


def open_socket(api):
    resp = api.post("/views/realtime-ticket")
    assert resp.status_code == 200, resp.text
    ws = connect(BASE_URL.replace("http:", "ws:") + "/views/realtime", close_timeout=1)
    ws.send(resp.json()["ticket"])
    return ws


def test_token_expiry_closes_normally(client):
    with open_socket(client(lifetime=4)) as ws:
        ws.send("[]")
        ws.recv(timeout=10)
        started = time.time()
        with pytest.raises(ConnectionClosed):
            ws.recv(timeout=15)
        assert ws.close_code == 1000
        assert time.time() - started < 8


def test_anonymous_user_gets_no_ticket(key):
    assert httpx.post(f"{BASE_URL}/views/realtime-ticket").status_code == 401


def test_other_region_is_refused(client):
    resp = client("moved").post("/views/realtime-ticket")
    assert resp.status_code == 422
    assert resp.json()["error"] == "invalidRegion"


LIMIT = 9


class Notes:
    """Creates views without spending the quota of the limited instance, which uses the same database."""

    def __init__(self, client):
        self.api = client()
        self.schema = "rta_" + uuid4().hex[:12]
        self.schema_id = self.tx(self.insert("public", "schemas", name=self.schema))
        entity_id = self.tx(self.insert("public", "entities", name="notes", schema_id=self.schema_id))
        self.tx(self.insert("public", "column_fields", entity_id=entity_id, name="note", type="string"))

    def tx(self, op):
        resp = self.api.post("/transaction/", json={"operations": [op]})
        assert resp.status_code == 200, resp.text
        return resp.json()["results"][0].get("id")

    def insert(self, schema, table, **fields):
        return {"type": "insert", "entity": {"schema": schema, "name": table}, "fields": fields}

    def add(self):
        self.tx(self.insert(self.schema, "notes", note="new"))

    def views(self, count, same=False):
        snapshots = []
        for i in range(count):
            query = f"select id, note, {0 if same else i} as n from {self.schema}.notes order by id"
            resp = self.api.post("/views/anonymous/entries", json={"query": query, "realtimeRows": True})
            assert resp.status_code == 200, resp.text
            snapshots.append(resp.json()["realtime"])
        return snapshots

    def close(self):
        entity = {"schema": "public", "name": "schemas"}
        self.tx({"type": "recursiveDelete", "entity": entity, "id": self.schema_id})


@pytest.fixture
def notes(client):
    notes = Notes(client)
    yield notes
    notes.close()


def subscribe(ws, views):
    topics = {t for v in views for t in v["topics"]}
    ws.send(json.dumps({"topics": list(topics), "cursors": [v["cursor"] for v in views]}))
    return json.loads(ws.recv(timeout=10))


def refreshes(ws, count):
    patched, fallbacks = {}, set()
    while len(patched) + len(fallbacks) < count:
        frame = json.loads(ws.recv(timeout=10))
        if "fallback" in frame:
            fallbacks.add(frame["fallback"])
        elif "patch" in frame:
            patched[frame["cursor"]] = frame["realtime"]
    return patched, fallbacks


def remaining(api):
    count = 0
    while api.post("/views/realtime-ticket").status_code == 200:
        count += 1
    return count


@pytest.mark.parametrize("cursors, same, units", [(10, False, 1), (16, False, 1), (17, False, 2), (40, False, 3), (40, True, 1)])
def test_refresh_cost_follows_queries(client, notes, cursors, same, units):
    reader = client("limited")
    views = notes.views(cursors, same)
    with open_socket(reader) as ws:
        subscribe(ws, views)
        notes.add()
        patched, fallbacks = refreshes(ws, cursors)
        assert len(patched) == cursors and not fallbacks
        assert remaining(reader) == LIMIT - 1 - units


def test_exhausted_quota_falls_back_and_keeps_the_socket(client, notes):
    reader = client("limited")
    views = notes.views(40)
    with open_socket(reader) as ws:
        for _ in range(LIMIT - 3):
            assert reader.post("/views/realtime-ticket").status_code == 200
        subscribe(ws, views)
        notes.add()
        patched, fallbacks = refreshes(ws, 40)
        assert (len(patched), len(fallbacks)) == (32, 8)

        notes.add()
        successors = list(patched.values())
        subscribe(ws, successors)
        assert refreshes(ws, 32) == ({}, {v["cursor"] for v in successors})
        assert "schema" in subscribe(ws, [])


def test_cursor_is_not_queried_twice_at_one_revision(client, notes):
    reader = client("limited")
    views = notes.views(3)
    cursors = {v["cursor"] for v in views}
    with open_socket(reader) as ws:
        subscribe(ws, views)
        notes.add()
        assert set(refreshes(ws, 3)[0]) == cursors
        for _ in range(LIMIT):
            subscribe(ws, [])
            subscribe(ws, views)
            assert refreshes(ws, 3) == ({}, cursors)
        # A new revision is worth a query again.
        subscribe(ws, [])
        notes.add()
        subscribe(ws, views)
        assert set(refreshes(ws, 3)[0]) == cursors
        assert remaining(reader) == LIMIT - 1 - 2
