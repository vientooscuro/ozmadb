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


def test_one_wake_up_takes_one_read_from_quota(client):
    writer = client()
    reader = client("limited")
    schema = "rta_" + uuid4().hex[:12]

    def tx(*ops):
        resp = writer.post("/transaction/", json={"operations": ops})
        assert resp.status_code == 200, resp.text
        return resp.json()["results"]

    def insert(entity_schema, table, **fields):
        return {"type": "insert", "entity": {"schema": entity_schema, "name": table}, "fields": fields}

    schema_id = tx(insert("public", "schemas", name=schema))[0]["id"]
    try:
        entity_id = tx(insert("public", "entities", name="notes", schema_id=schema_id))[0]["id"]
        tx(insert("public", "column_fields", entity_id=entity_id, name="note", type="string"))

        # 6 reads here, one for the ticket and one for the refresh leave a single read of the 9 allowed.
        views = []
        for i in range(6):
            body = {"query": f"select id, note, {i} as n from {schema}.notes order by id", "realtimeRows": True}
            resp = reader.post("/views/anonymous/entries", json=body)
            assert resp.status_code == 200, resp.text
            views.append(resp.json()["realtime"])

        with open_socket(reader) as ws:
            topics = {t for v in views for t in v["topics"]}
            ws.send(json.dumps({"topics": list(topics), "cursors": [v["cursor"] for v in views]}))
            ws.recv(timeout=10)
            tx(insert(schema, "notes", note="new"))
            patched = set()
            while len(patched) < 6:
                frame = json.loads(ws.recv(timeout=10))
                assert "fallback" not in frame
                if "patch" in frame:
                    patched.add(frame["cursor"])
        statuses = [reader.post("/views/realtime-ticket").status_code for _ in range(2)]
        assert statuses == [200, 429]
    finally:
        tx({"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": schema_id})
