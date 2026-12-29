# Realtime tests

`check.py` checks the refresh strategies on an isolated instance, see `docs/realtime.md`.

`test_realtime.py` checks errors, close frames, limits and shared refreshes. It uses the server and database of the
worker tests, see `tests/workers/README.md`. `OZMADB_TEST_URL` and `OZMADB_TEST_DATABASE_URL` select others.
It leaves unused tickets behind for 30 seconds.

```sh
uv run --with pytest --with httpx --with "psycopg[binary]" --with "websockets>=12" pytest tests/realtime/test_realtime.py
```

For the external SQL test only, start the isolated server with a short interval.
Use the default interval for other tests so periodic frames don't interfere with assertions.

```sh
OzmaDB__Realtime__ReconcileSeconds=2 OZMADB_TEST_CONFIG=dev/config.worker-test.json tests/introspection/run_server.sh --background
OZMADB_TEST_RECONCILE=1 uv run --with pytest --with httpx --with "psycopg[binary]" --with "websockets>=12" pytest tests/realtime/test_realtime.py -k external_sql
tests/introspection/run_server.sh --stop
```

`test_auth.py` checks token expiry, regions and read limits. It issues tokens itself, so it needs a server with
security enabled.

```sh
OZMADB_TEST_CONFIG=dev/config.realtime-auth-test.json tests/introspection/run_server.sh --background
OZMADB_TEST_AUTH_URL=http://127.0.0.1:5099 uv run --with pytest --with httpx --with "pyjwt[crypto]" \
    --with "websockets>=12" pytest tests/realtime/test_auth.py
```

Restart the server before every run: each run has a new signing key and the server caches the old one. Stop it before
running the worker tests on the same database, as its outbox worker has HTTP disabled.

`feeds.fsx` checks sharing and eviction of feeds with `dotnet fsi --lib:<host build output> tests/realtime/feeds.fsx`.
