# Request path tests

They cover replacing terminated database connections, deferred row counts, arrays of references and migrations from a stale
state. Prepare the database and the server as described in `tests/workers/README.md`, then run:

```sh
uv run --with pytest --with httpx --with "psycopg[binary]" pytest tests/performance
```

`OZMADB_TEST_URL` and `OZMADB_TEST_DATABASE_URL` override the server and the database. The tests terminate all other
connections to the database, so don't run other suites on it at the same time.

The stale state test needs a second server for the same database, with a different port and
`"versionCheckIntervalMs": 60000` in the config. It is skipped unless `OZMADB_TEST_REPLICA_URL` points to that server.
