# OzmaQL tests

End-to-end checks of queries, chunks and user-defined DDL against a running server.

Requirements:

- a server with `disableSecurity: true` in the instance config, so that HTTP requests run as root;
- direct access to its database, to check indexes and functions.

```sh
export OZMADB_TEST_URL=http://127.0.0.1:5000
export OZMADB_TEST_DATABASE_URL=postgresql://ozmadb:ozmadb@localhost:5432/ozmadb
uv run --with pytest --with httpx --with "psycopg[binary]" pytest tests/ozmaql
```

The tests create the schema `ozmaql_test` and delete it before the next run. Set `OZMADB_TEST_MAIN_FIELD_INDEXES=1`
if the server runs with `mainFieldSearchIndexes` enabled.
