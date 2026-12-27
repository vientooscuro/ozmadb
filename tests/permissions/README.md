# Permission tests

They cover role resolution, privileged reads, and role settings in schema dumps. They need a running server with security disabled (`disableSecurity`), and direct access to its database for the cold start and upgrade tests:

```sh
OZMADB_TEST_URL=http://127.0.0.1:5000 \
OZMADB_TEST_DATABASE_URL=postgresql://ozmadb:ozmadb@localhost:5432/ozmadb \
uv run --with pytest --with httpx --with "psycopg[binary]" pytest tests/permissions
```

Use a disposable database: the tests create and drop the schemas `perm_test` and `perm_test_generated`, and make the server rebuild its state from scratch.
