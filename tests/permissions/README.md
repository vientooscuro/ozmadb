# Permission tests

They cover role resolution, privileged reads, and role settings in schema dumps. They need a running server with security disabled (`disableSecurity`), and direct access to its database for the cold start and upgrade tests:

```sh
OZMADB_TEST_URL=http://127.0.0.1:5000 \
OZMADB_TEST_DATABASE_URL=postgresql://ozmadb:ozmadb@localhost:5432/ozmadb \
uv run --with pytest --with httpx --with "psycopg[binary]" pytest tests/permissions
```

Use a disposable database: the tests create and drop the schemas `perm_test` and `perm_test_generated`, and make the server rebuild its state from scratch.

## Previewing access changes

Before applying schema operations, send the same operations as root to
`POST /introspection/dry_run` in plan or full mode. For a resolved migration,
`permissionChanges.changes` lists each role, entity, optional field and its
`before` and `after` operation names. The report uses the entity API's
metadata permissions, including inherited roles and automatically granted
columns. An empty array indicates no operations. If `truncated` is true the
first 1,000 changes are shown. Review smaller batches before approving changes.
No report is returned when there is no migration or resolution fails.

This is a capability summary. Conditional access counts as possible access.
Changes to a row predicate that keep the same operation available, view denials,
and privileged action or trigger grants need separate review.
