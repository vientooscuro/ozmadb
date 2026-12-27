# Worker and side effect tests

They need PostgreSQL on `localhost:55439` with the role and database `ozmadb_worker_test`:

```sh
docker run -d --name ozmadb-worker-pg -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:55439:5432 postgres:16
docker exec -i ozmadb-worker-pg psql -U postgres <<SQL
create role ozmadb_worker_test login password 'ozmadb_worker_test';
create database ozmadb_worker_test owner ozmadb_worker_test;
\c ozmadb_worker_test
alter schema public owner to ozmadb_worker_test;
SQL

OZMADB_TEST_CONFIG=dev/config.worker-test.json tests/introspection/run_server.sh --background
uv run --with pytest --with httpx --with "psycopg[binary]" pytest tests/workers
```

The config also has an unreachable instance, so every worker test checks that it does not block the others.

Set `OZMADB_TEST_URL` and `OZMADB_TEST_DATABASE_URL` to use another server. The tests that need this config (slow and foreign instances, hanging callbacks) are skipped then, unless `OZMADB_TEST_SLOW_PORT` and `OZMADB_TEST_FOREIGN_PORT` are set to the ports of these instances (55441 and 55442 in the config). The test for slow instances waits for the next connection attempt, which may take a minute.
