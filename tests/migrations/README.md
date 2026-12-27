# Migration tests

`test_registry.py` checks signatures in `public.user_functions`. It uses the server and database of the worker tests,
see `tests/workers/README.md`. `OZMADB_TEST_URL` and `OZMADB_TEST_DATABASE_URL` select others. Startup checks need
`OZMADB_TEST_RESTART`, a shell command which restarts the server and returns when it accepts connections.
Without it they are skipped.

```sh
uv run --with pytest --with httpx --with "psycopg[binary]" pytest tests/migrations
```

`recovery.sh` checks recovery of missing functions in Docker, `protected-functions.fsx` checks migration plans.
Their first lines describe how to run them.
