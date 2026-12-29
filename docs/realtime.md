# User view subscriptions

Send `realtimeRows: true` in the POST body of a named or anonymous view entries request. The initial response includes the usual view data and a `realtime` snapshot with a schema version, topic revisions and an optional opaque `cursor`. Keep the original wire rows until the next snapshot is applied. Each page, search and argument set has its own baseline.

The server omits the cursor for info-only requests, views without dependencies, views with `@realtime = false`, impersonation requests and baselines that cannot be cached. A client that receives only topics can use revision notifications and refetch over HTTP. Omit both the topics and cursor of an opted-out view while still observing the schema version.

## Connection

1. Send an authenticated `POST /views/realtime-ticket` for the same instance and account. Use the single-use ticket within 30 seconds. A database can have 1,024 unused tickets and the process 16,384. Beyond that the request fails with status 429 and the `rateExceeded` error, retry it later.
2. Open `/views/realtime` as a WebSocket. Send the ticket as the first text frame within 10 seconds. Keep credentials out of the URL.
3. Send `{"topics":["…"],"cursors":["…"]}` with the union of all active topic IDs and cursors. Each message replaces the subscription. The legacy array of topic IDs remains valid. An empty array listens only for schema changes. Each subscription accepts up to 1800 topics and 256 cursors within 72 KiB.
4. The server sends the current schema and revisions on subscription and after relevant commits. Reload metadata and queries if the schema changes. For views without a cursor, a higher revision or an unknown topic (revision -1) requires an HTTP refresh. For views with a cursor, wait for a patch or fallback.
5. After applying a patch, resubscribe with the new snapshot. Each connection sends at most one patch per source cursor until it is removed from the subscription. This bounds outstanding work during editing. A cursor removed and added back while the revisions are the same as in the last answer gets a fallback without a query. Reconnect with a fresh ticket and the last applied snapshots after disconnection. Connections expire after 15 minutes or at token expiry, whichever comes first.

The server ends a connection with a close frame. Code 1000 means a planned expiry, 1008 an invalid ticket or subscription message, and 1011 an internal error. Reconnect with a fresh ticket in all cases, with a growing delay unless the code is 1000. Code 1006 means that the connection was lost without a close frame.

## Row updates

A patch frame has `cursor` (the source cursor), `realtime` (the next snapshot) and `patch`. Discard frames for a cursor that is no longer active. Apply the following operations atomically.

- Start from a copy of the old page with the new `length`.
- For every `[destination, source]` in `moves`, read the original row at `source` and assign it at `destination`. Sources always refer to the unchanged baseline.
- Assign each `{index, row}` in `rows`. Replace `attributes`, `columnAttributes` and `argumentAttributes`. The server computes deferred row counts during refresh.
- Save the new snapshot only after successful application. On an invalid patch or a matching `{"fallback":"…"}` frame, refetch over HTTP.

## Incremental execution

The first read executes the requested view. OzmaDB plans subsequent reads from the SQL expression after applying permissions and chunk filters. It caches the request, ordered row fingerprints and, for supported views, a key-to-position index. Baselines expire after 20 minutes of inactivity. The estimated budget is 64 MiB per database. A database using more than 16 MiB also needs room in the 256 MiB budget of the process. A view which doesn't fit gets no cursor.

A commit can make several cursors of a connection stale. The server refreshes them in one database context for each language and theme, so their patches come from the same database snapshot. Each started group of 16 cursors that need a query takes one read from the rate limit, so an ordinary page takes one per commit. Results shared with another subscription are free. When the limit is reached, the remaining cursors get fallbacks and the connection stays open. If a refresh fails, its cursor gets a fallback and the remaining cursors continue in a new context. Each context checks the authenticated account, current permissions and read rate limits, and uses the original arguments, language and theme. For a registered user, a tracked view also observes an opaque account topic. Changes to that user's role, name, root status or enabled flag trigger a new access check even when the view does not read `public.users`. Changing the access context forces a complete read.

Identical requests for the same account, access context, baseline and revision range can share in-flight work or a result cached for one second. Each subscriber receives its own cursor. After a connection adopts the next cursor, its previous baseline can remain available for three seconds for overlapping reconnects. These short-lived entries have a separate 8 MiB budget per database.

Committed writes record row IDs, assigned columns and the keys needed by active subscriptions. These details stay on the server. The planner chooses the following strategies.

| Strategy | Work performed |
| --- | --- |
| `skip` | No projected rows are needed, for example when the assigned column is unused or the changed row is outside a stable page. Dynamic attributes can still require SQL. |
| `row` | Restrict the original projection to affected main IDs. |
| `related` | Use the referencing columns of a many-to-one join to refresh owners of changed records. |
| `aggregate` | Recompute affected groups or parent rows of correlated subqueries, including both keys when a record moves. Supported group keys are a single projected integer, reference or boolean column, including null. |
| `page` | Read ordered keys with the original filter, offset and limit, then project only changed or newly visible rows. |
| `full` | Recompute the complete requested result and diff it against the baseline. The patch still travels over the WebSocket. |
| `shared` | Reuse an equivalent refresh from another subscription. |

For supported realtime pages with a limit or offset, OzmaDB appends the main ID or group key to the sort order when needed. This resolves ties consistently across the initial read and subsequent key scans. Without an explicit order, unpaged views preserve the relative order of surviving rows. For a fixed order across realtime and ordinary HTTP reads, specify a unique order in the query.

Key scans may still evaluate filters, joins, aggregates and sorting across many records. A requested `request_lines_number()` count is reused while membership stays unchanged and recomputed when membership may change or the initial count was deferred.

Window functions, `distinct`, set operations, unsupported joins or aggregates, volatile expressions and ambiguous keys can require a complete read. The same applies if a dependency cannot be mapped to specific rows, a cascade lacks row details, or the revision history is incomplete. Per database the feed retains up to 4,096 row changes. A transaction or refresh spanning more than 512 changes can lose row-level detail. Each root tracks up to 16 key columns for 20 minutes after use. Updating a tracked group or parent key requires PostgreSQL 18 or later for `returning old` to supply the previous value. Without that value the affected view uses a complete read.

The Prometheus counters `ozmadb_realtime_refresh_total` and `ozmadb_realtime_projected_rows_total` have a `strategy` label. Projected rows exclude key scans, counts and attribute queries. A zero count therefore does not imply zero database work.

Direct SQL writes do not publish to the feed. A topic notification can indicate activity on an entity even if the changed row is outside the visible result. Changes that depend only on time or external sources do not trigger notifications.

## Periodic reconciliation

A connected socket asks for a full HTTP read every `OzmaDB:Realtime:ReconcileSeconds`
(default 300 seconds, capped at 900, set to 0 to disable). The first tick is staggered
between 80% and 100% of the interval. This catches changes missing from local history,
including external SQL writes. Topic-only subscriptions receive revision -1 and cursors
receive a fallback, using the existing protocol. A cursor with an outstanding reply waits
for acknowledgement. Schema-only subscriptions require no extra reads. The feed's actual
revisions stay unchanged. Allow roughly one additional HTTP read per visible subscribed
view per interval. A hidden tab, editing or frequent reconnects can delay the read.
The periodic check does not replace routing tickets and writes to the correct process.

## Several backend processes

The feed, topic IDs, tickets and baselines live in the memory of one process, and nothing synchronizes them between processes. Redis settings do not change this. Route all requests for a database, both HTTP and WebSocket, to the same process. Routing by instance name is enough. Routing by client is not: a write handled by another process never reaches the subscribers of this one, even if every client always talks to the same process.

Without such routing:

- a ticket issued by one process is unknown to another, which closes the connection with code 1008;
- topic IDs and cursors from another process are unknown, so clients refetch over HTTP;
- views miss writes made through other processes until reconciliation or another full reload.

After a restart or a switch to another process clients get unknown topics or fallbacks and refetch, so no manual action is needed. All connections to one database inside a process share its feed regardless of the credentials. A feed is dropped when neither a cached database context nor a connection uses it.

Sharing this state is deliberately deferred. A possible design derives topic IDs from a keyed hash of the schema version and entity, and publishes revision increments of each commit over Redis or `NOTIFY`. Row history can stay local with `full` as the fallback.

## Integration check

Use an isolated local instance with security disabled, PostgreSQL 18 or later, metrics enabled and no other subscribers. With Python and `websockets>=12`, run `python3 tests/realtime/check.py --port 5099 --metrics` from the repository root, substituting the instance's HTTP port. The check creates a temporary schema, applies WebSocket patches, compares each result with an independent full HTTP read, checks execution strategies and projected row counts, and removes the schema. Omit `--metrics` for a protocol-only check.
