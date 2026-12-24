# User view subscriptions

Send `realtimeRows: true` in the POST body of a named or anonymous view entries request. The initial response includes the usual view data and a `realtime` snapshot with a schema version, topic revisions and an optional opaque `cursor`. Keep the original wire rows until the next snapshot is applied. Each page, search and argument set has its own baseline.

The server omits the cursor for info-only requests, views without dependencies, views with `@realtime = false`, impersonation requests and baselines that cannot be cached. A client that receives only topics can use revision notifications and refetch over HTTP. Omit both the topics and cursor of an opted-out view while still observing the schema version.

## Connection

1. Send an authenticated `POST /views/realtime-ticket` for the same instance and account. Use the single-use ticket within 30 seconds.
2. Open `/views/realtime` as a WebSocket. Send the ticket as the first text frame within 10 seconds. Keep credentials out of the URL.
3. Send `{"topics":["…"],"cursors":["…"]}` with the union of all active topic IDs and cursors. Each message replaces the subscription. The legacy array of topic IDs remains valid. An empty array listens only for schema changes. Each subscription accepts up to 1800 topics and 256 cursors within 72 KiB.
4. The server sends the current schema and revisions on subscription and after relevant commits. Reload metadata and queries if the schema changes. For views without a cursor, a higher revision or an unknown topic (revision -1) requires an HTTP refresh. For views with a cursor, wait for a patch or fallback.
5. After applying a patch, resubscribe with the new snapshot. Each connection sends at most one patch per source cursor until it is removed from the subscription. This bounds outstanding work during editing. Reconnect with a fresh ticket and the last applied snapshots after disconnection. Connections expire after 15 minutes or at token expiry, whichever comes first.

## Row updates

A patch frame has `cursor` (the source cursor), `realtime` (the next snapshot) and `patch`. Discard frames for a cursor that is no longer active. Apply the following operations atomically.

- Start from a copy of the old page with the new `length`.
- For every `[destination, source]` in `moves`, read the original row at `source` and assign it at `destination`. Sources always refer to the unchanged baseline.
- Assign each `{index, row}` in `rows`. Replace `attributes`, `columnAttributes` and `argumentAttributes`. The server computes deferred row counts during refresh.
- Save the new snapshot only after successful application. On an invalid patch or a matching `{"fallback":"…"}` frame, refetch over HTTP.

## Incremental execution

The first read executes the requested view. OzmaDB plans subsequent reads from the SQL expression after applying permissions and chunk filters. It caches the request, ordered row fingerprints and, for supported views, a key-to-position index. Baselines expire after 20 minutes of inactivity and share a 64 MiB estimated budget.

Each refresh opens a fresh database context, checks the authenticated account, current permissions and read rate limits, and uses the original arguments, language and theme. For a registered user, a tracked view also observes an opaque account topic. Changes to that user's role, name, root status or enabled flag trigger a new access check even when the view does not read `public.users`. Changing the access context forces a complete read.

Identical requests for the same account, access context, baseline and revision range can share in-flight work or a result cached for one second. Each subscriber receives its own cursor. After a connection adopts the next cursor, its previous baseline can remain available for three seconds for overlapping reconnects. These short-lived entries share a separate 8 MiB budget.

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

Use one backend process per database for live updates. Direct SQL writes and writes from other processes do not publish to this feed. A topic notification can indicate activity on an entity even if the changed row is outside the visible result. Changes that depend only on time or external sources do not trigger notifications.

## Integration check

Use an isolated local instance with security disabled, PostgreSQL 18 or later, metrics enabled and no other subscribers. With Python and `websockets>=12`, run `python3 tests/realtime/check.py --port 5099 --metrics` from the repository root, substituting the instance's HTTP port. The check creates a temporary schema, applies WebSocket patches, compares each result with an independent full HTTP read, checks execution strategies and projected row counts, and removes the schema. Omit `--metrics` for a protocol-only check.
