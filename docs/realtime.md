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

The server caches requests and ordered row fingerprints for up to 20 minutes of inactivity within a 64 MiB estimated budget. Each refresh uses a fresh database context, the authenticated account, current read permissions and read rate limits. The original query is executed again. The wire delta reduces transfer volume but does not make SQL execution incremental.

Use one backend process per database for live updates. Direct SQL writes and writes from other processes do not publish to this feed. A topic notification can indicate activity on an entity even if the changed row is outside the visible result. Changes that depend only on time or external sources do not trigger notifications.
