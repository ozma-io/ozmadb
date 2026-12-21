# User view change notifications

Successful view info and entries responses include a `realtime` snapshot with the database schema version and a map of opaque dependency identifiers to revisions. Info-only responses have no data dependencies. Revisions are captured before query execution.

1. Send an authenticated `POST /views/realtime-ticket` using the same instance and credentials as the view request. The response contains a single-use ticket valid for 30 seconds.
2. Open a WebSocket at `/views/realtime`. Send the ticket as the first text frame within 10 seconds. Keep credentials out of the URL.
3. Send a JSON array containing the union of the dependency identifiers for all active views. Each array replaces the previous subscription. An empty array listens only for schema changes. Limit each connection to 1800 identifiers and each message to 64 KiB.
4. Compare the returned snapshot and subsequent notifications with each view's snapshot. A changed schema requires reloading metadata and queries. A higher revision or an unknown identifier (revision -1) requires refetching affected views. Never advance the local snapshot until the query succeeds.
5. Resend the subscription after fetching to cover changes concurrent with the query. Connections expire after 15 minutes. Reconnect with a fresh ticket and resubscribe.

The feed is shared by database connection within one OzmaDB process. Notifications are coalesced and emitted after successful commits. They reflect possible changes to root entities, including related writes, rather than changes to specific visible rows. Only the ordinary HTTP view request returns row data and applies the current permissions. Clients can observe activity on subscribed entities even when a particular changed row is outside their result set.

Use one backend process per database for live updates. Direct SQL writes and writes from other processes do not publish to this feed. Changes that depend only on time or external sources do not trigger notifications.
