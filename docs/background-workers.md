# Background workers

OzmaDB runs time triggers, action schedules and the HTTP outbox in background workers. They poll every enabled instance. A failing instance is retried after a growing delay of up to one minute and does not hold up the others.

## Time triggers

A trigger with `on_time_fields` gets a task for every row with a value in one of these fields. Tasks are updated when a row is inserted, updated or deleted through the API, including `OzmaDB.insertEntry` and similar JavaScript calls.

Tasks are **not** updated by:

- OzmaQL commands (`INSERT`, `UPDATE` and `DELETE` run through the commands API or `OzmaDB.runCommand`);
- rows deleted by `ON DELETE CASCADE`.

Use the entries API to change rows with time triggers. A trigger must also be ready to run for a row that was deleted by a cascade.

A trigger or a scheduled action is cancelled after `OzmaDB:TimeTriggersWorker:MaxRunTime` (`00:10:00` by default). If OzmaDB is killed in the middle of a job, the job is started again a minute after this time has passed.

## Outbox

`OzmaDB.enqueueHttpRequest` saves a request in the current transaction, and the worker sends it after commit. The outcome is saved separately from the delivery, so conflicts with other transactions do not repeat a request.

Delivery is still at-least-once: if OzmaDB is killed after the request is sent and before the outcome is saved, the request is sent again. Pass an idempotency key if the receiver supports it.

## HTTP requests and conflicts

OzmaDB retries an API request from the start when its transaction conflicts with another one. After `OzmaDB.httpRequest` with any method except `GET`, `HEAD` and `OPTIONS` it returns the `concurrentUpdate` error instead, because the retry would send the request twice. Use the outbox for requests that change something.

The same applies to time triggers and scheduled actions, but any failed job, including one that failed because of a conflict, is started again after a delay. Requests that must not be repeated belong in the outbox.
