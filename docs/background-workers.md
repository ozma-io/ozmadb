# Background workers

OzmaDB runs time triggers, action schedules and the HTTP outbox in background workers. They poll every enabled instance. A failing instance is retried after a growing delay of up to one minute and does not hold up the others.

## Time triggers

A trigger with `on_time_fields` gets a task for every row with a value in one of these fields. The queue is maintained by SQL triggers on the table, so it follows every change in the same transaction: the entries API, commands, `ON DELETE CASCADE` and plain SQL. A changed time schedules the trigger again, even if it has already run. Saving the same value does nothing.

The SQL triggers are created and updated by migrations. When time triggers are added or changed, the queue is updated for existing rows:

- rows with a time in the future are scheduled;
- rows with a time in the past are skipped, so a new trigger does not run for the whole history;
- triggers that have already run for a row do not run again.

Time triggers are not supported for system entities, such as those in the `public` schema. OzmaDB logs a warning about them.

A trigger or a scheduled action is cancelled after `OzmaDB:TimeTriggersWorker:MaxRunTime` (`00:10:00` by default). If OzmaDB is killed in the middle of a job, the job is started again a minute after this time has passed.

## Outbox

`OzmaDB.enqueueHttpRequest` saves a request in the current transaction, and the worker sends it after commit. The outcome is saved separately from the delivery, so conflicts with other transactions do not repeat a request.

Delivery is still at-least-once: if OzmaDB is killed after the request is sent and before the outcome is saved, the request is sent again. Pass an idempotency key if the receiver supports it.

## HTTP requests and conflicts

OzmaDB retries an API request from the start when its transaction conflicts with another one. After `OzmaDB.httpRequest` with any method except `GET`, `HEAD` and `OPTIONS` it returns the `concurrentUpdate` error instead, because the retry would send the request twice. Use the outbox for requests that change something.

The same applies to time triggers and scheduled actions, but any failed job, including one that failed because of a conflict, is started again after a delay. Requests that must not be repeated belong in the outbox.
