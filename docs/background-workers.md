# Background workers

OzmaDB runs time triggers, action schedules and the HTTP outbox in background workers. They poll every enabled instance. A failing instance is retried after a growing delay of up to one minute and does not hold up the others.

## Time triggers

A trigger with `on_time_fields` gets a task for every row with a value in one of these fields. The queue is maintained by SQL triggers on the table, so it follows every change in the same transaction: the entries API, commands, `ON DELETE CASCADE`, `TRUNCATE` and plain SQL. A changed time schedules the trigger again, even if it has already run. Saving the same value does nothing.

The SQL triggers are created and updated by migrations. When time triggers of a table are added or changed, the queue is updated for its existing rows:

- rows with a time in the future are scheduled;
- rows with a time in the past are skipped, so a new trigger does not run for the whole history;
- triggers that have already run for a row do not run again.

A renamed trigger, or one moved to another schema or entity, counts as a new one. Its future tasks are scheduled again, but runs that are already due or waiting for a retry are dropped, and the record of earlier runs is deleted.

Time triggers are not supported for system entities: those in the `public` schema and in schemas from the preload file. Such a trigger is refused, unless `allow_broken` is set. Then its time fields are ignored, and its other events still work. When a database from an older version has such triggers, OzmaDB sets `allow_broken` for them at startup and logs a warning.

A trigger or a scheduled action is cancelled after `OzmaDB:TimeTriggersWorker:MaxRunTime` (`00:10:00` by default). If OzmaDB is killed in the middle of a job, the job is started again a minute after this time has passed.

## Outbox

`OzmaDB.enqueueHttpRequest` saves a request in the current transaction, and the worker sends it after commit. The outcome is saved separately from the delivery, so conflicts with other transactions do not repeat a request.

Delivery is still at-least-once: if OzmaDB is killed after the request is sent and before the outcome is saved, the request is sent again. Pass an idempotency key if the receiver supports it.

## HTTP requests and conflicts

OzmaDB retries an API request from the start when its transaction conflicts with another one. After `OzmaDB.httpRequest` with any method except `GET`, `HEAD` and `OPTIONS` it returns the `concurrentUpdate` error instead, because the retry would send the request twice. Use the outbox for requests that change something.

The same applies to time triggers and scheduled actions, but any failed job, including one that failed because of a conflict, is started again after a delay. Requests that must not be repeated belong in the outbox.
