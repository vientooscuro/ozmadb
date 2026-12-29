# Background workers

OzmaDB runs time triggers, action schedules and the HTTP outbox in background workers. They poll every enabled instance. If `OzmaDB:HomeRegion` is set, instances of other regions are skipped, as in the HTTP API.

Up to `MaxParallelInstances` instances are processed at the same time, and jobs of one instance run one after another. An instance with many jobs lets the others go first after `MaxBatchPerConnection` jobs or 10 seconds. A running job is not interrupted for that, so raise the limit if many instances have slow jobs. A failing instance is retried after a growing delay of up to one minute and does not hold up the others.

An instance without jobs is polled less and less often, down to once in `MaxIdlePollDelayMs`. This is also the longest time a new job waits for an idle worker.

These settings belong to `OzmaDB:OutboxWorker` and `OzmaDB:TimeTriggersWorker`, for each worker separately:

| Setting | Default |
|---|---|
| `PollDelayMs` | 1000 |
| `MaxIdlePollDelayMs` | 5000 |
| `MaxBatchPerConnection` | 64 |
| `MaxParallelInstances` | 16 |

## Time triggers

A trigger with `on_time_fields` gets a task for every row with a value in one of these fields. The queue is maintained by SQL triggers on the table, so it follows every change in the same transaction: the entries API, commands, `ON DELETE CASCADE`, `TRUNCATE` and plain SQL. A changed time schedules the trigger again, even if it has already run. Saving the same value does nothing.

The SQL triggers are created and updated by migrations. When time triggers of a table are added or changed, the queue is updated for its existing rows:

- rows with a time in the future are scheduled;
- rows with a time in the past are skipped, so a new trigger does not run for the whole history;
- triggers that have already run for a row do not run again.

A renamed trigger, or one moved to another schema or entity, counts as a new one. Its future tasks are scheduled again, but runs that are already due or waiting for a retry are dropped, and the record of earlier runs is deleted.

Time triggers are not supported for system entities: those in the `public` schema and in schemas from the preload file. Such a trigger is refused, unless `allow_broken` is set. Then its time fields are ignored, and its other events still work. When a database from an older version has such triggers, OzmaDB sets `allow_broken` for them at startup and logs a warning.

Each instance checks for a due scheduled action before taking a ninth consecutive time trigger. This bounds the number of intervening jobs, not their duration. The histogram `ozmadb_time_job_lag_seconds` records age at claim by queue, including retry delays. Daily schedules still use the current database day and do not backfill missed days.

A worker locks and checks the claimed row version again in the job transaction. Deleting or rescheduling the underlying event before that check cancels the old run. Once execution starts, concurrent changes to the task wait for the transaction to finish. Use the outbox for external effects.

A trigger or a scheduled action is cancelled after `OzmaDB:TimeTriggersWorker:MaxRunTime` (`00:10:00` by default). If OzmaDB is killed in the middle of a job, the job is started again a minute after this time has passed.

### Failed jobs

The original trigger deadline stays in `due_at`, including on retries and in the fired history. The queue uses `locked_until` both for active leases and for retry delays. Only persisted failures increment `attempts`, so a crash during the final attempt leaves it eligible for recovery after lease expiry.

A failed job is rolled back and started again after 5 seconds, then 10, and so on up to 5 minutes. After `OzmaDB:TimeTriggersWorker:MaxAttempts` attempts (100 by default, about 6 hours) OzmaDB logs an error and gives up. The last error stays in `last_error`:

- **Time triggers.** The task stays in `public.time_trigger_tasks` and is not started any more. Change the time in the row to schedule it again. To retry all such tasks after fixing the cause, run `UPDATE public.time_trigger_tasks SET attempts = 0, locked_until = NULL WHERE attempts >= 100` in the database.
- **Daily schedules.** Only the current run is given up: `last_run_at` is set, `attempts` is reset, and the schedule runs again at its next time. A long outage never stops a daily schedule for good. To repeat the run earlier, clear `last_run_at`.
- **One-time schedules.** The schedule is disabled, and `last_run_at` stays empty. Set `is_enabled` to `true` to start it again.

## Outbox

`OzmaDB.enqueueHttpRequest` saves a request in the current transaction, and the worker sends it after commit. The outcome is saved separately from the delivery, so conflicts with other transactions do not repeat a request.

Delivery is still at-least-once: if OzmaDB is killed after the request is sent and before the outcome is saved, the request is sent again. Pass an idempotency key if the receiver supports it. During a normal shutdown OzmaDB finishes the current request first, so give it at least 30 seconds to stop (`docker stop` waits only 10 by default).

By default, 4xx responses are final except 408, 425 and 429. Set `OzmaDB:OutboxWorker:RetryClientErrors` to true to retry all 4xx responses as in earlier versions. Other non-2xx statuses and transport failures are retried regardless of method. By default there are up to 5 retries (`maxRetries` in the call, `OzmaDB:JavaScript:Outbox:MaxRetries` in the config), and the delay grows from 5 seconds to 5 minutes. Pass `maxRetries: 0` for a request that must not be repeated after a timeout or an error.

The action from `onResponse` runs in its own transaction after the last attempt. If it fails, its changes are rolled back and the error is saved to `callback_error`. A transaction conflict can restart the action if it has not sent unsafe HTTP requests. An action is cancelled after `OzmaDB:OutboxWorker:CallbackMaxRunTime` (`00:10:00` by default), and during shutdown after `OzmaDB:OutboxWorker:ShutdownGracePeriod` (`00:00:20` by default, counted from the start of the shutdown). A cancelled action counts as failed. The request is not sent again in any of these cases. Callbacks have an independent worker with its own parallelism budget using the same worker settings. Completion order may differ from delivery order.

After delivery commits, a non-null `locked_until` marks a pending callback. The response is stored up to the configured HTTP response limit with NUL characters removed, then shortened to 4,000 characters after the callback. A crash before callback commit leaves it available after lease expiry (maximum runtime plus one minute). Use `messageId` to deduplicate external effects across restarts. Completed messages from older versions with no lease are never replayed automatically.

Set `OzmaDB:OutboxWorker:PayloadRetentionDays` to a positive number to enable hourly redaction. Default 0 preserves existing data. The worker clears URLs, headers, bodies, callback arguments and error details in batches of 500 after the retention period from callback completion or delivery without a callback. Status, timestamps, attempts and error markers remain. Pending callbacks and deliveries are excluded.

## HTTP requests

`OzmaDB.httpRequest` retries timeouts, connection errors and the statuses 429 and 5xx up to `OzmaDB:JavaScript:Http:MaxRetries` times (2 by default), but only for `GET`, `HEAD` and `OPTIONS`. Other methods are sent once, because the receiver may have handled a request that looks failed. Pass `retries` to retry them too, up to the same limit.

A response may take up to `OzmaDB:JavaScript:Http:MaxResponseBytes` after decompression (10 MiB by default). `httpRequest` fails if it is larger. The outbox cuts the body instead, because sending the request again would not help.

## Conflicts

OzmaDB retries an API request from the start when its transaction conflicts with another one. After `OzmaDB.httpRequest` with any method except `GET`, `HEAD` and `OPTIONS` it returns the `concurrentUpdate` error instead, because the retry would send the request twice. Use the outbox for requests that change something.

The same applies to time triggers and scheduled actions, but any failed job, including one that failed because of a conflict, is started again after a delay. Requests that must not be repeated belong in the outbox.

## Events

`OzmaDB.writeEvent` and failed requests write to `public.events` even if the transaction is rolled back. Events from an attempt that is retried because of a conflict are dropped, since the next attempt writes them again.

`OzmaDB:JavaScript:Events:SampleRate` sets the share of `writeEvent` and `writeEventSync` calls to keep. In events written outside of the transaction, a field longer than `OzmaDB:EventLogger:MaxFieldLength` characters (16384 by default) is replaced with `{"truncated": true, "value": "..."}`, where `value` is the beginning of the original JSON.
