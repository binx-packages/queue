# queue

Background jobs for [BinX](https://github.com/binx-lang/compiler) that survive restarts: kept in PostgreSQL by default, in SQLite, in MySQL or MariaDB ([queue-mysql](https://github.com/binx-packages/queue-mysql)), in Redis ([queue-redis](https://github.com/binx-packages/queue-redis)), on a message broker (Amazon SQS, Beanstalkd, RabbitMQ or NATS JetStream, each its own package), in memory for tests, or in any store a backend package gives. Written in BinX.

```sh
binx add github.com/binx-packages/queue
```

```binx
import json
import queue

type Order {
  id: Int
  email: String
}

fn send_receipt(j: queue.Job) -> ! {
  let order: Order? = json.decode(j.payload)
  match order {
    some(o) -> print("receipt for order {o.id} sent to {o.email}")
    none -> return Invalid("not an order: {j.payload}")
  }
}

fn main() -> ! {
  let jobs = queue.on_postgres("postgres://shop:secret@localhost:5432/shop")?

  // Where the order is taken:
  queue.push(jobs, queue.job("send_receipt", json.encode(Order(1042, "lea@example.com"))))?

  // In the worker program (or the same one):
  queue.worker(jobs).handle("send_receipt", send_receipt).run()?
}
```

What it does, in short:

- **Jobs are kept until they're done**, so they survive a restart, a deploy and a crash. On PostgreSQL, a job pushed inside a transaction exists only if the transaction commits.
- **Workers wake the moment a job is pushed**, and two workers never take the same job.
- **A failed job is tried again later**, waiting longer each time, or as you say (`backoff`, `retry_until`, `max_errors`). One that keeps failing is set aside as dead, never lost.
- **Unique jobs, delays, priorities, time limits, several queues**, served in order or side by side.
- **Chains, batches and workflows**: jobs that run one after the other, together, or as a graph of dependencies.
- **Limits** across every worker: so many jobs a second, so many at once, a pause after errors; **without overlapping**, **in sequence**, and **grouped** jobs.
- **Middleware, events, results and progress**, **schedules** with cron rules, **pausing** queues, **encrypted** payloads, a **dashboard**, and **fakes for tests**.
- **Traces** follow a job: its spans join the request that pushed it ([observe](https://github.com/binx-packages/observe)).
- Tested against **PostgreSQL 14, 15, 16, 17 and 18**, with every line of the package run by the tests.

It does what Laravel's queues, Elixir's Oban, Go's River and Asynq, and Rust's apalis do (see the [comparison](#compared-with-other-job-queues)). An example with most of it: [examples/receipts.bx](examples/receipts.bx).

## Contents

- [Stores](#stores)
- [Pushing jobs](#pushing-jobs)
- [Unique jobs](#unique-jobs)
- [Jobs in a transaction](#jobs-in-a-transaction)
- [Workers](#workers)
- [What a handler returns](#what-a-handler-returns)
- [Trying again](#trying-again)
- [Chains](#chains)
- [Batches](#batches)
- [Workflows](#workflows)
- [Limits](#limits)
- [Without overlapping, in sequence, grouped](#without-overlapping-in-sequence-grouped)
- [Middleware and events](#middleware-and-events)
- [Results and progress](#results-and-progress)
- [Managing jobs](#managing-jobs)
- [Schedules](#schedules)
- [Encrypted payloads](#encrypted-payloads)
- [The dashboard](#the-dashboard)
- [Shards](#shards)
- [Stopping and crashes](#stopping-and-crashes)
- [Tracing](#tracing)
- [Testing your jobs](#testing-your-jobs)
- [Writing a store](#writing-a-store)
- [Compared with other job queues](#compared-with-other-job-queues)
- [Tests](#tests)


## Stores

A store is where jobs are kept. The code that pushes and runs jobs is the same whatever the store: switching is one line.

| Store | |
|---|---|
| `queue.on_postgres(url)?` | PostgreSQL, the default. Makes its tables if they aren't there (`binx_jobs` and `binx_queue_kv`), keeps a pool of 8 connections, and wakes workers with `LISTEN/NOTIFY`. Two workers never take the same job (`FOR UPDATE SKIP LOCKED`). |
| `queue.postgres(conn)` | The same tables, on a connection you hold: a pool, or a transaction's connection to [push with your data](#jobs-in-a-transaction). Its workers look for jobs on a timer. |
| `queue.on_sqlite(path)?` | A SQLite file: one program, or several on the same computer, with no server. Makes its tables if they aren't there, keeps a pool of 4 connections, and wakes this program's workers the moment a job is pushed (workers of other programs look on their timer). Two workers never take the same job: each claim is one statement, which SQLite runs whole under its write lock. |
| `queue.sqlite(conn)` | The same tables, on a SQLite connection you hold: a pool, or a transaction's connection, to push with your data. |
| `queue.memory()` | In the program's memory: for tests, scripts and programs that can lose their jobs when they stop. |
| `queue_mysql.on_mysql(url)?` | MySQL 8.0+ or MariaDB 10.6+, from the [queue-mysql](https://github.com/binx-packages/queue-mysql) package: jobs taken with `SKIP LOCKED`, pushed in your transaction with `queue_mysql.store(tx)`. No notifications: workers in other programs look on their timer. |
| `queue_redis.on_redis(url)?` | Redis, Valkey or a Redis Cluster, from the [queue-redis](https://github.com/binx-packages/queue-redis) package: every change one Lua script, workers woken by pub/sub. |
| `queue_sqs.on_sqs()?` | Amazon SQS, from the [queue-sqs](https://github.com/binx-packages/queue-sqs) package: a message broker (see [Stores on a message broker](#stores-on-a-message-broker)), with delays of any length. |
| `queue_beanstalkd.on_beanstalkd(url)?` | Beanstalkd, from the [queue-beanstalkd](https://github.com/binx-packages/queue-beanstalkd) package: a broker with priorities, delays and time-to-run built in. |
| `queue_rabbitmq.on_rabbitmq(url)?` | RabbitMQ, from the [queue-rabbitmq](https://github.com/binx-packages/queue-rabbitmq) package: a broker; quorum queues, delays without plugins. |
| `queue_nats.on_nats(url)?` | NATS JetStream, from the [queue-nats](https://github.com/binx-packages/queue-nats) package: a broker; one work-queue stream, a heartbeat for long jobs. |

If your database changes go through migrations, put `queue.schema()` (the SQL as text) in one, or call `queue.install(conn)?`: both are safe to run again. The tables carry their version (as the comment on `binx_jobs`): when it's already current, `install` only reads it, so starting a hundred programs at once doesn't run a single `ALTER` or wait behind a long transaction. When the tables need making or updating, programs installing at the same moment take turns (an advisory lock per schema), so none fails because another just made a table.

On SQLite, `queue.sqlite_install(conn)?` makes the tables (`queue.sqlite_schema()` gives the SQL); its version is kept in `binx_queue_meta`, and a second program installing at the same moment waits for SQLite's write lock, then finds them made. Times are kept as Unix milliseconds.

`store.close()` lets go of the store's connections.


## Pushing jobs

A job has a **kind**, the name of the handler that runs it, and a **payload**, the text it needs (usually JSON):

```binx
let id = queue.push(jobs, queue.job("send_receipt", json.encode(order)))?
```

`push` gives the job's id; `queue.push_all(jobs, [a, b, c])?` pushes several at once. Settings go before pushing, each one a method that gives the changed job:

```binx
let reminder = queue.job("remind", "{cart.id}")
  .on_queue("emails")               // a queue other than "default"
  .delay(3_600_000)                 // not before an hour from now (ms)
  .with_priority(1)                 // 0 runs first (the default), then 1, 2...
  .tries(5)                         // dead after 5 failures (default 20)
  .with_timeout(30_000)             // stopped after 30 s (default 15 min)

queue.push(jobs, reminder)?
```

`.at(time)` instead of `.delay(ms)` runs it at a given moment: `.at(time.date_time(2027, 1, 1, 9, 0, 0).in_zone(montreal))`.

A job that can't be pushed as it is (no kind, 0 tries, a negative delay) fails with `Invalid` and a message that says why.


## Unique jobs

```binx
queue.job("charge", order_id).unique_by("charge-{order_id}")                 // once
queue.job("sync", user_id).unique_for("sync-{user_id}", 600_000)             // at most once per 10 minutes
queue.job("rebuild_index", "").unique_until_started("rebuild")               // once while it waits
```

- `unique_by(key)`: while a job with the same key waits, runs, or is done and kept (a day by default, see `keep_done`), pushing another does nothing and gives the existing job's id. A payment is charged once. A dead or cancelled job lets go of its key.
- `unique_for(key, ms)`: unique for that long from when it was pushed, whatever happens to it: done, dead, cancelled, or lost with its worker. The job that holds the key is kept for that long, even past `keep_done`. Deleting it by hand lets the key go.
- `unique_until_started(key)`: unique only while it waits; once it starts, the same job can be pushed again (Laravel's `ShouldBeUniqueUntilProcessing`).


## Jobs in a transaction

On PostgreSQL, push with the transaction's connection, and the job is saved with the rest or not at all:

```binx
db.transaction(fn(tx: postgres.Conn) -> ! {
  tx.exec("insert into orders (id, total) values ($1, $2)", ["{order.id}", order.total])?
  queue.push(queue.postgres(tx), queue.job("send_receipt", json.encode(order)))?
})?
```

If the transaction rolls back, the receipt is never sent for an order that doesn't exist. Workers are woken when it commits, not before. (This is the "transactional outbox" other systems build by hand.)


## Workers

A worker takes jobs and runs their handlers, each job in a BinX process of its own:

```binx
queue.worker(jobs)
  .handle("send_receipt", send_receipt)
  .handle("remind", remind)
  .serve("default", 10)                          // 10 jobs of "default" at once
  .serve("emails", 3)                            // and 3 of "emails", side by side
  .serve_in_order(["high", "low"], 5)            // "low" only when "high" is empty
  .run()?
```

- `run()` works until the program ends; its processes are linked to yours, so a supervisor around `run` can start it again.
- `start()?` works in the background and gives a `queue.Running`: `running.stop()` ends it now, `running.stop_gracefully(30_000)` stops taking jobs and lets the running ones finish (what a deploy wants, like Laravel's `queue:restart`), `running.wait()` waits for it.
- `drain()?` runs every job that's due, here, until none is left, and gives how many ran: for tests and scripts.

| Setting | Default | What it does |
|---|---|---|
| `.serve(name, n)` | `default`, 10 | A queue, and how many of its jobs run at once. |
| `.serve_in_order(names, n)` | | Queues sharing `n` places, the first emptied before the next. |
| `.poll_every(ms)` | 1000 | How often it looks for jobs anyway (delayed jobs come due without a notification). At least 10. |
| `.keep_done(ms)` | a day | How long done and cancelled jobs are kept: the key of a done job (`unique_by`) stays taken that long. One with a longer `unique_for` is kept until that's over. |
| `.save_for(ms)` | 30 seconds | How long it tries to save how a job ended when the database can't take it: a deadlock, a server that starts again. A job whose end can't be saved runs again later. |
| `.in_zone(zone)` | UTC | The time zone schedules are read in. |

A job whose kind no handler knows fails and is tried again later: a newer version of the worker, deployed meanwhile, may know it.


## What a handler returns

A handler is a function `fn(queue.Job) -> !`. What it returns decides what happens to the job:

| The handler | The job |
|---|---|
| returns normally | **done** |
| returns a failure (`Unavailable(...)`, a database error...) | **tried again later**, with the message kept in `last_error` |
| returns `Invalid(...)` | **cancelled**: the job itself is wrong, so trying again can't help |
| `return queue.release(30_000)` | tried again in 30 s (counts as a try) |
| `return queue.snooze(60_000)` | not now: again in a minute (doesn't count as a try) |
| `return queue.fail_now("...")` | **dead** at once, without trying again |
| `return queue.cancel_now("...")` | **cancelled**: no error, nothing to retry |
| crashes (a panic, an index out of bounds) | tried again later |
| runs past its time limit | stopped, and tried again later (or dead with `fail_when_too_long()`) |

The job a handler gets has its `id`, `kind`, `payload`, `queue`, `priority`, `attempt` (1 the first time) and `max_attempts`.

Make handlers safe to run twice (send a receipt only if it wasn't sent): a worker that crashes after the work but before saving "done" runs the job again. Every job queue works this way.


## Trying again

By default, after the n-th failure a job waits 15 + n⁴ seconds, plus up to 10% at random so that jobs that failed together don't all come back at once: 16 s, 31 s, 1.6 min, 4.5 min, 10.7 min..., about 2 days at the 20th. After its last try it's **dead**. Each job can say otherwise:

```binx
queue.job("call_courier", id)
  .backoff([10_000, 60_000, 300_000])          // 10 s, a minute, then 5 minutes each time
  .retry_until(time.now().add(time.hours(2)))  // as many tries as fit in 2 hours
  .max_errors(3)                               // dead after 3 real errors, however many releases
  .fail_when_too_long()                        // dead at once if it runs past its time limit
```


## Chains

Jobs that run one after the other: each starts once the one before is done. If one fails for good, the rest don't run, and the `on_failure` job is pushed instead:

```binx
queue.push(jobs, queue.chain([
  queue.job("resize", id),
  queue.job("watermark", id),
  queue.job("publish", id),
]).on_failure(queue.job("tell_editor", id)).first())?
```


## Batches

Jobs that run at the same time, followed as one, with jobs pushed when all are done (`then`), when one fails for good (`catch`), and in any case at the end (`finally`):

```binx
let id = queue.batch([queue.job("import_rows", "1-1000"), queue.job("import_rows", "1001-2000")])
  .named("import march")
  .then(queue.job("tell_admin", "import done"))
  .catch(queue.job("tell_admin", "import failed"))
  .allowing_failures()          // one failure doesn't cancel the others
  .dispatch(jobs)?

match queue.batch_status(jobs, id)? {
  some(b) -> print("{b.name}: {b.percent()}% ({b.done} of {b.total}, {b.failed} failed)")
  none -> print("gone")
}
queue.cancel_batch(jobs, id)?   // jobs not started yet are skipped
```

Every job of the batch counts, however it ends. One that's cancelled or deleted by hand, or whose worker stopped in its last try, counts as failed. One that isn't added, as another job holds its unique key, counts as done. Trying a failed job again with `queue.retry` makes the batch wait for it again, unless the batch is over by then.


## Workflows

Jobs with dependencies: each runs once all the ones it waits for are done, and steps that don't wait for each other run at the same time:

```binx
queue.workflow()
  .step("fetch", queue.job("fetch_orders", day), [])
  .step("totals", queue.job("totals", day), ["fetch"])
  .step("stock", queue.job("stock", day), ["fetch"])
  .step("report", queue.job("send_report", day), ["totals", "stock"])
  .dispatch(jobs)?
```

A step that fails for good stops the steps that wait for it; the others go on. A step waiting for one that doesn't exist, two steps with the same name, or a cycle fail with `Invalid` when dispatched.


## Limits

Limits hold for every worker together:

```binx
queue.worker(jobs)
  .limit("call_courier", 10, 1_000)              // at most 10 started a second
  .at_most("rebuild_index", 1)                   // at most 1 running at once
  .throttle_errors("charge", 5, 60_000)          // after 5 failures in a minute, wait for the minute to end
```

A job held back by a limit waits its turn without using a try.


## Without overlapping, in sequence, grouped

```binx
queue.job("import", file).without_overlapping("import-{file}")    // never two at once for this file
queue.job("apply", entry).in_sequence("ledger-{account}")         // one at a time, in the order pushed
queue.job("notify", message).grouped("digest-{user}", 60_000, 100) // gathered, run as one
```

- `without_overlapping(key)`: while a job of the key runs, the others wait (Laravel's `WithoutOverlapping`).
- `in_sequence(key)`: one job of the key at a time, in the order they were pushed: a customer's orders, an account's ledger. When one ends for good, however that is, the next goes. A dead or cancelled one that's tried again (`queue.retry`) takes a new place, at the end, since the ones after it may have run.
- `grouped(key, wait_ms, max)`: collected with the others of the key and run as one job, `wait_ms` after the first arrives or as soon as there are `max`. The handler gets a JSON list of their payloads: 100 notifications become one digest (Asynq's group aggregation). Every try of that job gets the same payloads, also after a crash. A grouped job can't be in a batch, a chain or a workflow: it runs as one with others, so nothing can wait for it.


## Middleware and events

```binx
queue.worker(jobs)
  .around(fn(j: queue.Job, next: fn(queue.Job) -> !) -> ! {
    let started = time.now_ms()
    next(j) catch e {
      print("{j.kind} failed after {time.now_ms() - started} ms")
      return e
    }
    print("{j.kind} took {time.now_ms() - started} ms")
  })
  .around_kind("charge", needs_open_store)        // only for one kind
  .on_event(fn(e: queue.Event) {
    if e.what == queue.JobDead {
      alert("{e.job.kind} {e.job.id} died: {e.error}")
    }
  })
```

`around` runs code before and after every job, and can skip it by not calling `next`. `on_event` hears every attempt's end, with how long it ran: `e.what` is `queue.JobDone`, `JobFailed` (tried again later), `JobDead`, `JobCancelled`, `JobReleased`, `JobSnoozed` or `JobSkipped`, and `e.what.text()` gives `"done"`, `"failed"`...


## Results and progress

```binx
fn make_report(j: queue.Job) -> ! {
  queue.progress(j, "40%")             // shown by find and the dashboard while it runs
  ...
  queue.result("reports/2026-12.pdf")  // kept with the job when it's done
}
```

`queue.find(jobs, id)?` gives the job with its `state` (`queue.Ready`, `InProgress`, `Done`, `Dead` or `Cancelled`), `attempt`, `last_error`, `progress` and `result`.


## Managing jobs

```binx
queue.find(jobs, 42)?                       // one job, in any state (none if it's gone)
queue.list(jobs, queue.Ready, "emails", 50)?  // by state (none for all) and queue ("" for all), oldest first
queue.dead(jobs, 50)?                       // the dead ones
queue.retry(jobs, 42)?                      // a dead or cancelled job, from its first try
queue.retry_all(jobs, "emails")?            // every dead job of a queue
queue.cancel(jobs, 42)?                     // a job that waits
queue.delete(jobs, 42)?                     // a job that isn't running
queue.clear(jobs, "emails", queue.Dead)?      // a queue's jobs in a state (none for all but the running)
queue.counts(jobs)?                         // {"default/ready": 12, "emails/dead": 1}
queue.size(jobs, "emails")?                 // jobs waiting in a queue
queue.pause(jobs, "emails")?                // workers stop taking its jobs
queue.resume(jobs, "emails")?
```

A job that's cancelled, or deleted while it waits, has failed for those that wait for it: its sequence goes on, its chain's `on_failure` is pushed, and its batch counts it. `clear` only removes: it doesn't look at each job, so a sequence, chain or batch that waited for one of them waits on. Cancel those jobs instead.


## Schedules

```binx
queue.worker(jobs)
  .handle("daily_report", daily_report)
  .every(queue.weekdays_at("09:00"), queue.job("daily_report", ""))?
  .every("*/10 * * * *", queue.job("sync_stock", ""))?
  .in_zone(time.zone("America/Montreal")?)
```

The rules are those of the [`cron`](https://github.com/binx-packages/cron) package: minute, hour, day of the month, month and day of the week, with lists (`1,15`), ranges (`mon-fri`), steps (`*/10`), the last day of a month (`L`), the first Monday (`mon#1`), seconds and years when there are 6 or 7 parts, and `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`. As in cron, when both days are given, either one matches. Helpers write the usual ones: `queue.every_minutes(5)`, `queue.hourly_at(15)`, `queue.daily_at("03:30")`, `queue.weekdays_at("09:00")`, `queue.weekly_on(1, "08:00")`, `queue.monthly_on(1, "06:00")`. A rule that can't be read is an error when the worker is set up, not at 9:00.

**Each time is pushed once**, as a unique job: with 1 worker or 50, the report is made once. A worker that was busy or asleep at 9:00 pushes it when it wakes (once, also after several missed times), and a push that fails because the database is away is tried again every 5 seconds. What came before the workers started isn't made up for. Two schedules with the same kind, queue and time are two jobs, as long as something else in them differs, such as the payload.

**A clock that was wrong** doesn't stop a schedule. When it's put back by more than 3 hours, the schedule begins anew from the time it is now. When it's put back by less, the times that were done aren't done twice.

**On the nights the clocks change**, a job at 02:30 runs at 03:00 when there's no 02:30, and one at 01:30 runs once when there are two. `every_with` takes the settings of `cron`, to choose otherwise, or to give one schedule a zone of its own:

```binx
import cron

queue.worker(jobs)
  .every_with("30 2 * * *", queue.job("backup", ""), cron.Settings(zone: time.zone("Europe/Paris")?, skipped: "left-out"))?
```


## Encrypted payloads

```binx
let jobs = queue.on_postgres(url)?.encrypted(key)?      // key: 32 bytes, from your secrets
```

What jobs carry is encrypted (AES-256-GCM) before it's stored, and opened when it's read back: payloads, the jobs that a chain, a batch or a workflow will push later, payloads gathered for a group, and the results jobs save. Queue names, kinds, unique keys and errors stay readable, for the dashboard and for finding jobs. Jobs pushed before encryption was turned on still open; a payload sealed with another key, or changed, fails with `Invalid`. Call it last, after `with_coord`.


## The dashboard

A page for an `http` server: how many jobs wait, run, are done or dead in each queue, the latest dead jobs with their errors, and buttons to retry, cancel or delete jobs and to pause queues (like Laravel Horizon, without a server of its own):

```binx
let board = queue.dashboard(jobs, "/jobs", fn(r: http.Request) -> Bool {
  is_admin(r)                     // who may see it: your own check
})
http.serve(8080, fn(r: http.Request) -> http.Response {
  if r.path.starts_with("/jobs") {
    return board(r)
  }
  ...
})
```

`allow` decides who sees it: payloads can hold private data. Its JSON is at `/jobs/api/counts` and `/jobs/api/jobs?state=dead&queue=emails`. Changes are POSTs that must carry the header `X-Binx-Queue: 1`, which the page's buttons send and another site's form can't.


## Shards

With data spread over several databases by [`postgres.shards`](https://github.com/binx-packages/postgres#shards), each database has its own jobs, and a job goes where its data is, in the same transaction:

```binx
let db = postgres.shards([url_1, url_2, url_3], 10)?
for shard in db.all() {
  queue.install(shard)?
}

db.on(order.customer).transaction(fn(tx: postgres.Conn) -> ! {
  tx.exec("insert into orders (id, customer) values ($1, $2)", ["{order.id}", order.customer])?
  queue.push(queue.postgres(tx), queue.job("send_receipt", json.encode(order)))?
})?

// One worker for each database.
for url in [url_1, url_2, url_3] {
  queue.worker(queue.on_postgres(url)?).handle("send_receipt", send_receipt).start()?
}
```

A busy customer's jobs never slow another database's, and a database that's down stops only its own jobs. Unique jobs are unique within their database. Put a schedule (`every`) on one database's worker only, or its job runs once per database.


## Stopping and crashes

`running.stop()` stops the worker and the jobs it's running. `running.stop_gracefully(ms)` lets them finish first, and stops those that are still running after `ms`. So does stopping the process that called `run()`, as a supervisor does. A job that was stopped is found like those of a program that crashed, below, and runs again by any worker.

If the whole program stops (a crash, a deploy, a power cut), its running jobs are found once their time limit and a minute more have passed, and set to wait again (or dead, if that was their last try, and what waits for them goes on). So no job is ever stuck as "running". If the first worker was only slow, and says at last how its job went, that changes nothing: only the worker that has the job now can end it. The work itself may have been done twice then, as in any queue, so a job that charges a card should look first whether it did.


## Tracing

When the program that pushes a job is traced with [observe](https://github.com/binx-packages/observe), the job carries the trace, and the handler runs inside it: in your tracing tool, the request that ordered and the receipt sent a minute later are one story.


## Testing your jobs

`queue.fake()` is a store where nothing runs until you say so. Check what your code pushed, then run it:

```binx
fn test_an_order_sends_a_receipt() -> ! {
  let jobs = queue.fake()
  place_order(jobs, order)?

  let pushed = queue.pushed(jobs, "send_receipt")?
  assert_eq(pushed.len(), 1)

  queue.worker(jobs).handle("send_receipt", send_receipt).drain()?
  let sent = queue.find(jobs, pushed[0].id)? ?? panic("the job is gone")
  assert_eq(sent.state, queue.Done)
}
```


## Writing a store

A store is a value made of functions (`push`, `claim`, `finish`, `find`, `list`, `change`, `clear`, `counts`, `rescue`, `prune`, `wake`, `close`, `lost`), plus locks and counters (`Coord`) if it can keep them: see `queue.Store` in [stores/stores.bx](stores/stores.bx). A backend package makes one, and proves it behaves like the others with one call in its tests:

```binx
fn test_my_store() -> ! {
  queue.check_store(my_store())?
}
```

It takes a few seconds, more on a server that's far or busy: run it with `binx test --timeout 60`, as a test has 10 seconds otherwise.

`check_store` checks every rule the workers rely on: claiming in order, uniqueness, finishing, retrying, listing, rescuing stuck jobs, waking, and locks and counters. With those, it also checks groups, sequences, chains and batches from end to end, also when a worker is lost. A store that can't keep locks and counters can borrow them from another: `store.with_coord(other.coord ?? ...)`.

### Stores on a message broker

A broker ([Amazon SQS](https://github.com/binx-packages/queue-sqs), [Beanstalkd](https://github.com/binx-packages/queue-beanstalkd), [RabbitMQ](https://github.com/binx-packages/queue-rabbitmq), [NATS JetStream](https://github.com/binx-packages/queue-nats)) delivers messages; it doesn't keep a table of jobs. A store built on one runs workers fully, and proves it with `queue.check_broker(s)?`, which checks what a worker needs:

- a job arrives whole: kind, payload, queue, tries, time limit and meta;
- each queue keeps its own jobs, and delays are kept;
- a job tried again comes back after its wait, its attempt counted (or given back), its errors and meta kept;
- done and dead jobs don't come back;
- a job whose worker stopped is given again once its time limit is over: the broker's own visibility timeout or time-to-run does what `rescue` does on a database;
- one whose worker stopped in its last try is dead, and `lost` gives it once, so that its sequence or batch goes on.

What a broker can't do, its store answers with Unavailable, and its guide says so: looking a job up (`queue.find`), listing jobs by state, keeping finished jobs, retrying a dead job by its id, and taking jobs strictly in order (SQS's standard queues don't promise it). Unique jobs, limits, batches and the other features that keep values need locks and counters: give the store a Redis or a database for them with `store.with_coord(...)`.


## Compared with other job queues

How the queue compares with the best-known job queues, as their own documentation described them in December 2026. "Pro" is a paid add-on; "—" means not built in.

| | BinX `queue` | Laravel | Oban (Elixir) | River (Go) | Asynq (Go) | apalis (Rust) |
|---|---|---|---|---|---|---|
| Survives restarts | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Several stores | ✅ | ✅ | PostgreSQL, SQLite, MySQL | PostgreSQL | Redis | ✅ |
| Pushed in the database's transaction | ✅ | — | ✅ | ✅ | — | — |
| Delays, priorities, time limits | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Unique jobs | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| Backoff, retry until, max errors | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Release, snooze, cancel from the handler | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| Chains | ✅ | ✅ | Pro | Pro | — | — |
| Batches | ✅ | ✅ | Pro | Pro | — | — |
| Workflows (dependencies) | ✅ | — | Pro | Pro | — | — |
| Rate limits and concurrency limits | ✅ | ✅ | Pro | Pro | — | ✅ |
| Without overlapping, in sequence | ✅ | ✅ | Pro | Pro | — | — |
| Grouped jobs | ✅ | — | Pro | — | ✅ | — |
| Middleware | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Schedules (cron) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Pausing queues | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| Encrypted payloads | ✅ | ✅ | Pro | — | — | — |
| Results and progress | ✅ | — | ✅ | ✅ | ✅ | — |
| Dashboard | ✅ | Horizon (Redis) | Oban Web | River UI | Asynqmon | ✅ |
| Fakes for tests | ✅ | ✅ | ✅ | ✅ | — | — |
| Tracing across services | ✅ | — | ✅ | ✅ | — | ✅ |

What it doesn't do yet: other stores (MySQL, Redis, SQS, Beanstalkd, RabbitMQ and NATS come next, each as its own package), and a dashboard of its own that runs without your program.


## Tests

```sh
./test.sh            # starts PostgreSQL 17 in Docker and runs the tests, 100% coverage required
./test.sh --all      # PostgreSQL 14 to 18, one after the other
```

The memory store's tests and most of the worker's need no database; the SQLite ones each use a file of their own in `.test-dbs/`; the PostgreSQL ones each work in a schema of their own (`search_path` in the address), so they run at the same time.

## License

[Apache License 2.0](LICENSE).
