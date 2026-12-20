# queue

Background jobs for [BinX](https://github.com/binx-lang/compiler) that survive restarts, kept in PostgreSQL. Written in BinX.

```sh
binx add github.com/binx-packages/queue
```

```
import json
import postgres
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
  let url = "postgres://shop:secret@localhost:5432/shop"
  let db = postgres.connect(url)
  queue.install(db)

  // Where the order is taken:
  queue.push(db, queue.job("send_receipt", json.encode(Order(1042, "lea@example.com"))))

  // In the worker program (or the same one):
  queue.worker(url).handle("send_receipt", send_receipt).run()
}
```

What it does, in short:

- **Jobs are rows**, so they survive a restart, a deploy and a crash. Pushed inside a transaction, a job exists only if the transaction commits.
- **Workers wake the moment a job is pushed** (`LISTEN/NOTIFY`), and two workers never take the same job (`FOR UPDATE SKIP LOCKED`).
- **A failed job is tried again later**, waiting longer each time. One that keeps failing is set aside as dead, never lost, and can be retried by hand.
- **Unique jobs, delays, priorities, time limits, several queues** with their own number of jobs at once.
- **Schedules** with cron rules (`"0 9 * * 1-5"`), pushed once per minute however many workers run.
- **Traces** follow a job: its spans join the request that pushed it ([observe](https://github.com/binx-packages/observe)).
- Tested against **PostgreSQL 14, 15, 16, 17 and 18**, with every line of the package run by the tests.

It works like Elixir's Oban, Go's River and Laravel's queues with a database driver.

An example with most of it: [examples/receipts.bx](examples/receipts.bx).

## Contents

- [The table](#the-table)
- [Pushing jobs](#pushing-jobs)
- [Jobs in a transaction](#jobs-in-a-transaction)
- [Workers](#workers)
- [What a handler returns](#what-a-handler-returns)
- [Trying again](#trying-again)
- [Dead jobs](#dead-jobs)
- [Schedules](#schedules)
- [Shards](#shards)
- [Stopping and crashes](#stopping-and-crashes)
- [Tracing](#tracing)
- [Tests](#tests)

## The table

Everything lives in one table, `binx_jobs`, with its indexes:

```
queue.install(db)       // creates it if it isn't there: safe to run at every start
```

If your database changes go through migrations, put `queue.schema()` (the SQL as text) in one instead.

## Pushing jobs

A job has a **kind**, the name of the handler that runs it, and a **payload**, the text it needs (usually JSON):

```
let id = queue.push(db, queue.job("send_receipt", json.encode(order)))
```

`push` gives the job's id. Settings go before pushing, each one a method that gives the changed job:

```
let reminder = queue.job("remind", "{cart.id}")
  .on_queue("emails")               // a queue other than "default"
  .delay(3_600_000)                 // not before an hour from now (ms)
  .unique_by("remind-{cart.id}")    // pushed once, however many times it's asked
  .with_priority(1)                 // lower runs first (default 0)
  .tries(5)                         // dead after 5 failures (default 20)
  .with_timeout(30_000)             // stopped after 30 s (default 15 min)

queue.push(db, reminder)
```

`.at(time)` instead of `.delay(ms)` runs it at a given moment: `.at(time.date_time(2027, 1, 1, 9, 0, 0).in_zone(montreal))`.

**Unique jobs.** While a job with the same key is waiting, running or done (until done jobs are removed, after a day), pushing another one does nothing and gives the id of the one already there. Use it for "once per order": `.unique_by("receipt-{order.id}")`. A dead or cancelled job doesn't hold its key.

A job that can't be pushed as it is (no kind, 0 tries, a negative delay) fails with `Invalid` and a message that says why.

## Jobs in a transaction

Push with the transaction's connection, and the job is saved with the rest or not at all:

```
db.transaction(fn(tx) -> ! {
  tx.exec("insert into orders (id, total) values ($1, $2)", ["{order.id}", "{order.total}"])
  queue.push(tx, queue.job("send_receipt", json.encode(order)))
})
```

If the transaction rolls back, the receipt is never sent for an order that doesn't exist. Workers are woken when it commits, not before. (This is the "transactional outbox" other systems build by hand.)

## Workers

A worker takes jobs and runs their handlers, each job in a BinX process of its own:

```
queue.worker(url)
  .handle("send_receipt", send_receipt)
  .handle("remind", remind)
  .serve("default", 10)             // 10 jobs of "default" at once (the default)
  .serve("emails", 3)               // and 3 of "emails"
  .run()
```

`run()` works until the program ends. `start()` instead gives a `queue.Running` back and works in the background: `running.stop()` ends it, `running.wait()` waits for it.

A worker uses its own pool of connections (2 more than its queues) from the address, so it never competes with your program's queries.

More settings:

| Setting | Default | What it does |
|---|---|---|
| `.serve(name, n)` | `default`, 10 | Which queues to take jobs from, and how many at once for each. |
| `.poll_every(ms)` | 1000 | How often it looks for jobs anyway (delayed jobs come due without a notification). At least 10. |
| `.keep_done(ms)` | a day | How long done and cancelled jobs stay in the table before they're removed. |
| `.in_zone(zone)` | UTC | The time zone schedules are read in. |

A job whose kind no handler knows fails and is tried again later: a newer version of the worker, deployed meanwhile, may know it.

## What a handler returns

A handler is a function `fn(queue.Job) -> !`. What it returns decides what happens to the job:

| The handler | The job |
|---|---|
| returns normally | **done** |
| returns a failure (`Unavailable(...)`, a database error...) | **tried again later**, with the message kept in `last_error` |
| returns `Invalid(...)` | **cancelled**: the job itself is wrong, so trying again can't help |
| crashes (a panic, an index out of bounds) | tried again later |
| runs past its time limit | stopped, and tried again later |

The job a handler gets has its `id`, `kind`, `payload`, `queue`, `priority`, `attempt` (1 the first time) and `max_attempts`.

Make handlers safe to run twice (send a receipt only if it wasn't sent): a worker that crashes after the work but before saving "done" runs the job again. Every job queue works this way.

## Trying again

After the n-th failure a job waits 15 + n⁴ seconds, plus up to 10% at random so that jobs that failed together don't all come back at once: 16 s, 31 s, 1.6 min, 4.5 min, 10.7 min..., about 2 days at the 20th. After its last try it's **dead**.

## Dead jobs

Dead jobs stay in the table until you decide:

```
for j in queue.dead(db) {
  print("{j.id} {j.kind}: {j.last_error}")
}

queue.retry(db, 42)       // ready again, its tries counted from 0
queue.delete(db, 42)      // removed
```

`queue.counts(db)` gives how many jobs each queue has in each state, as a Map: `{"default/ready": 12, "emails/dead": 1}`. Put it on a dashboard or in a metric.

## Schedules

```
let w = queue.worker(url)
  .handle("daily_report", daily_report)
  .every("0 9 * * 1-5", queue.job("daily_report", ""))?   // 9:00, Monday to Friday
  .in_zone(time.zone("America/Montreal")?)
```

Rules have the 5 parts of cron: minute, hour, day of the month, month, day of the week (0 or 7 for Sunday), with `*`, lists (`1,15`), ranges (`1-5`) and steps (`*/10`), and the names `@hourly`, `@daily`, `@weekly`, `@monthly` and `@yearly`. As in cron, when both days are given, either one matches.

Each worker checks its schedules every minute, and each run is pushed as a unique job for that minute: with 1 worker or 50, the report is made once. A rule that can't be read is an error when the worker is set up, not at 9:00.

## Shards

With data spread over several databases by [`postgres.shards`](https://github.com/binx-packages/postgres#shards), each database has its own jobs table, and a job goes where its data is, in the same transaction:

```
let db = postgres.shards([url_1, url_2, url_3], 10)?
for shard in db.all() {
  queue.install(shard)?
}

db.on(order.customer).transaction(fn(tx: postgres.Conn) -> ! {
  tx.exec("insert into orders (id, customer) values ($1, $2)", ["{order.id}", order.customer])?
  queue.push(tx, queue.job("send_receipt", json.encode(order)))?
})?

// One worker for each database.
for url in [url_1, url_2, url_3] {
  queue.worker(url).handle("send_receipt", send_receipt).start()?
}
```

A busy customer's jobs never slow another database's, and a database that's down stops only its own jobs. Unique jobs are unique within their database. Put a schedule (`every`) on one database's worker only, or its job runs once per database.

## Stopping and crashes

`running.stop()` stops the worker and the jobs it's running. Those jobs go back to waiting, and run again by any worker.

If the whole program stops (a crash, a deploy, a power cut), its running jobs are found once their time limit and a minute more have passed, and set to wait again (or dead, if that was their last try). So no job is ever stuck as "running".

## Tracing

When the program that pushes a job is traced with [observe](https://github.com/binx-packages/observe), the job carries the trace, and the handler runs inside it: in your tracing tool, the request that ordered and the receipt sent a minute later are one story.

## Tests

```sh
./test.sh            # starts PostgreSQL 17 in Docker and runs the tests, 100% coverage required
./test.sh --all      # PostgreSQL 14 to 18, one after the other
```

Each test works in a schema of its own (`search_path` in the address), so they run at the same time.

## License

[Apache License 2.0](LICENSE).
