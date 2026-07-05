# Architecture

## Components

```mermaid
flowchart TB
    subgraph Clients
        UI[Dashboard<br/>plain HTML/JS]
        API_CLIENT[Any REST client<br/>curl, service, script]
    end

    subgraph API_Process["API Process (FastAPI)"]
        REST[REST API<br/>auth · projects · queues · jobs · workers · DLQ · metrics]
        SCHED[Scheduler loop<br/>background asyncio task]
    end

    subgraph Worker_Processes["Worker Processes (N, horizontally scaled)"]
        W1[Worker 1]
        W2[Worker 2]
        W3[Worker N...]
    end

    DB[(Relational DB<br/>Postgres in prod / SQLite in dev)]

    UI -->|HTTPS + JWT| REST
    API_CLIENT -->|HTTPS + JWT| REST
    REST <--> DB
    SCHED <--> DB
    W1 <-->|atomic claim<br/>SELECT ... FOR UPDATE SKIP LOCKED| DB
    W2 <--> DB
    W3 <--> DB
    W1 -->|heartbeat| DB
    W2 -->|heartbeat| DB
    W3 -->|heartbeat| DB
```

## Processes

**API process** — a single FastAPI app that serves the REST API and, in its own
background `asyncio` task (started in the `lifespan` hook), runs the
**scheduler loop**. The scheduler loop has two jobs, on a 1-second tick:
1. Promote `SCHEDULED` jobs whose `run_at` has arrived to `QUEUED`.
2. Materialize due `RECURRING` definitions into concrete `QUEUED` jobs and
   advance their cron schedule.
3. (Reliability) Reap workers whose heartbeat has gone silent, and requeue
   any job they had claimed.

It intentionally does **not** execute jobs itself — that's the worker's job —
so the API stays responsive under load regardless of how much work is running.

**Worker processes** — independent OS processes (`python -m app.worker.runner`).
Each one polls its assigned queues on a fixed interval, atomically claims as
many jobs as its free concurrency slots allow, executes them concurrently as
asyncio tasks (blocking handler code runs in a thread pool executor so one
slow job can't stall the whole worker), and records the outcome. You run as
many of these as you want, on as many machines as you want — this is the
"distributed" part. Correctness under concurrent claiming is the core
guarantee (see `docs/DESIGN_DECISIONS.md`).

**Database** — the single source of truth and the coordination point between
the API, the scheduler, and every worker. No message broker, no separate
coordination service: the job table's `status` column plus an atomic
claim query *is* the queue. This is a deliberate simplicity trade-off — see
Design Decisions for when you'd outgrow it.

## Request / job flow

1. A client calls `POST /api/queues/{id}/jobs` to submit a job (any of the 5
   types). The API validates it and writes a `Job` row (or, for `RECURRING`,
   a `ScheduledJob` definition).
2. If the job isn't immediately due, it sits as `SCHEDULED` until the
   scheduler loop promotes it to `QUEUED`.
3. A worker's poll loop finds room in its concurrency budget, calls
   `claim_jobs()`, and atomically flips exactly the jobs it claimed from
   `QUEUED` to `CLAIMED` (no other worker can also claim them).
4. The worker transitions the job to `RUNNING`, executes the handler, and
   on completion writes a `JobExecution` record plus `JobLog` entries, then
   marks the job `COMPLETED`.
5. On failure, the retry policy decides: schedule a retry (`SCHEDULED` again,
   with a computed backoff `run_at`) or, once retries are exhausted, move the
   job to `DEAD_LETTER` and write a `DeadLetterQueue` row.
6. Throughout, the worker sends heartbeats; if it goes silent, the scheduler
   loop's reaper requeues anything it was holding so no job is lost to a
   hard crash.

## Why this shape

- **Stateless API, stateful DB.** The API can be scaled horizontally behind a
  load balancer with zero coordination between instances — all state lives in
  the DB.
- **Workers are disposable.** Killing `-9` a worker mid-job is a supported,
  tested scenario (see the reaper) — not just graceful shutdown.
- **No hidden queue.** Because the "queue" is just rows in a table, every
  piece of state (what's queued, what's running, what failed and why) is
  directly queryable with SQL and visible in the dashboard — no separate
  broker UI needed.
