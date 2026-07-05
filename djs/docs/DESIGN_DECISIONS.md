# Design Decisions

## Atomic job claiming — the central correctness problem

The one property that can't be allowed to fail: with N workers polling the
same queue, every job is claimed by exactly **one** worker. Two
implementations are used depending on the database (`app/worker/claim.py`):

- **Postgres**: `SELECT ... FOR UPDATE SKIP LOCKED` inside a CTE, followed by
  an `UPDATE` of exactly those locked rows. `SKIP LOCKED` means a worker never
  blocks waiting on a row another worker is mid-claim on — it just skips it
  and takes the next one. This is the standard, well-proven pattern for
  building a queue on top of a relational database and scales to many
  concurrent workers without contention collapsing throughput.
- **SQLite** (used for local dev and the test suite): SQLite has no row-level
  locking, so instead each claim is a single `UPDATE jobs SET status='CLAIMED'
  WHERE id = (SELECT ... LIMIT 1) AND status='QUEUED'` statement. Because
  SQLite serializes all writers through one connection at a time, this single
  atomic statement is race-free, verified directly in
  `tests/test_claiming.py::test_concurrent_workers_never_double_claim` (5
  threads racing for 50 jobs — every job claimed exactly once, zero
  duplicates). The trade-off: one round-trip per job instead of a batched
  claim, which is fine for development/testing but not the mode you'd run
  high-throughput production traffic against — that's what Postgres is for.

**Why not a message broker (Redis/RabbitMQ/SQS) instead?** A broker is the
more common production choice at real scale, and would remove some of this
complexity. This project builds the queue directly on the relational
database on purpose: it keeps the whole system to one moving part to operate,
makes every piece of state (queued/running/failed/why) directly queryable
with ordinary SQL for the dashboard, and demonstrates the underlying
concurrency-control mechanics explicitly rather than delegating them to a
library. The trade-off is real: a dedicated broker would give higher
throughput ceilings and built-in delivery semantics at high scale. This is
the single biggest thing to revisit if this needed to run "for real."

## Retry strategy

Three strategies, computed in `app/worker/retry.py` (pure function, unit
tested independently of the worker):

| Strategy | Delay before attempt *n* | Use case |
|---|---|---|
| `FIXED` | `base_delay` | Uniform, predictable retry cadence |
| `LINEAR` | `base_delay * n` | Gradually easing off a struggling dependency |
| `EXPONENTIAL` | `base_delay * 2^(n-1)`, capped at `max_delay` | Default choice — backs off fast in the face of sustained failure (e.g. a downstream outage) without hammering it |

`max_retries` is interpreted as *retries after the initial attempt* — e.g.
`max_retries=3` means up to 4 total attempts. A job's `attempt` counter is
compared as `attempt <= max_retries` to decide retry vs. dead-letter.

Retry policies are a separate reusable entity (`RetryPolicy`) rather than
inline columns on `Queue`/`Job`, so a team can define a small library of
named policies ("aggressive", "gentle", "no-retry") and apply them
consistently, with per-job overrides when a specific job needs different
behavior than its queue's default.

## Dead letter queue

Once retries are exhausted the job is marked `DEAD_LETTER` and a
`DeadLetterQueue` row is written with the failure reason and a snapshot of
the payload — so investigating a bad job doesn't require reconstructing
context from logs alone. DLQ entries are never auto-deleted; a human (or an
automated process, via the same `POST /api/jobs/{id}/retry` the dashboard
uses) explicitly resolves them by re-queueing or otherwise marking them
handled. This makes silent data loss on repeated failure structurally hard.

## Idempotency

`idempotency_key` has a unique index scoped to `(queue_id, idempotency_key)`.
A client that submits a job, times out waiting for the response, and retries
the exact same submission won't create a duplicate job — the second insert
hits the unique constraint and the API returns `409 Conflict` rather than a
raw database error (see `app/routers/jobs.py`). This is the standard pattern
for making "at-least-once" client retry behavior safe.

## Worker reliability: heartbeats and crash recovery

Workers send a heartbeat (updates `Worker.last_seen_at` + inserts a
`WorkerHeartbeat` row) on a fixed interval. The scheduler loop's
`reap_dead_workers()` treats any worker silent for longer than
`WORKER_HEARTBEAT_TIMEOUT_SECONDS` as dead, marks it `DEAD`, and — critically
— requeues any job it had `CLAIMED`/`RUNNING` back to `QUEUED`. Without this,
a hard crash (`kill -9`, OOM, host failure) would strand jobs forever in a
claimed-but-nobody's-working-on-it state. Graceful shutdown (`SIGINT`/
`SIGTERM`) is handled separately and preferentially: the worker stops
claiming new work, finishes in-flight jobs, and marks itself `STOPPED` — no
requeueing needed because nothing was abandoned mid-flight.

## Priority and concurrency control

Each queue has an independent `concurrency_limit` (max jobs running
simultaneously from that queue) and `priority` (queues/jobs with a higher
number are claimed first, all else equal). A worker's poll loop respects
both its own total `--concurrency` budget and each queue's individual limit,
so one noisy high-volume queue can't starve a low-volume but important one
sharing the same worker fleet.

## Why FastAPI + SQLAlchemy

FastAPI gives auto-generated, always-accurate OpenAPI docs at `/docs` for
free (satisfying the API documentation requirement directly from the code,
not a hand-maintained doc that drifts), native async support for the
scheduler's background loop, and Pydantic validation that rejects malformed
job payloads before they ever reach the database. SQLAlchemy Core (raw SQL
for the claim query) + ORM (everything else) lets the claim logic be
precise and dialect-aware where correctness is critical, while the rest of
the codebase stays at a comfortable, readable ORM level.

## Why the dashboard polls instead of using WebSockets

The dashboard refreshes via polling every 4 seconds rather than a WebSocket
push channel. For a monitoring dashboard (as opposed to, say, a
collaborative editor), a few seconds of staleness is an acceptable trade for
a much simpler implementation with no persistent-connection state to manage
on the server, no reconnect/backoff logic on the client, and no extra
infrastructure. If sub-second visibility into job completion became a real
requirement, the natural next step is Server-Sent Events (unidirectional,
simpler than WebSockets) fed by a `LISTEN/NOTIFY` trigger on the jobs table.

## SQLite for dev, Postgres-ready for production

The whole schema and claim logic is written to work correctly on both, with
the dialect difference isolated entirely inside `app/worker/claim.py`. This
means the project runs with zero external setup (`pip install -r
requirements.txt && uvicorn app.main:app`) for grading/review, while the code
path used in the concurrency-critical section is the one intended for real
deployments — swapping `DB_URL` to a Postgres connection string is the only
change needed to run this in production.

## What would change for a "real" production version

Being direct about the corners cut for an assignment of this scope:
- **Migrations**: tables are created via `Base.metadata.create_all()` at
  startup for convenience. A real deployment would use Alembic migrations
  instead, so schema changes are versioned and reversible.
- **Message broker**: as discussed above, a dedicated broker (Redis Streams,
  SQS, RabbitMQ) would be the more scalable choice past a certain job volume;
  this project deliberately builds on the relational DB directly to keep the
  system to one moving part and to make the concurrency-control mechanics
  explicit rather than delegated.
- **Soft deletes**: `Project`/`Queue` deletion cascades hard-delete their
  jobs. Production would more likely archive/soft-delete for auditability.
- **Handler execution model**: job handlers here are simple, in-process
  Python functions for demonstration. A production system would likely run
  handlers in sandboxed subprocesses or separate containers so a
  misbehaving job can't affect the worker process itself.
- **Secrets/config**: `JWT_SECRET` defaults to a dev value; production needs
  a proper secrets manager and `DB_URL` pointed at a managed Postgres
  instance with connection pooling (e.g. via PgBouncer).
