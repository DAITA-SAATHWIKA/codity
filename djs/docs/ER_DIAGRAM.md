# Entity-Relationship Diagram

```mermaid
erDiagram
    ORGANIZATION ||--o{ PROJECT : has
    ORGANIZATION ||--o{ USER : has
    PROJECT ||--o{ QUEUE : has
    QUEUE ||--o{ JOB : contains
    QUEUE ||--o{ SCHEDULED_JOB : "recurring definitions"
    QUEUE }o--o| RETRY_POLICY : "default policy"
    JOB }o--o| RETRY_POLICY : "override policy"
    JOB ||--o{ JOB_EXECUTION : "attempt history"
    JOB ||--o{ JOB_LOG : logs
    JOB |o--o| DEAD_LETTER_QUEUE : "if exhausted"
    SCHEDULED_JOB ||--o{ JOB : materializes
    WORKER ||--o{ JOB_EXECUTION : executes
    WORKER ||--o{ WORKER_HEARTBEAT : sends
    WORKER ||--o{ JOB : "currently claimed by"

    ORGANIZATION {
        int id PK
        string name UK
        datetime created_at
    }
    USER {
        int id PK
        int org_id FK
        string email UK
        string hashed_password
        enum role "ADMIN, MEMBER, VIEWER"
    }
    PROJECT {
        int id PK
        int org_id FK
        string name
        string description
    }
    RETRY_POLICY {
        int id PK
        string name
        enum strategy "FIXED, LINEAR, EXPONENTIAL"
        int base_delay_seconds
        int max_delay_seconds
        int max_retries
    }
    QUEUE {
        int id PK
        int project_id FK
        string name
        int priority
        int concurrency_limit
        enum status "ACTIVE, PAUSED"
        int default_retry_policy_id FK
    }
    SCHEDULED_JOB {
        int id PK
        int queue_id FK
        string handler
        text payload
        string cron_expression
        bool is_active
        datetime next_run_at
        int retry_policy_id FK
    }
    JOB {
        int id PK
        string uuid UK
        int queue_id FK
        enum job_type "IMMEDIATE, DELAYED, SCHEDULED, RECURRING, BATCH"
        string handler
        text payload
        string idempotency_key
        enum status "SCHEDULED..DEAD_LETTER"
        int priority
        datetime run_at
        int attempt
        int max_retries
        int retry_policy_id FK
        string batch_id
        int scheduled_job_id FK
        int claimed_by FK
        datetime claimed_at
    }
    JOB_EXECUTION {
        int id PK
        int job_id FK
        int worker_id FK
        int attempt_number
        enum status "RUNNING, COMPLETED, FAILED"
        int duration_ms
        text result
        text error
    }
    JOB_LOG {
        int id PK
        int job_id FK
        int execution_id FK
        enum level "INFO, WARN, ERROR"
        text message
    }
    DEAD_LETTER_QUEUE {
        int id PK
        int job_id FK UK
        int queue_id FK
        text reason
        int attempt_count
        bool resolved
    }
    WORKER {
        int id PK
        string name UK
        enum status "ACTIVE, DRAINING, STOPPED, DEAD"
        int max_concurrency
        int current_load
        datetime last_seen_at
    }
    WORKER_HEARTBEAT {
        int id PK
        int worker_id FK
        int active_jobs
        datetime created_at
    }
```

## Normalization

The schema is in 3NF. `RetryPolicy` is factored out as its own reusable table
rather than repeating strategy/delay columns on every `Queue` and `Job` row —
a queue has a default policy, and any individual job can override it, without
duplicating policy data.

## Key indexes

| Index | Why |
|---|---|
| `jobs(queue_id, status, run_at)` | This is the exact predicate the worker's claim query filters on (`WHERE queue_id=? AND status='QUEUED' AND run_at<=?`). Without this composite index, every poll from every worker would be a full table scan — this is the single most important index in the schema. |
| `jobs(queue_id, idempotency_key)` unique | Lets a client safely retry a submission (e.g. after a network timeout) without creating a duplicate job, scoped per-queue. |
| `scheduled_jobs(is_active, next_run_at)` | The scheduler loop's cron-materialization query filters on exactly this. |
| `worker_heartbeats(worker_id, created_at)` | Supports "heartbeat history for worker X, most recent first" without scanning the whole table. |
| `jobs.uuid` unique | External-facing stable identifier, decoupled from the internal auto-increment PK. |

## Cascade behavior

Two different deletion semantics are used deliberately:

- **`ON DELETE CASCADE`** for true parent/child ownership, where the child has
  no meaning without the parent: `Organization → Project → Queue → Job →
  JobExecution/JobLog`, and `Worker → WorkerHeartbeat`. Deleting a project
  should not leave orphaned queues and jobs behind.
- **`ON DELETE SET NULL`** for references that are historical facts rather
  than ownership: `Job.retry_policy_id`, `Job.scheduled_job_id`,
  `JobExecution.worker_id`. If someone deletes a retry policy or a recurring
  schedule definition, the jobs that already ran under it keep their
  execution history — you don't want to silently delete a job's audit trail
  because someone tidied up an unrelated config table.

In a production system handling regulated data, deleting a `Project` would
more likely be a soft-delete/archive (set a flag, retain rows) rather than a
hard cascade delete — noted here as a deliberate simplification for this
assignment.
