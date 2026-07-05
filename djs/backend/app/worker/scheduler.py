"""
Runs as a background asyncio task inside the API process (see app/main.py
lifespan). Two responsibilities, each idempotent and safe to run concurrently
with itself since it uses ordinary conditional UPDATEs:

1. Promote jobs sitting in SCHEDULED whose run_at has arrived -> QUEUED.
   (Covers both DELAYED and one-off SCHEDULED job types, and each individual
   BATCH item, which are just Jobs with a future/immediate run_at.)

2. For each active RECURRING definition (ScheduledJob) whose next_run_at is
   due, materialize a concrete Job row and advance next_run_at via croniter.
"""
import asyncio
import json
import logging
from datetime import datetime, timezone

from croniter import croniter
from sqlalchemy import text

from app.database import SessionLocal
from app.models import Job, JobStatus, ScheduledJob, Worker, WorkerStatus, JobLog, LogLevel
from app.config import settings

logger = logging.getLogger("scheduler")


def promote_due_jobs(db) -> int:
    now = datetime.now(timezone.utc)
    result = db.execute(
        text(
            "UPDATE jobs SET status = 'QUEUED' "
            "WHERE status = 'SCHEDULED' AND run_at <= :now"
        ),
        {"now": now},
    )
    db.commit()
    return result.rowcount


def materialize_recurring_jobs(db) -> int:
    now = datetime.now(timezone.utc)
    due = (
        db.query(ScheduledJob)
        .filter(ScheduledJob.is_active.is_(True), ScheduledJob.next_run_at <= now)
        .all()
    )
    created = 0
    for sched in due:
        job = Job(
            queue_id=sched.queue_id,
            job_type="RECURRING",
            handler=sched.handler,
            payload=sched.payload,
            status=JobStatus.QUEUED,
            priority=sched.priority,
            run_at=now,
            max_retries=(sched.retry_policy.max_retries if sched.retry_policy else 3),
            retry_policy_id=sched.retry_policy_id,
            scheduled_job_id=sched.id,
        )
        db.add(job)
        sched.last_run_at = now
        sched.next_run_at = croniter(sched.cron_expression, now).get_next(datetime)
        created += 1
    if due:
        db.commit()
    return created


def reap_dead_workers(db) -> int:
    """
    Reliability safety net: if a worker's heartbeat goes silent for longer than
    WORKER_HEARTBEAT_TIMEOUT_SECONDS (crash, killed -9, network partition — anything
    that skips graceful shutdown), mark it DEAD and requeue any job it had
    CLAIMED/RUNNING so another worker can pick it up. Without this, a hard worker
    crash would strand jobs forever in CLAIMED/RUNNING.
    """
    from datetime import timedelta

    cutoff = datetime.now(timezone.utc) - timedelta(seconds=settings.WORKER_HEARTBEAT_TIMEOUT_SECONDS)
    stale_workers = (
        db.query(Worker)
        .filter(Worker.status.in_([WorkerStatus.ACTIVE, WorkerStatus.DRAINING]))
        .filter(Worker.last_seen_at < cutoff)
        .all()
    )
    reaped = 0
    for worker in stale_workers:
        worker.status = WorkerStatus.DEAD
        orphaned = (
            db.query(Job)
            .filter(Job.claimed_by == worker.id, Job.status.in_([JobStatus.CLAIMED, JobStatus.RUNNING]))
            .all()
        )
        for job in orphaned:
            job.status = JobStatus.QUEUED
            job.claimed_by = None
            job.claimed_at = None
            db.add(JobLog(job_id=job.id, level=LogLevel.WARN,
                           message=f"requeued: worker {worker.name} went silent (heartbeat timeout)"))
            reaped += 1
    if stale_workers:
        db.commit()
    return reaped


async def scheduler_loop(stop_event: asyncio.Event):
    logger.info("scheduler loop started")
    while not stop_event.is_set():
        db = SessionLocal()
        try:
            promoted = promote_due_jobs(db)
            created = materialize_recurring_jobs(db)
            reaped = reap_dead_workers(db)
            if promoted or created or reaped:
                logger.info(f"scheduler tick: promoted={promoted} recurring_created={created} reaped_jobs={reaped}")
        except Exception:
            logger.exception("scheduler tick failed")
            db.rollback()
        finally:
            db.close()
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=settings.SCHEDULER_TICK_SECONDS)
        except asyncio.TimeoutError:
            pass
    logger.info("scheduler loop stopped")
