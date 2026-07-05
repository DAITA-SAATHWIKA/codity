import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from croniter import croniter
from fastapi import APIRouter, Depends, Query
from sqlalchemy import or_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user
from app.errors import NotFoundError, ValidationError, ConflictError
from app.models import (
    Job, JobType, JobStatus, JobExecution, JobLog, LogLevel, Queue, ScheduledJob,
    DeadLetterQueue, User, RetryPolicy,
)
from app.schemas import JobCreate, JobOut, JobDetailOut, JobExecutionOut, JobLogOut, Page
from app.pagination import PageParams, paginate

router = APIRouter(prefix="/api/queues/{queue_id}/jobs", tags=["jobs"])
job_router = APIRouter(prefix="/api/jobs", tags=["jobs"])


def _get_queue_or_404(db, queue_id, org_id) -> Queue:
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != org_id:
        raise NotFoundError("Queue", queue_id)
    return queue


def _default_max_retries(db, queue: Queue, override: Optional[int]) -> int:
    if override is not None:
        return override
    if queue.default_retry_policy:
        return queue.default_retry_policy.max_retries
    return 3


def _validate_retry_policy(db: Session, policy_id: int | None, org_id: int):
    if policy_id is None:
        return
    policy = (
        db.query(RetryPolicy)
        .filter(RetryPolicy.id == policy_id)
        .filter(or_(RetryPolicy.org_id == org_id, RetryPolicy.org_id.is_(None)))
        .first()
    )
    if not policy:
        raise NotFoundError("RetryPolicy", policy_id)


def _build_job(queue: Queue, body: JobCreate, run_at: datetime, status: JobStatus, batch_id: str | None = None) -> Job:
    return Job(
        queue_id=queue.id,
        job_type=body.job_type,
        handler=body.handler,
        payload=json.dumps(body.payload) if body.payload is not None else None,
        idempotency_key=body.idempotency_key,
        status=status,
        priority=body.priority,
        run_at=run_at,
        max_retries=body.max_retries if body.max_retries is not None else (
            queue.default_retry_policy.max_retries if queue.default_retry_policy else 3
        ),
        retry_policy_id=body.retry_policy_id or queue.default_retry_policy_id,
        batch_id=batch_id,
    )


@router.post("", status_code=201)
def create_job(queue_id: int, body: JobCreate, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    queue = _get_queue_or_404(db, queue_id, user.org_id)
    _validate_retry_policy(db, body.retry_policy_id, user.org_id)
    now = datetime.now(timezone.utc)

    if body.job_type == JobType.IMMEDIATE:
        job = _build_job(queue, body, run_at=now, status=JobStatus.QUEUED)
        db.add(job)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            raise ConflictError(f"A job with idempotency_key '{body.idempotency_key}' already exists in this queue")
        db.refresh(job)
        return JobOut.model_validate(job)

    if body.job_type == JobType.DELAYED:
        if not body.delay_seconds or body.delay_seconds <= 0:
            raise ValidationError("DELAYED jobs require a positive delay_seconds")
        job = _build_job(queue, body, run_at=now + timedelta(seconds=body.delay_seconds), status=JobStatus.SCHEDULED)
        db.add(job)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            raise ConflictError(f"A job with idempotency_key '{body.idempotency_key}' already exists in this queue")
        db.refresh(job)
        return JobOut.model_validate(job)

    if body.job_type == JobType.SCHEDULED:
        if not body.run_at:
            raise ValidationError("SCHEDULED jobs require run_at")
        status = JobStatus.QUEUED if body.run_at <= now else JobStatus.SCHEDULED
        job = _build_job(queue, body, run_at=body.run_at, status=status)
        db.add(job)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            raise ConflictError(f"A job with idempotency_key '{body.idempotency_key}' already exists in this queue")
        db.refresh(job)
        return JobOut.model_validate(job)

    if body.job_type == JobType.RECURRING:
        if not body.cron_expression:
            raise ValidationError("RECURRING jobs require cron_expression")
        if not croniter.is_valid(body.cron_expression):
            raise ValidationError(f"Invalid cron expression: {body.cron_expression}")
        sched = ScheduledJob(
            queue_id=queue.id,
            name=body.name or f"{body.handler}-recurring",
            handler=body.handler,
            payload=json.dumps(body.payload) if body.payload is not None else None,
            cron_expression=body.cron_expression,
            priority=body.priority,
            retry_policy_id=body.retry_policy_id or queue.default_retry_policy_id,
            is_active=True,
            next_run_at=croniter(body.cron_expression, now).get_next(datetime),
        )
        db.add(sched)
        db.commit()
        db.refresh(sched)
        return {
            "scheduled_job_id": sched.id, "queue_id": queue.id, "handler": sched.handler,
            "cron_expression": sched.cron_expression, "next_run_at": sched.next_run_at,
            "is_active": sched.is_active,
        }

    if body.job_type == JobType.BATCH:
        if not body.items:
            raise ValidationError("BATCH jobs require a non-empty items list")
        batch_id = str(uuid.uuid4())
        jobs = []
        for item in body.items:
            item_body = body.model_copy(update={"payload": item})
            job = _build_job(queue, item_body, run_at=now, status=JobStatus.QUEUED, batch_id=batch_id)
            db.add(job)
            jobs.append(job)
        db.commit()
        for job in jobs:
            db.refresh(job)
        return {"batch_id": batch_id, "job_count": len(jobs), "jobs": [JobOut.model_validate(j) for j in jobs]}

    raise ValidationError(f"Unsupported job_type: {body.job_type}")


@router.get("", response_model=Page)
def list_jobs_for_queue(
    queue_id: int,
    status_filter: Optional[JobStatus] = Query(default=None, alias="status"),
    handler: Optional[str] = Query(default=None),
    batch_id: Optional[str] = Query(default=None),
    params: PageParams = Depends(),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    _get_queue_or_404(db, queue_id, user.org_id)
    q = db.query(Job).filter(Job.queue_id == queue_id)
    if status_filter:
        q = q.filter(Job.status == status_filter)
    if handler:
        q = q.filter(Job.handler == handler)
    if batch_id:
        q = q.filter(Job.batch_id == batch_id)
    q = q.order_by(Job.created_at.desc())
    page = paginate(q, params)
    page["items"] = [JobOut.model_validate(j) for j in page["items"]]
    return page


@job_router.get("", response_model=Page)
def list_all_jobs(
    status_filter: Optional[JobStatus] = Query(default=None, alias="status"),
    job_type: Optional[JobType] = Query(default=None),
    project_id: Optional[int] = Query(default=None),
    params: PageParams = Depends(),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    """Cross-queue job explorer, scoped to the caller's organization."""
    q = db.query(Job).join(Queue).join(Queue.project).filter(Queue.project.has(org_id=user.org_id))
    if status_filter:
        q = q.filter(Job.status == status_filter)
    if job_type:
        q = q.filter(Job.job_type == job_type)
    if project_id:
        q = q.filter(Queue.project_id == project_id)
    q = q.order_by(Job.created_at.desc())
    page = paginate(q, params)
    page["items"] = [JobOut.model_validate(j) for j in page["items"]]
    return page


@job_router.get("/{job_id}", response_model=JobDetailOut)
def get_job(job_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    job = db.get(Job, job_id)
    if not job or job.queue.project.org_id != user.org_id:
        raise NotFoundError("Job", job_id)
    return job


@job_router.get("/{job_id}/executions", response_model=list[JobExecutionOut])
def get_job_executions(job_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    job = db.get(Job, job_id)
    if not job or job.queue.project.org_id != user.org_id:
        raise NotFoundError("Job", job_id)
    return db.query(JobExecution).filter(JobExecution.job_id == job_id).order_by(JobExecution.attempt_number).all()


@job_router.get("/{job_id}/logs", response_model=list[JobLogOut])
def get_job_logs(job_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    job = db.get(Job, job_id)
    if not job or job.queue.project.org_id != user.org_id:
        raise NotFoundError("Job", job_id)
    return db.query(JobLog).filter(JobLog.job_id == job_id).order_by(JobLog.created_at).all()


@job_router.post("/{job_id}/cancel", response_model=JobOut)
def cancel_job(job_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    job = db.get(Job, job_id)
    if not job or job.queue.project.org_id != user.org_id:
        raise NotFoundError("Job", job_id)
    if job.status in (JobStatus.QUEUED, JobStatus.SCHEDULED, JobStatus.RETRYING):
        job.status = JobStatus.CANCELLED
        db.commit()
        db.refresh(job)
    else:
        raise ValidationError(f"Cannot cancel a job in status {job.status.value}")
    return job


@job_router.post("/{job_id}/retry", response_model=JobOut)
def retry_job(job_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    """Manually re-queue a FAILED or DEAD_LETTER job (e.g. from the dashboard)."""
    job = db.get(Job, job_id)
    if not job or job.queue.project.org_id != user.org_id:
        raise NotFoundError("Job", job_id)
    if job.status not in (JobStatus.FAILED, JobStatus.DEAD_LETTER):
        raise ValidationError(f"Cannot retry a job in status {job.status.value}")
    job.status = JobStatus.QUEUED
    job.run_at = datetime.now(timezone.utc)
    job.claimed_by = None
    job.claimed_at = None
    dlq_entry = db.query(DeadLetterQueue).filter(DeadLetterQueue.job_id == job.id).first()
    if dlq_entry:
        dlq_entry.resolved = True
    db.add(JobLog(job_id=job.id, level=LogLevel.INFO, message="manually re-queued from dashboard"))
    db.commit()
    db.refresh(job)
    return job
