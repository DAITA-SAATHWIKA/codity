from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user
from app.models import Job, JobStatus, JobExecution, ExecutionStatus, Queue, Worker, WorkerStatus, User
from app.config import settings

router = APIRouter(prefix="/api/metrics", tags=["metrics"])


@router.get("/overview")
def overview(db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    status_rows = (
        db.query(Job.status, func.count(Job.id))
        .join(Queue, Job.queue_id == Queue.id)
        .filter(Queue.project.has(org_id=user.org_id))
        .group_by(Job.status)
        .all()
    )
    by_status = {s.value: c for s, c in status_rows}

    since = datetime.now(timezone.utc) - timedelta(minutes=10)
    completed_recent = (
        db.query(func.count(JobExecution.id))
        .join(Job, JobExecution.job_id == Job.id)
        .join(Queue, Job.queue_id == Queue.id)
        .filter(
            Queue.project.has(org_id=user.org_id),
            JobExecution.status == ExecutionStatus.COMPLETED,
            JobExecution.finished_at >= since,
        )
        .scalar()
    ) or 0

    avg_duration = (
        db.query(func.avg(JobExecution.duration_ms))
        .join(Job, JobExecution.job_id == Job.id)
        .join(Queue, Job.queue_id == Queue.id)
        .filter(Queue.project.has(org_id=user.org_id), JobExecution.status == ExecutionStatus.COMPLETED)
        .scalar()
    )

    cutoff = datetime.now(timezone.utc) - timedelta(seconds=settings.WORKER_HEARTBEAT_TIMEOUT_SECONDS)
    active_workers = db.query(Worker).filter(Worker.status == WorkerStatus.ACTIVE, Worker.last_seen_at >= cutoff).count()
    total_workers = db.query(Worker).count()
    queue_count = db.query(Queue).filter(Queue.project.has(org_id=user.org_id)).count()

    return {
        "jobs_by_status": by_status,
        "throughput_last_10min": completed_recent,
        "avg_duration_ms": round(avg_duration, 1) if avg_duration else None,
        "active_workers": active_workers,
        "total_workers": total_workers,
        "queue_count": queue_count,
    }
