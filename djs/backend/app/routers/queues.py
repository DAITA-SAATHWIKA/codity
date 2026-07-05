from fastapi import APIRouter, Depends
from sqlalchemy import or_
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user, require_role
from app.errors import NotFoundError, ConflictError
from app.models import Queue, Project, Job, JobStatus, User, UserRole, QueueStatus, RetryPolicy
from app.schemas import QueueCreate, QueueUpdate, QueueOut, QueueStats

router = APIRouter(prefix="/api/projects/{project_id}/queues", tags=["queues"])
queue_router = APIRouter(prefix="/api/queues", tags=["queues"])  # cross-project operations


def _get_project_or_404(db, project_id, org_id):
    project = db.query(Project).filter(Project.id == project_id, Project.org_id == org_id).first()
    if not project:
        raise NotFoundError("Project", project_id)
    return project


def _validate_retry_policy(db, policy_id: int | None, org_id: int):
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


@router.post("", response_model=QueueOut, status_code=201)
def create_queue(
    project_id: int, body: QueueCreate, db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MEMBER)),
):
    _get_project_or_404(db, project_id, user.org_id)
    _validate_retry_policy(db, body.default_retry_policy_id, user.org_id)
    if db.query(Queue).filter(Queue.project_id == project_id, Queue.name == body.name).first():
        raise ConflictError(f"Queue '{body.name}' already exists in this project")
    queue = Queue(project_id=project_id, **body.model_dump())
    db.add(queue)
    db.commit()
    db.refresh(queue)
    return queue


@router.get("", response_model=list[QueueOut])
def list_queues(project_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    _get_project_or_404(db, project_id, user.org_id)
    return db.query(Queue).filter(Queue.project_id == project_id).order_by(Queue.priority.desc()).all()


@queue_router.get("/{queue_id}", response_model=QueueOut)
def get_queue(queue_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != user.org_id:
        raise NotFoundError("Queue", queue_id)
    return queue


@queue_router.patch("/{queue_id}", response_model=QueueOut)
def update_queue(
    queue_id: int, body: QueueUpdate, db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MEMBER)),
):
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != user.org_id:
        raise NotFoundError("Queue", queue_id)
    _validate_retry_policy(db, body.default_retry_policy_id, user.org_id)
    for field, value in body.model_dump(exclude_unset=True).items():
        setattr(queue, field, value)
    db.commit()
    db.refresh(queue)
    return queue


@queue_router.post("/{queue_id}/pause", response_model=QueueOut)
def pause_queue(queue_id: int, db: Session = Depends(get_db), user: User = Depends(require_role(UserRole.ADMIN, UserRole.MEMBER))):
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != user.org_id:
        raise NotFoundError("Queue", queue_id)
    queue.status = QueueStatus.PAUSED
    db.commit()
    db.refresh(queue)
    return queue


@queue_router.post("/{queue_id}/resume", response_model=QueueOut)
def resume_queue(queue_id: int, db: Session = Depends(get_db), user: User = Depends(require_role(UserRole.ADMIN, UserRole.MEMBER))):
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != user.org_id:
        raise NotFoundError("Queue", queue_id)
    queue.status = QueueStatus.ACTIVE
    db.commit()
    db.refresh(queue)
    return queue


@queue_router.get("/{queue_id}/stats", response_model=QueueStats)
def queue_stats(queue_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != user.org_id:
        raise NotFoundError("Queue", queue_id)
    rows = (
        db.query(Job.status, func.count(Job.id))
        .filter(Job.queue_id == queue_id)
        .group_by(Job.status)
        .all()
    )
    counts = {status.value.lower(): 0 for status in JobStatus}
    for status, count in rows:
        counts[status.value.lower()] = count
    return QueueStats(
        queue_id=queue_id,
        queued=counts["queued"], scheduled=counts["scheduled"], claimed=counts["claimed"],
        running=counts["running"], completed=counts["completed"], failed=counts["failed"],
        retrying=counts["retrying"], dead_letter=counts["dead_letter"], cancelled=counts["cancelled"],
    )


@queue_router.delete("/{queue_id}", status_code=204)
def delete_queue(queue_id: int, db: Session = Depends(get_db), user: User = Depends(require_role(UserRole.ADMIN))):
    queue = db.get(Queue, queue_id)
    if not queue or queue.project.org_id != user.org_id:
        raise NotFoundError("Queue", queue_id)
    db.delete(queue)
    db.commit()
