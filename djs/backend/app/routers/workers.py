from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user
from app.errors import NotFoundError
from app.models import Worker, WorkerHeartbeat, User
from app.schemas import WorkerOut

router = APIRouter(prefix="/api/workers", tags=["workers"])


@router.get("", response_model=list[WorkerOut])
def list_workers(db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return db.query(Worker).order_by(Worker.started_at.desc()).all()


@router.get("/{worker_id}", response_model=WorkerOut)
def get_worker(worker_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    worker = db.get(Worker, worker_id)
    if not worker:
        raise NotFoundError("Worker", worker_id)
    return worker


@router.get("/{worker_id}/heartbeats")
def get_worker_heartbeats(worker_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    worker = db.get(Worker, worker_id)
    if not worker:
        raise NotFoundError("Worker", worker_id)
    rows = (
        db.query(WorkerHeartbeat)
        .filter(WorkerHeartbeat.worker_id == worker_id)
        .order_by(WorkerHeartbeat.created_at.desc())
        .limit(50)
        .all()
    )
    return [{"active_jobs": r.active_jobs, "created_at": r.created_at} for r in rows]
