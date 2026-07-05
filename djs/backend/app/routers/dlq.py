from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user
from app.models import DeadLetterQueue, Queue, User
from app.schemas import DLQOut, Page
from app.pagination import PageParams, paginate

router = APIRouter(prefix="/api/dlq", tags=["dead-letter-queue"])


@router.get("", response_model=Page)
def list_dlq(
    resolved: bool | None = Query(default=None),
    params: PageParams = Depends(),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    q = (
        db.query(DeadLetterQueue)
        .join(Queue, DeadLetterQueue.queue_id == Queue.id)
        .filter(Queue.project.has(org_id=user.org_id))
    )
    if resolved is not None:
        q = q.filter(DeadLetterQueue.resolved == resolved)
    q = q.order_by(DeadLetterQueue.failed_at.desc())
    page = paginate(q, params)
    page["items"] = [DLQOut.model_validate(x) for x in page["items"]]
    return page
