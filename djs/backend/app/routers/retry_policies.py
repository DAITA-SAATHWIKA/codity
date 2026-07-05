from fastapi import APIRouter, Depends
from sqlalchemy import or_
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user
from app.errors import NotFoundError
from app.models import RetryPolicy, User
from app.schemas import RetryPolicyCreate, RetryPolicyOut

router = APIRouter(prefix="/api/retry-policies", tags=["retry-policies"])


@router.post("", response_model=RetryPolicyOut, status_code=201)
def create_policy(body: RetryPolicyCreate, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    policy = RetryPolicy(org_id=user.org_id, **body.model_dump())
    db.add(policy)
    db.commit()
    db.refresh(policy)
    return policy


@router.get("", response_model=list[RetryPolicyOut])
def list_policies(db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return (
        db.query(RetryPolicy)
        .filter(or_(RetryPolicy.org_id == user.org_id, RetryPolicy.org_id.is_(None)))
        .order_by(RetryPolicy.id)
        .all()
    )


@router.get("/{policy_id}", response_model=RetryPolicyOut)
def get_policy(policy_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    policy = (
        db.query(RetryPolicy)
        .filter(RetryPolicy.id == policy_id)
        .filter(or_(RetryPolicy.org_id == user.org_id, RetryPolicy.org_id.is_(None)))
        .first()
    )
    if not policy:
        raise NotFoundError("RetryPolicy", policy_id)
    return policy
