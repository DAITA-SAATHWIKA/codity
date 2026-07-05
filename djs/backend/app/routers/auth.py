from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user
from app.errors import ConflictError, AuthError
from app.models import User, Organization, UserRole
from app.schemas import RegisterRequest, LoginRequest, TokenResponse, UserOut
from app.security import hash_password, verify_password, create_access_token

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/register", response_model=TokenResponse, status_code=201)
def register(body: RegisterRequest, db: Session = Depends(get_db)):
    if db.query(User).filter(User.email == body.email).first():
        raise ConflictError("A user with this email already exists")

    org = db.query(Organization).filter(Organization.name == body.org_name).first()
    is_new_org = org is None
    if not org:
        org = Organization(name=body.org_name)
        db.add(org)
        db.flush()

    # First user of a brand-new org is ADMIN; joining an existing org grants MEMBER.
    user = User(
        org_id=org.id,
        email=body.email,
        hashed_password=hash_password(body.password),
        role=UserRole.ADMIN if is_new_org else UserRole.MEMBER,
    )
    db.add(user)
    db.commit()
    db.refresh(user)

    token = create_access_token(subject=str(user.id), extra={"org_id": user.org_id, "role": user.role.value})
    return TokenResponse(access_token=token)


@router.post("/login", response_model=TokenResponse)
def login(body: LoginRequest, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.email == body.email).first()
    if not user or not verify_password(body.password, user.hashed_password):
        raise AuthError("Invalid email or password")
    token = create_access_token(subject=str(user.id), extra={"org_id": user.org_id, "role": user.role.value})
    return TokenResponse(access_token=token)


@router.get("/me", response_model=UserOut)
def me(user: User = Depends(get_current_user)):
    return user
