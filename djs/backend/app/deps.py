from fastapi import Depends, Header
from sqlalchemy.orm import Session

from app.database import get_db
from app.errors import AuthError, ForbiddenError
from app.models import User, UserRole
from app.security import decode_access_token

__all__ = ["get_db", "get_current_user", "require_role"]


def get_current_user(
    authorization: str | None = Header(default=None),
    db: Session = Depends(get_db),
) -> User:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise AuthError("Missing bearer token")
    token = authorization.split(" ", 1)[1]
    payload = decode_access_token(token)
    if not payload:
        raise AuthError("Invalid or expired token")
    user = db.get(User, int(payload["sub"]))
    if not user:
        raise AuthError("User no longer exists")
    return user


def require_role(*roles: UserRole):
    """Dependency factory for RBAC: require_role(UserRole.ADMIN)"""

    def checker(user: User = Depends(get_current_user)) -> User:
        if user.role not in roles:
            raise ForbiddenError(f"Requires role: {', '.join(r.value for r in roles)}")
        return user

    return checker
