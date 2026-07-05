from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.deps import get_db, get_current_user, require_role
from app.errors import NotFoundError, ConflictError
from app.models import Project, User, UserRole
from app.schemas import ProjectCreate, ProjectOut

router = APIRouter(prefix="/api/projects", tags=["projects"])


@router.post("", response_model=ProjectOut, status_code=201)
def create_project(
    body: ProjectCreate,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MEMBER)),
):
    if db.query(Project).filter(Project.org_id == user.org_id, Project.name == body.name).first():
        raise ConflictError(f"Project '{body.name}' already exists in this organization")
    project = Project(org_id=user.org_id, name=body.name, description=body.description)
    db.add(project)
    db.commit()
    db.refresh(project)
    return project


@router.get("", response_model=list[ProjectOut])
def list_projects(db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return db.query(Project).filter(Project.org_id == user.org_id).order_by(Project.created_at.desc()).all()


@router.get("/{project_id}", response_model=ProjectOut)
def get_project(project_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    project = db.query(Project).filter(Project.id == project_id, Project.org_id == user.org_id).first()
    if not project:
        raise NotFoundError("Project", project_id)
    return project


@router.delete("/{project_id}", status_code=204)
def delete_project(
    project_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN)),
):
    project = db.query(Project).filter(Project.id == project_id, Project.org_id == user.org_id).first()
    if not project:
        raise NotFoundError("Project", project_id)
    db.delete(project)  # cascades to queues -> jobs -> executions/logs
    db.commit()
