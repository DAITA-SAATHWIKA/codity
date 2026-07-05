from datetime import datetime
from typing import Optional, Any

from pydantic import BaseModel, EmailStr, Field

from app.models import UserRole, QueueStatus, RetryStrategy, JobType, JobStatus, WorkerStatus, ExecutionStatus


# ---------- Auth ----------

class RegisterRequest(BaseModel):
    org_name: str
    email: EmailStr
    password: str = Field(min_length=8)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"


class UserOut(BaseModel):
    id: int
    email: str
    role: UserRole
    org_id: int

    class Config:
        from_attributes = True


# ---------- Projects ----------

class ProjectCreate(BaseModel):
    name: str
    description: Optional[str] = None


class ProjectOut(BaseModel):
    id: int
    name: str
    description: Optional[str]
    created_at: datetime

    class Config:
        from_attributes = True


# ---------- Retry policy ----------

class RetryPolicyCreate(BaseModel):
    name: str
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL
    base_delay_seconds: int = Field(default=5, gt=0)
    max_delay_seconds: int = Field(default=3600, gt=0)
    max_retries: int = Field(default=3, ge=0)


class RetryPolicyOut(RetryPolicyCreate):
    id: int

    class Config:
        from_attributes = True


# ---------- Queues ----------

class QueueCreate(BaseModel):
    name: str
    priority: int = 0
    concurrency_limit: int = Field(default=5, ge=1)
    default_retry_policy_id: Optional[int] = None


class QueueUpdate(BaseModel):
    priority: Optional[int] = None
    concurrency_limit: Optional[int] = Field(default=None, ge=1)
    default_retry_policy_id: Optional[int] = None
    status: Optional[QueueStatus] = None


class QueueOut(BaseModel):
    id: int
    project_id: int
    name: str
    priority: int
    concurrency_limit: int
    status: QueueStatus
    default_retry_policy_id: Optional[int]
    created_at: datetime

    class Config:
        from_attributes = True


class QueueStats(BaseModel):
    queue_id: int
    queued: int
    scheduled: int
    claimed: int
    running: int
    completed: int
    failed: int
    retrying: int
    dead_letter: int
    cancelled: int


# ---------- Jobs ----------

class JobCreate(BaseModel):
    job_type: JobType
    handler: str
    payload: Optional[dict[str, Any]] = None
    priority: int = 0
    idempotency_key: Optional[str] = None
    retry_policy_id: Optional[int] = None
    max_retries: Optional[int] = Field(default=None, ge=0)

    # DELAYED
    delay_seconds: Optional[int] = Field(default=None, gt=0)
    # SCHEDULED (one-off future run)
    run_at: Optional[datetime] = None
    # RECURRING
    cron_expression: Optional[str] = None
    name: Optional[str] = None
    # BATCH
    items: Optional[list[dict[str, Any]]] = None  # list of payloads; one job per item


class JobOut(BaseModel):
    id: int
    uuid: str
    queue_id: int
    job_type: JobType
    handler: str
    status: JobStatus
    priority: int
    run_at: datetime
    attempt: int
    max_retries: int
    batch_id: Optional[str]
    claimed_by: Optional[int]
    created_at: datetime
    updated_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]

    class Config:
        from_attributes = True


class JobDetailOut(JobOut):
    payload: Optional[str]


class JobExecutionOut(BaseModel):
    id: int
    job_id: int
    worker_id: Optional[int]
    attempt_number: int
    status: ExecutionStatus
    started_at: datetime
    finished_at: Optional[datetime]
    duration_ms: Optional[int]
    result: Optional[str]
    error: Optional[str]

    class Config:
        from_attributes = True


class JobLogOut(BaseModel):
    id: int
    job_id: int
    level: str
    message: str
    created_at: datetime

    class Config:
        from_attributes = True


# ---------- Workers ----------

class WorkerOut(BaseModel):
    id: int
    name: str
    status: WorkerStatus
    max_concurrency: int
    current_load: int
    started_at: datetime
    last_seen_at: datetime

    class Config:
        from_attributes = True


# ---------- DLQ ----------

class DLQOut(BaseModel):
    id: int
    job_id: int
    queue_id: int
    reason: str
    attempt_count: int
    resolved: bool
    failed_at: datetime

    class Config:
        from_attributes = True


# ---------- Generic paginated envelope ----------

class Page(BaseModel):
    items: list
    page: int
    page_size: int
    total: int
    total_pages: int
