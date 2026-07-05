"""
Relational schema for the distributed job scheduler.

Design notes (see docs/ER_DIAGRAM.md and docs/DESIGN_DECISIONS.md for full rationale):
- Every FK that represents "belongs to and dies with its parent" cascades on delete
  (Project->Queue->Job->JobExecution/JobLog, Worker->WorkerHeartbeat).
- FKs that represent "historical reference" use SET NULL so history survives deletion
  of the referenced config object (Job.retry_policy_id, Job.scheduled_job_id).
- The (queue_id, status, run_at) composite index on jobs is the single most important
  index in the schema: it's exactly the predicate the worker's claim query filters on.
- idempotency_key has a partial unique index scoped to queue_id so a client can safely
  retry a submission without creating a duplicate job.
"""
import enum
import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    Column, Integer, String, Text, Boolean, DateTime, Float, ForeignKey,
    Enum, UniqueConstraint, Index, CheckConstraint
)
from sqlalchemy.orm import relationship

from app.database import Base


def utcnow():
    return datetime.now(timezone.utc)


def gen_uuid():
    return str(uuid.uuid4())


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class UserRole(str, enum.Enum):
    ADMIN = "ADMIN"       # full access: manage org, projects, queues, users
    MEMBER = "MEMBER"     # create/manage jobs and queues within assigned projects
    VIEWER = "VIEWER"     # read-only dashboard access


class QueueStatus(str, enum.Enum):
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"


class RetryStrategy(str, enum.Enum):
    FIXED = "FIXED"
    LINEAR = "LINEAR"
    EXPONENTIAL = "EXPONENTIAL"


class JobType(str, enum.Enum):
    IMMEDIATE = "IMMEDIATE"
    DELAYED = "DELAYED"
    SCHEDULED = "SCHEDULED"
    RECURRING = "RECURRING"
    BATCH = "BATCH"


class JobStatus(str, enum.Enum):
    SCHEDULED = "SCHEDULED"     # waiting for run_at to arrive
    QUEUED = "QUEUED"           # eligible to be claimed now
    CLAIMED = "CLAIMED"         # atomically claimed by a worker, not yet running
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"           # terminal for this attempt; may transition to RETRYING or DEAD_LETTER
    RETRYING = "RETRYING"       # scheduled for a future retry attempt
    DEAD_LETTER = "DEAD_LETTER" # permanent failure, moved to DLQ
    CANCELLED = "CANCELLED"


class ExecutionStatus(str, enum.Enum):
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class WorkerStatus(str, enum.Enum):
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"   # graceful shutdown in progress, finishing in-flight jobs
    STOPPED = "STOPPED"     # shut down cleanly
    DEAD = "DEAD"           # heartbeat timed out


class LogLevel(str, enum.Enum):
    INFO = "INFO"
    WARN = "WARN"
    ERROR = "ERROR"


# ---------------------------------------------------------------------------
# Core org / auth
# ---------------------------------------------------------------------------

class Organization(Base):
    __tablename__ = "organizations"

    id = Column(Integer, primary_key=True)
    name = Column(String(255), nullable=False, unique=True)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    projects = relationship("Project", back_populates="organization", cascade="all, delete-orphan")
    users = relationship("User", back_populates="organization", cascade="all, delete-orphan")


class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True)
    org_id = Column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    email = Column(String(255), nullable=False, unique=True, index=True)
    hashed_password = Column(String(255), nullable=False)
    role = Column(Enum(UserRole), nullable=False, default=UserRole.MEMBER)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    organization = relationship("Organization", back_populates="users")


# ---------------------------------------------------------------------------
# Projects / Queues / Retry policies
# ---------------------------------------------------------------------------

class Project(Base):
    __tablename__ = "projects"
    __table_args__ = (UniqueConstraint("org_id", "name", name="uq_project_org_name"),)

    id = Column(Integer, primary_key=True)
    org_id = Column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    description = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    organization = relationship("Organization", back_populates="projects")
    queues = relationship("Queue", back_populates="project", cascade="all, delete-orphan")


class RetryPolicy(Base):
    """Reusable retry policy. Queues have a default; individual jobs may override."""
    __tablename__ = "retry_policies"

    id = Column(Integer, primary_key=True)
    org_id = Column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    name = Column(String(120), nullable=False)
    strategy = Column(Enum(RetryStrategy), nullable=False, default=RetryStrategy.EXPONENTIAL)
    base_delay_seconds = Column(Integer, nullable=False, default=5)
    max_delay_seconds = Column(Integer, nullable=False, default=3600)
    max_retries = Column(Integer, nullable=False, default=3)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    __table_args__ = (
        CheckConstraint("base_delay_seconds > 0", name="ck_retry_base_delay_positive"),
        CheckConstraint("max_retries >= 0", name="ck_retry_max_retries_nonneg"),
    )


class Queue(Base):
    __tablename__ = "queues"
    __table_args__ = (
        UniqueConstraint("project_id", "name", name="uq_queue_project_name"),
        Index("ix_queue_project_status", "project_id", "status"),
    )

    id = Column(Integer, primary_key=True)
    project_id = Column(Integer, ForeignKey("projects.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    priority = Column(Integer, nullable=False, default=0)  # higher = served first, all else equal
    concurrency_limit = Column(Integer, nullable=False, default=5)  # max concurrently RUNNING jobs
    status = Column(Enum(QueueStatus), nullable=False, default=QueueStatus.ACTIVE)
    default_retry_policy_id = Column(Integer, ForeignKey("retry_policies.id", ondelete="SET NULL"), nullable=True)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    project = relationship("Project", back_populates="queues")
    default_retry_policy = relationship("RetryPolicy")
    jobs = relationship("Job", back_populates="queue", cascade="all, delete-orphan")


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------

class ScheduledJob(Base):
    """
    Template/definition for a RECURRING job. The scheduler loop reads active rows
    here, and whenever `next_run_at` is due, materializes a concrete Job row
    (status=QUEUED) and advances next_run_at using the cron expression.
    """
    __tablename__ = "scheduled_jobs"
    __table_args__ = (Index("ix_scheduledjob_active_next_run", "is_active", "next_run_at"),)

    id = Column(Integer, primary_key=True)
    queue_id = Column(Integer, ForeignKey("queues.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    handler = Column(String(255), nullable=False)
    payload = Column(Text, nullable=True)  # JSON-encoded
    cron_expression = Column(String(120), nullable=False)
    priority = Column(Integer, nullable=False, default=0)
    retry_policy_id = Column(Integer, ForeignKey("retry_policies.id", ondelete="SET NULL"), nullable=True)
    is_active = Column(Boolean, nullable=False, default=True)
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    next_run_at = Column(DateTime(timezone=True), nullable=False, index=True)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    queue = relationship("Queue")
    retry_policy = relationship("RetryPolicy")


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        # This is the index the worker's claim query hits on every poll.
        Index("ix_job_queue_status_runat", "queue_id", "status", "run_at"),
        UniqueConstraint("queue_id", "idempotency_key", name="uq_job_queue_idempotency"),
    )

    id = Column(Integer, primary_key=True)
    uuid = Column(String(36), default=gen_uuid, unique=True, nullable=False, index=True)
    queue_id = Column(Integer, ForeignKey("queues.id", ondelete="CASCADE"), nullable=False, index=True)

    job_type = Column(Enum(JobType), nullable=False)
    handler = Column(String(255), nullable=False)     # name of the registered handler function to execute
    payload = Column(Text, nullable=True)              # JSON-encoded arguments
    idempotency_key = Column(String(255), nullable=True)

    status = Column(Enum(JobStatus), nullable=False, default=JobStatus.QUEUED, index=True)
    priority = Column(Integer, nullable=False, default=0)  # overrides queue priority if set higher

    run_at = Column(DateTime(timezone=True), nullable=False, default=utcnow)  # eligible-to-run timestamp
    attempt = Column(Integer, nullable=False, default=0)
    max_retries = Column(Integer, nullable=False, default=3)
    retry_policy_id = Column(Integer, ForeignKey("retry_policies.id", ondelete="SET NULL"), nullable=True)

    batch_id = Column(String(36), nullable=True, index=True)
    scheduled_job_id = Column(Integer, ForeignKey("scheduled_jobs.id", ondelete="SET NULL"), nullable=True)

    claimed_by = Column(Integer, ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    claimed_at = Column(DateTime(timezone=True), nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)

    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    updated_at = Column(DateTime(timezone=True), default=utcnow, onupdate=utcnow, nullable=False)

    queue = relationship("Queue", back_populates="jobs")
    retry_policy = relationship("RetryPolicy")
    worker = relationship("Worker")
    executions = relationship("JobExecution", back_populates="job", cascade="all, delete-orphan")
    logs = relationship("JobLog", back_populates="job", cascade="all, delete-orphan")


class JobExecution(Base):
    """One row per attempt. Gives full retry history for a job."""
    __tablename__ = "job_executions"
    __table_args__ = (Index("ix_execution_job", "job_id"),)

    id = Column(Integer, primary_key=True)
    job_id = Column(Integer, ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False)
    worker_id = Column(Integer, ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    attempt_number = Column(Integer, nullable=False)
    status = Column(Enum(ExecutionStatus), nullable=False, default=ExecutionStatus.RUNNING)
    started_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    duration_ms = Column(Integer, nullable=True)
    result = Column(Text, nullable=True)
    error = Column(Text, nullable=True)

    job = relationship("Job", back_populates="executions")
    worker = relationship("Worker")


class JobLog(Base):
    __tablename__ = "job_logs"
    __table_args__ = (Index("ix_joblog_job", "job_id"),)

    id = Column(Integer, primary_key=True)
    job_id = Column(Integer, ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False)
    execution_id = Column(Integer, ForeignKey("job_executions.id", ondelete="CASCADE"), nullable=True)
    level = Column(Enum(LogLevel), nullable=False, default=LogLevel.INFO)
    message = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    job = relationship("Job", back_populates="logs")


class DeadLetterQueue(Base):
    """Permanent failures land here once retries are exhausted."""
    __tablename__ = "dead_letter_queue"

    id = Column(Integer, primary_key=True)
    job_id = Column(Integer, ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, unique=True)
    queue_id = Column(Integer, ForeignKey("queues.id", ondelete="CASCADE"), nullable=False, index=True)
    reason = Column(Text, nullable=False)
    payload_snapshot = Column(Text, nullable=True)
    attempt_count = Column(Integer, nullable=False)
    resolved = Column(Boolean, nullable=False, default=False)  # true once manually retried/dismissed
    failed_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    job = relationship("Job")
    queue = relationship("Queue")


# ---------------------------------------------------------------------------
# Workers
# ---------------------------------------------------------------------------

class Worker(Base):
    __tablename__ = "workers"

    id = Column(Integer, primary_key=True)
    name = Column(String(255), nullable=False, unique=True)
    status = Column(Enum(WorkerStatus), nullable=False, default=WorkerStatus.ACTIVE)
    max_concurrency = Column(Integer, nullable=False, default=5)
    current_load = Column(Integer, nullable=False, default=0)  # active job count, updated with heartbeats
    started_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    stopped_at = Column(DateTime(timezone=True), nullable=True)
    last_seen_at = Column(DateTime(timezone=True), default=utcnow, nullable=False, index=True)

    heartbeats = relationship("WorkerHeartbeat", back_populates="worker", cascade="all, delete-orphan")


class WorkerHeartbeat(Base):
    __tablename__ = "worker_heartbeats"
    __table_args__ = (Index("ix_heartbeat_worker_time", "worker_id", "created_at"),)

    id = Column(Integer, primary_key=True)
    worker_id = Column(Integer, ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    active_jobs = Column(Integer, nullable=False, default=0)
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)

    worker = relationship("Worker", back_populates="heartbeats")
