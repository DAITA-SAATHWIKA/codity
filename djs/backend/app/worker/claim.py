"""
Atomic job claiming.

The hard requirement is: if N workers poll the same queue at the same instant,
every QUEUED job is claimed by exactly one worker. Two strategies are used
depending on the database backend:

Postgres (and other real RDBMS with row locking):
    SELECT id FROM jobs
    WHERE queue_id=:q AND status='QUEUED' AND run_at<=now()
    ORDER BY priority DESC, created_at ASC
    LIMIT :n
    FOR UPDATE SKIP LOCKED
  followed by an UPDATE of exactly those ids. SKIP LOCKED means concurrent
  workers never block on each other or double-claim -- a row already locked
  by another in-flight claim transaction is simply skipped, not waited on.

SQLite (used for local dev / the test suite; has no row locking, and the
whole database is effectively serialized through a single writer):
    UPDATE jobs SET status='CLAIMED', ...
    WHERE id = (SELECT id FROM jobs WHERE ... ORDER BY ... LIMIT 1)
      AND status='QUEUED'
  executed once per slot. Each statement is a single atomic write; because
  SQLite serializes writers, two connections cannot both succeed on the same
  row. The trade-off is one round trip per job instead of a batch -- fine for
  dev/test, not intended for high-throughput production use (see
  docs/DESIGN_DECISIONS.md).

Both paths return fully-hydrated Job ORM objects, already transitioned to
CLAIMED and stamped with claimed_by / claimed_at, with the transaction committed.
"""
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.models import Job, JobStatus
from app.database import IS_SQLITE


def claim_jobs(db: Session, queue_id: int, worker_id: int, limit: int) -> list[Job]:
    if limit <= 0:
        return []
    if IS_SQLITE:
        return _claim_sqlite(db, queue_id, worker_id, limit)
    return _claim_postgres(db, queue_id, worker_id, limit)


def _claim_postgres(db: Session, queue_id: int, worker_id: int, limit: int) -> list[Job]:
    now = datetime.now(timezone.utc)
    sql = text(
        """
        WITH candidates AS (
            SELECT id FROM jobs
            WHERE queue_id = :queue_id AND status = 'QUEUED' AND run_at <= :now
            ORDER BY priority DESC, created_at ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs
        SET status = 'CLAIMED', claimed_by = :worker_id, claimed_at = :now
        WHERE id IN (SELECT id FROM candidates)
        RETURNING id
        """
    )
    result = db.execute(sql, {"queue_id": queue_id, "now": now, "limit": limit, "worker_id": worker_id})
    ids = [row[0] for row in result.fetchall()]
    db.commit()
    if not ids:
        return []
    return db.query(Job).filter(Job.id.in_(ids)).all()


def _claim_sqlite(db: Session, queue_id: int, worker_id: int, limit: int) -> list[Job]:
    now = datetime.now(timezone.utc)
    claimed_ids = []
    single_claim = text(
        """
        UPDATE jobs
        SET status = 'CLAIMED', claimed_by = :worker_id, claimed_at = :now
        WHERE id = (
            SELECT id FROM jobs
            WHERE queue_id = :queue_id AND status = 'QUEUED' AND run_at <= :now
            ORDER BY priority DESC, created_at ASC
            LIMIT 1
        )
        AND status = 'QUEUED'
        """
    )
    for _ in range(limit):
        result = db.execute(single_claim, {"queue_id": queue_id, "now": now, "worker_id": worker_id})
        db.commit()
        if result.rowcount == 0:
            break
        # Fetch the row we just claimed (the most recently claimed by this worker in this queue).
        job = (
            db.query(Job)
            .filter(Job.queue_id == queue_id, Job.claimed_by == worker_id, Job.status == JobStatus.CLAIMED)
            .filter(~Job.id.in_(claimed_ids) if claimed_ids else True)
            .order_by(Job.claimed_at.desc())
            .first()
        )
        if job:
            claimed_ids.append(job.id)
    if not claimed_ids:
        return []
    return db.query(Job).filter(Job.id.in_(claimed_ids)).all()
