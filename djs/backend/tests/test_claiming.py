import threading

from app.database import SessionLocal
from app.models import Job, JobType, JobStatus, Worker
from app.worker.claim import claim_jobs


def _make_jobs(db, queue_id, count):
    for _ in range(count):
        db.add(Job(queue_id=queue_id, job_type=JobType.IMMEDIATE, handler="echo", status=JobStatus.QUEUED))
    db.commit()


def _make_worker(db, name):
    w = Worker(name=name)
    db.add(w)
    db.commit()
    db.refresh(w)
    return w.id


def test_single_worker_claims_exactly_requested_amount(queue_id, db_session):
    _make_jobs(db_session, queue_id, 10)
    worker_id = _make_worker(db_session, "w1")

    claimed = claim_jobs(db_session, queue_id, worker_id, limit=4)

    assert len(claimed) == 4
    assert all(j.status == JobStatus.CLAIMED for j in claimed)
    remaining_queued = db_session.query(Job).filter(Job.queue_id == queue_id, Job.status == JobStatus.QUEUED).count()
    assert remaining_queued == 6


def test_claim_never_returns_more_than_available(queue_id, db_session):
    _make_jobs(db_session, queue_id, 3)
    worker_id = _make_worker(db_session, "w1")

    claimed = claim_jobs(db_session, queue_id, worker_id, limit=10)

    assert len(claimed) == 3


def test_concurrent_workers_never_double_claim(queue_id, db_session):
    """
    The critical reliability property: N jobs, M concurrent workers racing for
    them. Every job must be claimed by exactly one worker -- no duplicates,
    no lost jobs.
    """
    total_jobs = 50
    num_workers = 5
    _make_jobs(db_session, queue_id, total_jobs)

    worker_ids = [_make_worker(db_session, f"race-{i}") for i in range(num_workers)]

    all_claimed_ids = []
    lock = threading.Lock()

    def worker_loop(worker_id):
        session = SessionLocal()
        try:
            local_claimed = []
            while True:
                jobs = claim_jobs(session, queue_id, worker_id, limit=1)
                if not jobs:
                    break
                local_claimed.append(jobs[0].id)
            with lock:
                all_claimed_ids.extend(local_claimed)
        finally:
            session.close()

    threads = [threading.Thread(target=worker_loop, args=(wid,)) for wid in worker_ids]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert len(all_claimed_ids) == total_jobs, "every job should be claimed exactly once"
    assert len(set(all_claimed_ids)) == total_jobs, "no job should be claimed by more than one worker"

    still_queued = db_session.query(Job).filter(Job.queue_id == queue_id, Job.status == JobStatus.QUEUED).count()
    assert still_queued == 0


def test_claim_respects_priority_order(queue_id, db_session):
    low = Job(queue_id=queue_id, job_type=JobType.IMMEDIATE, handler="echo", status=JobStatus.QUEUED, priority=0)
    high = Job(queue_id=queue_id, job_type=JobType.IMMEDIATE, handler="echo", status=JobStatus.QUEUED, priority=10)
    db_session.add_all([low, high])
    db_session.commit()
    worker_id = _make_worker(db_session, "w1")

    claimed = claim_jobs(db_session, queue_id, worker_id, limit=1)

    assert claimed[0].id == high.id, "higher priority job should be claimed first"


def test_claim_ignores_jobs_not_yet_due(queue_id, db_session):
    from datetime import datetime, timedelta, timezone

    future_job = Job(
        queue_id=queue_id, job_type=JobType.SCHEDULED, handler="echo",
        status=JobStatus.QUEUED, run_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    db_session.add(future_job)
    db_session.commit()
    worker_id = _make_worker(db_session, "w1")

    claimed = claim_jobs(db_session, queue_id, worker_id, limit=10)

    assert claimed == []
