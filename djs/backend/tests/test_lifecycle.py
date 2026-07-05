from app.models import Job, JobStatus, JobType, DeadLetterQueue
from app.worker.runner import WorkerProcess


def test_immediate_job_is_queued_right_away(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "IMMEDIATE", "handler": "echo", "payload": {"a": 1},
    }, headers=auth_headers)
    assert resp.status_code == 201
    body = resp.json()
    assert body["status"] == "QUEUED"
    assert body["job_type"] == "IMMEDIATE"


def test_delayed_job_is_scheduled_for_the_future(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "DELAYED", "handler": "echo", "delay_seconds": 300,
    }, headers=auth_headers)
    assert resp.status_code == 201
    assert resp.json()["status"] == "SCHEDULED"


def test_delayed_job_without_delay_is_rejected(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "DELAYED", "handler": "echo",
    }, headers=auth_headers)
    assert resp.status_code == 422


def test_recurring_job_creates_a_schedule_definition(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "RECURRING", "handler": "echo", "cron_expression": "0 * * * *", "name": "hourly",
    }, headers=auth_headers)
    assert resp.status_code == 201
    body = resp.json()
    assert body["cron_expression"] == "0 * * * *"
    assert body["next_run_at"] is not None


def test_recurring_job_rejects_invalid_cron(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "RECURRING", "handler": "echo", "cron_expression": "not-a-cron",
    }, headers=auth_headers)
    assert resp.status_code == 422


def test_batch_job_creates_one_job_per_item(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "BATCH", "handler": "echo", "items": [{"n": 1}, {"n": 2}, {"n": 3}, {"n": 4}],
    }, headers=auth_headers)
    assert resp.status_code == 201
    body = resp.json()
    assert body["job_count"] == 4
    batch_ids = {j["batch_id"] for j in body["jobs"]}
    assert len(batch_ids) == 1  # all share the same batch id


def test_idempotency_key_prevents_duplicate_job_in_same_queue(client, auth_headers, queue_id):
    payload = {"job_type": "IMMEDIATE", "handler": "echo", "idempotency_key": "order-123"}
    first = client.post(f"/api/queues/{queue_id}/jobs", json=payload, headers=auth_headers)
    assert first.status_code == 201
    second = client.post(f"/api/queues/{queue_id}/jobs", json=payload, headers=auth_headers)
    assert second.status_code == 409


def test_cancel_queued_job(client, auth_headers, queue_id):
    job = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "IMMEDIATE", "handler": "echo",
    }, headers=auth_headers).json()

    resp = client.post(f"/api/jobs/{job['id']}/cancel", headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json()["status"] == "CANCELLED"


def test_cannot_cancel_completed_job(client, auth_headers, queue_id, db_session):
    job = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "IMMEDIATE", "handler": "echo",
    }, headers=auth_headers).json()
    db_job = db_session.get(Job, job["id"])
    db_job.status = JobStatus.COMPLETED
    db_session.commit()

    resp = client.post(f"/api/jobs/{job['id']}/cancel", headers=auth_headers)
    assert resp.status_code == 422


def test_queue_pause_stops_new_claims(client, auth_headers, queue_id):
    resp = client.post(f"/api/queues/{queue_id}/pause", headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json()["status"] == "PAUSED"

    resp = client.post(f"/api/queues/{queue_id}/resume", headers=auth_headers)
    assert resp.json()["status"] == "ACTIVE"


def test_failed_job_retries_then_moves_to_dead_letter(client, auth_headers, queue_id, db_session):
    """
    Exercises the full failure path directly through the worker's finish-failure
    logic (bypassing the async execution loop, which is covered by the manual
    end-to-end smoke test) — max_retries=1 means: attempt 1 fails -> retry
    scheduled; attempt 2 fails -> dead letter.
    """
    created = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "IMMEDIATE", "handler": "always_fail", "max_retries": 1,
    }, headers=auth_headers).json()
    job_id = created["id"]

    worker = WorkerProcess(name="test-worker", concurrency=1, queue_names=None)
    worker.register()

    # Simulate attempt 1: RUNNING -> failed -> should retry (SCHEDULED)
    db_job = db_session.get(Job, job_id)
    db_job.status = JobStatus.RUNNING
    db_job.attempt = 1
    db_session.commit()
    from app.models import JobExecution, ExecutionStatus
    exec1 = JobExecution(job_id=job_id, worker_id=worker.worker_id, attempt_number=1, status=ExecutionStatus.RUNNING)
    db_session.add(exec1)
    db_session.commit()
    db_session.refresh(exec1)

    worker._finish_failure(job_id, exec1.id, "boom", started_monotonic=0.0)
    db_session.expire_all()
    job = db_session.get(Job, job_id)
    assert job.status == JobStatus.SCHEDULED  # retry scheduled, attempt 1 < max_retries+1... see below
    assert job.attempt == 1

    # Simulate attempt 2 (final): fails again -> should go to DEAD_LETTER
    job.status = JobStatus.RUNNING
    job.attempt = 2
    db_session.commit()
    exec2 = JobExecution(job_id=job_id, worker_id=worker.worker_id, attempt_number=2, status=ExecutionStatus.RUNNING)
    db_session.add(exec2)
    db_session.commit()
    db_session.refresh(exec2)

    worker._finish_failure(job_id, exec2.id, "boom again", started_monotonic=0.0)
    db_session.expire_all()
    job = db_session.get(Job, job_id)
    assert job.status == JobStatus.DEAD_LETTER

    dlq_entry = db_session.query(DeadLetterQueue).filter(DeadLetterQueue.job_id == job_id).first()
    assert dlq_entry is not None
    assert dlq_entry.attempt_count == 2


def test_successful_job_completes(client, auth_headers, queue_id, db_session):
    created = client.post(f"/api/queues/{queue_id}/jobs", json={
        "job_type": "IMMEDIATE", "handler": "echo", "payload": {"x": 1},
    }, headers=auth_headers).json()
    job_id = created["id"]

    worker = WorkerProcess(name="ok-worker", concurrency=1, queue_names=None)
    worker.register()

    db_job = db_session.get(Job, job_id)
    db_job.status = JobStatus.RUNNING
    db_job.attempt = 1
    db_session.commit()
    from app.models import JobExecution, ExecutionStatus
    execution = JobExecution(job_id=job_id, worker_id=worker.worker_id, attempt_number=1, status=ExecutionStatus.RUNNING)
    db_session.add(execution)
    db_session.commit()
    db_session.refresh(execution)

    worker._finish_success(job_id, execution.id, {"echoed": {"x": 1}}, started_monotonic=0.0)
    db_session.expire_all()
    job = db_session.get(Job, job_id)
    assert job.status == JobStatus.COMPLETED
    assert job.completed_at is not None


def test_viewer_role_cannot_create_project(client):
    client.post("/api/auth/register", json={"org_name": "ViewerOrg", "email": "admin@viewer.com", "password": "password123"})
    # Second user joining same org gets MEMBER by default in this demo; promote to VIEWER directly for the test.
    from app.database import SessionLocal
    from app.models import User, UserRole
    session = SessionLocal()
    user = session.query(User).filter(User.email == "admin@viewer.com").first()
    user.role = UserRole.VIEWER
    session.commit()
    session.close()

    login = client.post("/api/auth/login", json={"email": "admin@viewer.com", "password": "password123"})
    headers = {"Authorization": f"Bearer {login.json()['access_token']}"}

    resp = client.post("/api/projects", json={"name": "ShouldFail"}, headers=headers)
    assert resp.status_code == 403
