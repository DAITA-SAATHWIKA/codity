"""
Standalone worker process. Run one or many of these (separate OS processes,
containers, or machines) against the same database to scale horizontally —
that's the "distributed" in distributed job scheduler. Atomic claiming
(app/worker/claim.py) is what makes it safe to run N of these concurrently.

Usage:
    python -m app.worker.runner --name worker-1 --concurrency 5
    python -m app.worker.runner --name worker-2 --concurrency 10 --queues emails,reports

Lifecycle per job: CLAIMED -> RUNNING -> COMPLETED
                                       -> FAILED -> RETRYING (re-queued with backoff)
                                                  -> DEAD_LETTER (retries exhausted)

Graceful shutdown: on SIGINT/SIGTERM the worker stops claiming new jobs
(status -> DRAINING) but lets in-flight jobs finish before exiting.
"""
import argparse
import asyncio
import json
import logging
import signal
import time
from datetime import datetime, timezone, timedelta

from app.database import SessionLocal
from app.models import (
    Job, JobStatus, JobExecution, JobLog, ExecutionStatus, LogLevel,
    Worker, WorkerStatus, WorkerHeartbeat, DeadLetterQueue, Queue, QueueStatus,
)
from app.worker.claim import claim_jobs
from app.worker.retry import compute_delay_seconds
from app.worker.handlers import run_handler, UnknownHandlerError
from app.config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("worker")


class WorkerProcess:
    def __init__(self, name: str, concurrency: int, queue_names: list[str] | None):
        self.name = name
        self.concurrency = concurrency
        self.queue_names = queue_names
        self.worker_id: int | None = None
        self.active_tasks: set[asyncio.Task] = set()
        self.stopping = False

    # -- lifecycle -----------------------------------------------------

    def register(self):
        db = SessionLocal()
        try:
            existing = db.query(Worker).filter(Worker.name == self.name).first()
            now = datetime.now(timezone.utc)
            if existing:
                existing.status = WorkerStatus.ACTIVE
                existing.max_concurrency = self.concurrency
                existing.current_load = 0
                existing.last_seen_at = now
                existing.stopped_at = None
                db.commit()
                self.worker_id = existing.id
            else:
                w = Worker(name=self.name, status=WorkerStatus.ACTIVE, max_concurrency=self.concurrency)
                db.add(w)
                db.commit()
                db.refresh(w)
                self.worker_id = w.id
            logger.info(f"worker '{self.name}' registered as id={self.worker_id}")
        finally:
            db.close()

    def mark_status(self, status: WorkerStatus):
        db = SessionLocal()
        try:
            w = db.get(Worker, self.worker_id)
            if w:
                w.status = status
                if status == WorkerStatus.STOPPED:
                    w.stopped_at = datetime.now(timezone.utc)
                db.commit()
        finally:
            db.close()

    def heartbeat(self):
        db = SessionLocal()
        try:
            w = db.get(Worker, self.worker_id)
            if not w:
                return
            w.last_seen_at = datetime.now(timezone.utc)
            w.current_load = len(self.active_tasks)
            db.add(WorkerHeartbeat(worker_id=self.worker_id, active_jobs=len(self.active_tasks)))
            db.commit()
        finally:
            db.close()

    # -- queue discovery -------------------------------------------------

    def eligible_queues(self, db) -> list[Queue]:
        q = db.query(Queue).filter(Queue.status == QueueStatus.ACTIVE)
        if self.queue_names:
            q = q.filter(Queue.name.in_(self.queue_names))
        return q.all()

    def running_count_for_queue(self, db, queue_id: int) -> int:
        return (
            db.query(Job)
            .filter(Job.queue_id == queue_id, Job.status.in_([JobStatus.CLAIMED, JobStatus.RUNNING]))
            .count()
        )

    # -- claim + dispatch --------------------------------------------------

    async def poll_once(self):
        available_slots = self.concurrency - len(self.active_tasks)
        if available_slots <= 0:
            return
        db = SessionLocal()
        try:
            queues = self.eligible_queues(db)
            for queue in queues:
                if available_slots <= 0:
                    break
                room_in_queue = queue.concurrency_limit - self.running_count_for_queue(db, queue.id)
                take = max(0, min(available_slots, room_in_queue))
                if take == 0:
                    continue
                jobs = claim_jobs(db, queue.id, self.worker_id, take)
                for job in jobs:
                    task = asyncio.create_task(self.execute_job(job.id))
                    self.active_tasks.add(task)
                    task.add_done_callback(self.active_tasks.discard)
                    available_slots -= 1
        finally:
            db.close()

    async def execute_job(self, job_id: int):
        loop = asyncio.get_running_loop()
        db = SessionLocal()
        try:
            job = db.get(Job, job_id)
            if job is None:
                return
            job.status = JobStatus.RUNNING
            job.started_at = datetime.now(timezone.utc)
            job.attempt += 1
            execution = JobExecution(
                job_id=job.id, worker_id=self.worker_id, attempt_number=job.attempt,
                status=ExecutionStatus.RUNNING,
            )
            db.add(execution)
            db.add(JobLog(job_id=job.id, level=LogLevel.INFO, message=f"attempt {job.attempt} started"))
            db.commit()
            db.refresh(execution)

            payload = json.loads(job.payload) if job.payload else {}
            handler_name, exec_id, job_id_, attempt = job.handler, execution.id, job.id, job.attempt
        finally:
            db.close()

        started = time.monotonic()
        try:
            result = await loop.run_in_executor(None, run_handler, handler_name, payload)
            self._finish_success(job_id_, exec_id, result, started)
        except UnknownHandlerError as e:
            self._finish_failure(job_id_, exec_id, str(e), started)
        except Exception as e:  # noqa: BLE001 - any handler exception is a normal job failure
            self._finish_failure(job_id_, exec_id, repr(e), started)

    def _finish_success(self, job_id: int, exec_id: int, result: dict, started_monotonic: float):
        db = SessionLocal()
        try:
            job = db.get(Job, job_id)
            execution = db.get(JobExecution, exec_id)
            now = datetime.now(timezone.utc)
            duration_ms = int((time.monotonic() - started_monotonic) * 1000)
            job.status = JobStatus.COMPLETED
            job.completed_at = now
            execution.status = ExecutionStatus.COMPLETED
            execution.finished_at = now
            execution.duration_ms = duration_ms
            execution.result = json.dumps(result)
            db.add(JobLog(job_id=job_id, execution_id=exec_id, level=LogLevel.INFO,
                           message=f"completed in {duration_ms}ms"))
            db.commit()
        finally:
            db.close()

    def _finish_failure(self, job_id: int, exec_id: int, error: str, started_monotonic: float):
        db = SessionLocal()
        try:
            job = db.get(Job, job_id)
            execution = db.get(JobExecution, exec_id)
            now = datetime.now(timezone.utc)
            duration_ms = int((time.monotonic() - started_monotonic) * 1000)
            execution.status = ExecutionStatus.FAILED
            execution.finished_at = now
            execution.duration_ms = duration_ms
            execution.error = error
            db.add(JobLog(job_id=job_id, execution_id=exec_id, level=LogLevel.ERROR,
                           message=f"attempt {job.attempt} failed: {error}"))

            if job.attempt <= job.max_retries:
                policy = job.retry_policy
                strategy = policy.strategy if policy else "EXPONENTIAL"
                base = policy.base_delay_seconds if policy else 5
                cap = policy.max_delay_seconds if policy else 3600
                delay = compute_delay_seconds(strategy, job.attempt, base, cap)
                job.status = JobStatus.SCHEDULED
                job.run_at = now + timedelta(seconds=delay)
                db.add(JobLog(job_id=job_id, level=LogLevel.WARN,
                               message=f"retry {job.attempt}/{job.max_retries} scheduled in {delay}s"))
            else:
                job.status = JobStatus.DEAD_LETTER
                dlq_entry = db.query(DeadLetterQueue).filter(DeadLetterQueue.job_id == job.id).first()
                if dlq_entry:
                    dlq_entry.reason = error
                    dlq_entry.payload_snapshot = job.payload
                    dlq_entry.attempt_count = job.attempt
                    dlq_entry.failed_at = now
                    dlq_entry.resolved = False
                else:
                    db.add(DeadLetterQueue(
                        job_id=job.id, queue_id=job.queue_id, reason=error,
                        payload_snapshot=job.payload, attempt_count=job.attempt,
                    ))
                db.add(JobLog(job_id=job_id, level=LogLevel.ERROR,
                               message=f"moved to dead letter queue after {job.attempt} attempts"))
            db.commit()
        finally:
            db.close()

    # -- main loop -----------------------------------------------------

    async def run(self, install_signal_handlers: bool = True):
        self.register()
        stop = asyncio.Event()

        def _handle_signal():
            logger.info("shutdown signal received, draining...")
            self.stopping = True
            self.mark_status(WorkerStatus.DRAINING)
            stop.set()

        if install_signal_handlers:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.add_signal_handler(sig, _handle_signal)
                except NotImplementedError:
                    pass  # Windows

        last_heartbeat = 0.0
        try:
            while not self.stopping:
                await self.poll_once()
                now = time.monotonic()
                if now - last_heartbeat >= settings.WORKER_HEARTBEAT_INTERVAL_SECONDS:
                    self.heartbeat()
                    last_heartbeat = now
                try:
                    await asyncio.wait_for(stop.wait(), timeout=settings.WORKER_POLL_INTERVAL_SECONDS)
                except asyncio.TimeoutError:
                    pass

            logger.info(f"draining: waiting on {len(self.active_tasks)} in-flight job(s)")
            if self.active_tasks:
                await asyncio.gather(*self.active_tasks, return_exceptions=True)
        finally:
            self.mark_status(WorkerStatus.STOPPED)
            logger.info("worker stopped cleanly")


def main():
    parser = argparse.ArgumentParser(description="Distributed job scheduler worker")
    parser.add_argument("--name", required=True)
    parser.add_argument("--concurrency", type=int, default=5)
    parser.add_argument("--queues", type=str, default=None, help="comma-separated queue names; default = all active queues")
    args = parser.parse_args()

    queue_names = [q.strip() for q in args.queues.split(",")] if args.queues else None
    worker = WorkerProcess(name=args.name, concurrency=args.concurrency, queue_names=queue_names)
    asyncio.run(worker.run())


if __name__ == "__main__":
    main()
