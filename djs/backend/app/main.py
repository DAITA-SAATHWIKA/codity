import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import inspect, text

from app.database import Base, engine
from app.errors import APIError, api_error_handler, request_validation_error_handler, unhandled_error_handler
from app.worker.scheduler import scheduler_loop
from app.worker.runner import WorkerProcess
from app.routers import auth, projects, retry_policies, queues, jobs, workers, dlq, metrics
from app.config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

_stop_event: asyncio.Event | None = None
_scheduler_task: asyncio.Task | None = None
_worker_task: asyncio.Task | None = None
_embedded_worker: WorkerProcess | None = None


def ensure_lightweight_schema_updates():
    inspector = inspect(engine)
    if "retry_policies" not in inspector.get_table_names():
        return
    retry_policy_columns = {column["name"] for column in inspector.get_columns("retry_policies")}
    if "org_id" not in retry_policy_columns:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE retry_policies ADD COLUMN org_id INTEGER"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Dev convenience: auto-create tables. Production would use Alembic migrations
    # (see docs/DESIGN_DECISIONS.md).
    Base.metadata.create_all(bind=engine)
    ensure_lightweight_schema_updates()
    global _stop_event, _scheduler_task, _worker_task, _embedded_worker
    _stop_event = asyncio.Event()
    _scheduler_task = asyncio.create_task(scheduler_loop(_stop_event))
    if settings.AUTO_START_WORKER:
        _embedded_worker = WorkerProcess(
            name=settings.EMBEDDED_WORKER_NAME,
            concurrency=settings.EMBEDDED_WORKER_CONCURRENCY,
            queue_names=None,
        )
        _worker_task = asyncio.create_task(_embedded_worker.run(install_signal_handlers=False))
    yield
    _stop_event.set()
    if _embedded_worker:
        _embedded_worker.stopping = True
    if _worker_task:
        await _worker_task
    if _scheduler_task:
        await _scheduler_task


app = FastAPI(
    title="Distributed Job Scheduler API",
    description="REST API for managing projects, queues, jobs, workers, and the dead letter queue.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # dev only; restrict in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.add_exception_handler(APIError, api_error_handler)
app.add_exception_handler(RequestValidationError, request_validation_error_handler)
app.add_exception_handler(Exception, unhandled_error_handler)

app.include_router(auth.router)
app.include_router(projects.router)
app.include_router(retry_policies.router)
app.include_router(queues.router)
app.include_router(queues.queue_router)
app.include_router(jobs.router)
app.include_router(jobs.job_router)
app.include_router(workers.router)
app.include_router(dlq.router)
app.include_router(metrics.router)


@app.get("/api/health")
def health():
    return {"status": "ok"}
