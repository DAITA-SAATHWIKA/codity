"""
Central configuration. Reads from environment variables with sane local defaults.

DB_URL defaults to a local SQLite file so the project runs with zero setup.
For production / real concurrency testing, point DB_URL at Postgres, e.g.:
    postgresql+psycopg2://user:password@localhost:5432/job_scheduler
"""
import os
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    DB_URL: str = os.getenv("DB_URL", "sqlite:///./job_scheduler.db")
    JWT_SECRET: str = os.getenv("JWT_SECRET", "dev-secret-change-me")
    JWT_ALGORITHM: str = "HS256"
    JWT_EXPIRE_MINUTES: int = 60 * 12

    # Scheduler loop: how often we promote due SCHEDULED/RECURRING jobs to QUEUED
    SCHEDULER_TICK_SECONDS: float = 1.0

    # Worker defaults
    AUTO_START_WORKER: bool = True
    EMBEDDED_WORKER_NAME: str = "api-worker-1"
    EMBEDDED_WORKER_CONCURRENCY: int = 5
    WORKER_POLL_INTERVAL_SECONDS: float = 1.0
    WORKER_HEARTBEAT_INTERVAL_SECONDS: float = 5.0
    WORKER_HEARTBEAT_TIMEOUT_SECONDS: int = 20  # worker considered dead after this long silent

    class Config:
        env_file = ".env"


settings = Settings()
