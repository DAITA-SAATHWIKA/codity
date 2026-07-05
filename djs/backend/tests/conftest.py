import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

os.environ["DB_URL"] = "sqlite:///./test_job_scheduler.db"
os.environ["AUTO_START_WORKER"] = "false"

import pytest
from fastapi.testclient import TestClient

from app.database import Base, engine, SessionLocal
from app.main import app


@pytest.fixture(scope="function", autouse=True)
def fresh_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield
    Base.metadata.drop_all(bind=engine)


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


@pytest.fixture
def db_session():
    session = SessionLocal()
    yield session
    session.close()


@pytest.fixture
def auth_headers(client):
    client.post("/api/auth/register", json={
        "org_name": "TestOrg", "email": "test@example.com", "password": "password123",
    })
    resp = client.post("/api/auth/login", json={"email": "test@example.com", "password": "password123"})
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def queue_id(client, auth_headers):
    proj = client.post("/api/projects", json={"name": "P1"}, headers=auth_headers).json()
    queue = client.post(f"/api/projects/{proj['id']}/queues", json={
        "name": "Q1", "priority": 0, "concurrency_limit": 10,
    }, headers=auth_headers).json()
    return queue["id"]
