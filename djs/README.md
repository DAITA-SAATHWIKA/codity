# Distributed Job Scheduler

A distributed job scheduling system: submit immediate, delayed, scheduled,
recurring, or batch jobs to named queues; a fleet of independent worker
processes claims and executes them with atomic, race-free concurrency
control, automatic retries with configurable backoff, a dead letter queue
for permanent failures, and a live monitoring dashboard.

```
djs/
├── backend/            FastAPI + SQLAlchemy API, scheduler loop, worker process
│   ├── app/
│   │   ├── main.py             FastAPI app, wiring, background scheduler
│   │   ├── models.py           SQLAlchemy schema (see docs/ER_DIAGRAM.md)
│   │   ├── routers/            REST endpoints, one file per resource
│   │   └── worker/
│   │       ├── claim.py        atomic job claiming (the critical piece)
│   │       ├── retry.py        backoff strategy calculations
│   │       ├── scheduler.py    promotes due jobs, materializes cron jobs, reaps dead workers
│   │       ├── runner.py       standalone worker process (run N of these)
│   │       └── handlers.py     registry of executable job handlers
│   └── tests/           pytest suite: concurrency safety, retry math, full lifecycle
├── frontend/           Plain HTML/CSS/JS dashboard, no build step
└── docs/
    ├── ARCHITECTURE.md
    ├── ER_DIAGRAM.md
    ├── API_DOCUMENTATION.md
    └── DESIGN_DECISIONS.md
```

## Quick start

Requires Python 3.11+.

```bash
cd backend
pip install -r requirements.txt

# Run the API (creates a local SQLite DB automatically — zero setup)
uvicorn app.main:app --reload
# API now at http://127.0.0.1:8000, interactive docs at http://127.0.0.1:8000/docs
```

In a second terminal, start one or more workers:
```bash
cd backend
python -m app.worker.runner --name worker-1 --concurrency 5
# Optionally restrict a worker to specific queues:
python -m app.worker.runner --name worker-2 --concurrency 10 --queues emails,reports
```

Open the dashboard — it's static files, no build step:
```bash
cd frontend
python3 -m http.server 8080
# open http://127.0.0.1:8080 — set the API base URL on the sign-in screen if not localhost:8000
```

Create an account and organization directly from the dashboard's sign-in
screen, or via curl:
```bash
curl -X POST http://127.0.0.1:8000/api/auth/register -H 'Content-Type: application/json' \
  -d '{"org_name":"Acme","email":"admin@acme.com","password":"password123"}'
```

## Running the tests

```bash
cd backend
pytest tests/ -v
```

Covers: atomic claiming under real concurrent access (multiple threads racing
for the same jobs — verifies zero double-claims), retry backoff math for all
three strategies, and full API-level job lifecycle (all 5 job types, cancel,
manual retry, queue pause/resume, RBAC, idempotency conflicts, retry →
dead-letter transitions).

## Using Postgres instead of SQLite

```bash
export DB_URL="postgresql+psycopg2://user:password@localhost:5432/job_scheduler"
uvicorn app.main:app
```
No code changes needed — `app/worker/claim.py` detects the dialect and uses
`SELECT ... FOR UPDATE SKIP LOCKED` automatically on Postgres. See
`docs/DESIGN_DECISIONS.md` for why this matters at real concurrency.

## Trying out the 5 job types

```bash
export TOKEN="<paste access_token from register/login>"
export BASE=http://127.0.0.1:8000

# Create a project, retry policy, and queue first (or use the dashboard)
curl -X POST $BASE/api/projects -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"name":"Emails"}'
curl -X POST $BASE/api/retry-policies -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"default","strategy":"EXPONENTIAL","base_delay_seconds":5,"max_retries":3}'
curl -X POST $BASE/api/projects/1/queues -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"welcome-emails","concurrency_limit":5,"default_retry_policy_id":1}'

# Immediate
curl -X POST $BASE/api/queues/1/jobs -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"job_type":"IMMEDIATE","handler":"echo","payload":{"to":"a@b.com"}}'

# Delayed (runs in 30s)
curl -X POST $BASE/api/queues/1/jobs -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"job_type":"DELAYED","handler":"echo","delay_seconds":30}'

# Scheduled (runs at a specific time)
curl -X POST $BASE/api/queues/1/jobs -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"job_type":"SCHEDULED","handler":"echo","run_at":"2026-08-01T09:00:00Z"}'

# Recurring (cron)
curl -X POST $BASE/api/queues/1/jobs -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"job_type":"RECURRING","handler":"echo","cron_expression":"0 * * * *","name":"hourly-sync"}'

# Batch
curl -X POST $BASE/api/queues/1/jobs -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"job_type":"BATCH","handler":"echo","items":[{"n":1},{"n":2},{"n":3}]}'
```

Watch them get picked up in the dashboard's Overview pipeline, or:
```bash
curl $BASE/api/queues/1/stats -H "Authorization: Bearer $TOKEN"
```

## Handlers available for testing

Registered in `app/worker/handlers.py` — swap in real business logic here for
an actual deployment:
- `echo` — returns the payload it was given
- `sum` — adds a list of numbers from `payload.numbers`
- `sleep` — sleeps `payload.seconds` (demonstrates concurrent execution)
- `flaky` — fails `payload.fail_rate` fraction of the time (demonstrates retries)
- `always_fail` — always errors (demonstrates the dead letter queue)

OUTPUT SS 
<img width="950" height="425" alt="Screenshot 2026-07-05 172706" src="https://github.com/user-attachments/assets/46453a69-eada-4e9d-a462-cbd8f96f8c5a" />
<img width="940" height="427" alt="Screenshot 2026-07-05 172657" src="https://github.com/user-attachments/assets/c54a0010-c98b-4bf9-a4b7-2d275a479c19" />
<img width="941" height="422" alt="Screenshot 2026-07-05 172646" src="https://github.com/user-attachments/assets/29e22202-15c9-48df-9dde-7d44cd19ceea" />
<img width="475" height="358" alt="Screenshot 2026-07-05 172630" src="https://github.com/user-attachments/assets/e7d1f6ef-f6a4-4d35-9a87-9aa53d0924ca" />
<img width="422" height="283" alt="Screenshot 2026-07-05 172619" src="https://github.com/user-attachments/assets/e0336a7c-69a7-469a-be7c-6f8890f93930" />
<img width="934" height="432" alt="Screenshot 2026-07-05 172611" src="https://github.com/user-attachments/assets/41e2cf0a-e14b-45ba-a66d-45bbecdfd29a" />
<img width="953" height="439" alt="Screenshot 2026-07-05 172601" src="https://github.com/user-attachments/assets/60377895-6a1d-4387-b3fd-49b32cc5a205" />






