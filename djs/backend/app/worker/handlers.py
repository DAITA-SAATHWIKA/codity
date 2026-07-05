"""
Job handlers are plain functions keyed by name. `Job.handler` selects which one
runs. In a real system these would call into application code (send email, run
a report, hit an internal API...); here they're small deterministic/simulated
tasks so the whole pipeline (claim -> run -> succeed/fail -> retry/DLQ) is
exercisable end-to-end without external dependencies.

Add new handlers by registering them in HANDLERS. Unknown handler names fail
the job immediately (and go through the normal retry/DLQ path) rather than
crashing the worker.
"""
import random
import time
from typing import Any


def h_echo(payload: dict[str, Any]) -> dict:
    return {"echoed": payload}


def h_sleep(payload: dict[str, Any]) -> dict:
    seconds = float(payload.get("seconds", 1))
    time.sleep(min(seconds, 30))
    return {"slept_seconds": seconds}


def h_sum(payload: dict[str, Any]) -> dict:
    numbers = payload.get("numbers", [])
    return {"sum": sum(numbers)}


def h_flaky(payload: dict[str, Any]) -> dict:
    """Fails a configurable fraction of the time — useful for exercising retries/DLQ."""
    fail_rate = float(payload.get("fail_rate", 0.6))
    if random.random() < fail_rate:
        raise RuntimeError("simulated transient failure")
    return {"status": "ok"}


def h_always_fail(payload: dict[str, Any]) -> dict:
    raise RuntimeError(payload.get("message", "simulated permanent failure"))


HANDLERS = {
    "echo": h_echo,
    "sleep": h_sleep,
    "sum": h_sum,
    "flaky": h_flaky,
    "always_fail": h_always_fail,
}


class UnknownHandlerError(Exception):
    pass


def run_handler(name: str, payload: dict[str, Any]) -> dict:
    fn = HANDLERS.get(name)
    if fn is None:
        raise UnknownHandlerError(f"No handler registered for '{name}'")
    return fn(payload or {})
