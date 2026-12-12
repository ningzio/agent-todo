"""Registered claim quotas use authoritative running locks, atomically."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from fastapi.testclient import TestClient

from server.db import Database
from server.engine import EngineError, TaskEngine
from server.main import create_app
from server.notifier.console import ConsoleEmailProvider
from server.notifier.dispatcher import NotificationDispatcher
from shared.models import TaskCreate, WorkerHeartbeatRequest


WORKER = {"Authorization": "Bearer work-tok"}
CAPABILITIES = ["codex", "antigravity", "cue"]


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings)) as client:
        yield client


def register(client, **overrides):
    body = {"worker_id": "raw", "capabilities": CAPABILITIES, "max_concurrency": 4}
    body.update(overrides)
    response = client.post("/api/workers/heartbeat", headers=WORKER, json=body)
    assert response.status_code == 200, response.text


def claim(client, available_executors=None, worker_id="raw"):
    return client.post("/api/workers/claim", headers=WORKER, json={
        "worker_id": worker_id, "capabilities": CAPABILITIES,
        "available_executors": available_executors,
    })


@pytest.mark.parametrize("per_executor", [False, True])
@pytest.mark.parametrize("available_executors", [None, ["codex"]])
def test_registered_machine_capacity_rejects_extra_claim(client, per_executor, available_executors):
    engine = client.app.state.engine
    # Quotas are global to the worker, including locks in other project spaces.
    tasks = [engine.create_task(TaskCreate(title=f"task {i}", repo=repo))
             for i, repo in enumerate(["agent-todo", "rss-pipeline", None])]
    limits = {"codex": 3} if per_executor else {}
    register(client, max_concurrency=2, executor_concurrency=limits)
    for task in tasks[:2]:
        response = claim(client, available_executors)
        assert response.status_code == 200
        assert response.json()["task"]["id"] == task["id"]

    # A stale/incorrect heartbeat must not hide the two live server locks.
    register(client, max_concurrency=2, executor_concurrency=limits,
             running_task_ids=[], running_by_executor={"codex": 0})
    response = claim(client, available_executors)
    assert response.status_code == 400
    assert "capacity" in response.json()["detail"]
    assert "running=2" in response.json()["detail"]
    assert "max_concurrency=2" in response.json()["detail"]
    pending = client.app.state.db.get_task(tasks[2]["id"])
    assert pending["status"] == "queued"
    assert pending["locked_by_worker_id"] is None
    assert pending["stage_history"] == []
    assert not any(event["event_type"] == "claimed"
                   for event in client.app.state.db.list_events(tasks[2]["id"]))

    # Releasing a server lock immediately frees capacity, without a heartbeat.
    engine.cancel_task(tasks[0]["id"], "free one slot")
    response = claim(client, available_executors)
    assert response.status_code == 200
    assert response.json()["task"]["id"] == tasks[2]["id"]


@pytest.mark.parametrize("available_executors", [None, ["codex", "antigravity", "cue"]])
def test_executor_capacity_is_independent_and_skips_full_pool(client, available_executors):
    engine = client.app.state.engine
    codex = [engine.create_task(TaskCreate(title="codex", priority="P0")) for _ in range(2)]
    agy = [engine.create_task(TaskCreate(title="agy", stage_executor="antigravity")) for _ in range(3)]
    cue = engine.create_task(TaskCreate(title="cue", stage_executor="cue"))
    register(client, max_concurrency=5,
             executor_concurrency={"codex": 1, "antigravity": 2, "cue": 1})
    for task in [codex[0], agy[0], agy[1], cue]:
        response = claim(client, available_executors)
        assert response.status_code == 200, response.text
        assert response.json()["task"]["id"] == task["id"]

    # There is still a machine slot, but each queued task's pool is full.
    register(client, max_concurrency=5,
             executor_concurrency={"codex": 1, "antigravity": 2, "cue": 1},
             running_by_executor={"codex": 0, "antigravity": 0, "cue": 0})
    response = claim(client, available_executors)
    assert response.status_code == 400
    detail = response.json()["detail"]
    assert "executor capacity" in detail and "codex" in detail and "antigravity" in detail
    assert "codex: running=1, executor_concurrency=1" in detail
    assert "antigravity: running=2, executor_concurrency=2" in detail
    assert client.app.state.db.get_task(codex[1]["id"])["status"] == "queued"
    assert client.app.state.db.get_task(agy[2]["id"])["status"] == "queued"

    engine.cancel_task(agy[0]["id"], "free only antigravity")
    response = claim(client, available_executors)
    assert response.status_code == 200
    assert response.json()["task"]["id"] == agy[2]["id"]
    assert client.app.state.db.get_task(codex[1]["id"])["status"] == "queued"


def test_auto_executor_consumes_its_resolved_pool(client):
    engine = client.app.state.engine
    auto = engine.create_task(TaskCreate(title="auto", stage_executor="auto", priority="P0"))
    codex = engine.create_task(TaskCreate(title="codex"))
    register(client, max_concurrency=3, executor_concurrency={"codex": 1, "antigravity": 2})
    assert claim(client).json()["task"]["id"] == auto["id"]
    response = claim(client)
    assert response.status_code == 400
    assert "codex" in response.json()["detail"]
    assert client.app.state.db.get_task(codex["id"])["status"] == "queued"


def test_worker_capacity_is_scoped_to_lock_owner(client):
    engine = client.app.state.engine
    tasks = [engine.create_task(TaskCreate(title="task")) for _ in range(2)]
    register(client, max_concurrency=1, executor_concurrency={"codex": 1})
    register(client, worker_id="other", max_concurrency=1, executor_concurrency={"codex": 1})
    assert claim(client).json()["task"]["id"] == tasks[0]["id"]
    response = claim(client, worker_id="other")
    assert response.status_code == 200
    assert response.json()["task"]["id"] == tasks[1]["id"]


def test_reported_load_without_running_locks_does_not_consume_capacity(client):
    task = client.app.state.engine.create_task(TaskCreate(title="within capacity"))
    register(client, max_concurrency=1, executor_concurrency={"codex": 1},
             running_task_ids=["missing", "stale"], running_by_executor={"codex": 99})
    response = claim(client)
    assert response.status_code == 200
    assert response.json()["task"]["id"] == task["id"]
    worker = client.app.state.db.list_workers()[0]
    assert worker["running_count"] == worker["running_by_executor"]["codex"] == 1


@pytest.mark.parametrize("blocked_by", ["dependency", "affinity"])
def test_full_pool_does_not_mask_other_eligibility_filters(client, blocked_by):
    engine = client.app.state.engine
    occupied = engine.create_task(TaskCreate(title="occupy codex"))
    register(client, max_concurrency=2, executor_concurrency={"codex": 1})
    assert claim(client).json()["task"]["id"] == occupied["id"]
    if blocked_by == "dependency":
        dependency = engine.create_task(TaskCreate(title="dependency", draft=True))
        options = {"depends_on": [dependency["id"]]}
    else:
        register(client, worker_id="home")
        options = {"preferred_worker_id": "home"}
    pending = engine.create_task(TaskCreate(title="blocked", **options))
    response = claim(client)
    assert response.status_code == 200
    assert response.json() == {"task": None}
    assert client.app.state.db.get_task(pending["id"])["status"] == "queued"


def test_unregistered_claim_and_no_matching_task_keep_legacy_behavior(client):
    engine = client.app.state.engine
    tasks = [engine.create_task(TaskCreate(title="legacy")) for _ in range(2)]
    for task in tasks:
        assert claim(client).json()["task"]["id"] == task["id"]
    assert claim(client).json() == {"task": None}
    register(client, max_concurrency=4, executor_concurrency={"codex": 1})
    # Full pools do not turn empty polls or explicit empty filters into errors.
    assert claim(client).json() == {"task": None}
    engine.create_task(TaskCreate(title="queued codex"))
    assert claim(client, []).json() == {"task": None}
    assert claim(client, ["antigravity"]).json() == {"task": None}


@pytest.mark.parametrize("per_executor", [False, True])
def test_simultaneous_claims_respect_capacity_across_database_connections(stack, per_executor):
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="raw", capabilities=CAPABILITIES,
        max_concurrency=8 if per_executor else 2,
        executor_concurrency={"codex": 2} if per_executor else {},
    ))
    tasks = [stack.engine.create_task(TaskCreate(title=f"task {i}")) for i in range(8)]
    # Independent connections model duplicate daemons and multiple Hub processes.
    databases = [Database(stack.settings.db_path) for _ in tasks]
    ready = Barrier(len(databases))

    def attempt(db):
        notifier = NotificationDispatcher(db, stack.settings, ConsoleEmailProvider())
        engine = TaskEngine(db, stack.settings, notifier)
        ready.wait(timeout=10)
        try:
            return engine.claim("raw", CAPABILITIES)
        except EngineError as exc:
            return exc

    try:
        with ThreadPoolExecutor(max_workers=len(databases)) as pool:
            results = list(pool.map(attempt, databases))
    finally:
        for db in databases:
            db.close()
    claimed = [result for result in results if isinstance(result, dict)]
    rejected = [result for result in results if isinstance(result, EngineError)]
    assert len(claimed) == 2
    assert len({task["id"] for task in claimed}) == 2
    assert len(rejected) == 6
    expected_code = "executor_capacity_exceeded" if per_executor else "worker_capacity_exceeded"
    assert all(exc.code == expected_code for exc in rejected)
    assert len(stack.db.list_tasks(status="running")) == 2
    assert len(stack.db.list_tasks(status="queued")) == 6
