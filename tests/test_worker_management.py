"""Admin worker removal and heartbeat-derived liveness through the real APIs."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from server.cleanup import SYSTEM_EVENTS
from server.db import iso
from server.main import create_app
from shared.models import TaskCreate


ADMIN = {"Authorization": "Bearer adm"}
WORKER = {"Authorization": "Bearer work-tok"}


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings)) as client:
        yield client


def heartbeat(client, running_task_ids=()):
    response = client.post("/api/workers/heartbeat", headers=WORKER, json={
        "worker_id": "old-worker", "name": "Old worker", "capabilities": ["codex"],
        "running_task_ids": list(running_task_ids),
    })
    assert response.status_code == 200, response.text


def overview_workers(client):
    response = client.get("/api/ui/overview", headers=ADMIN)
    assert response.status_code == 200
    return response.json()["workers"]


@pytest.mark.parametrize("token", [None, "work-tok", "agent-tok", "muse-tok"])
def test_deregister_requires_admin(client, token):
    heartbeat(client)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    response = client.delete("/api/ui/workers/old-worker", headers=headers)
    assert response.status_code == 401
    assert len(overview_workers(client)) == 1
    assert client.app.state.db.list_events(SYSTEM_EVENTS) == []


@pytest.mark.parametrize("cookie_auth", [False, True])
def test_deregister_audits_removal_preserves_history_and_allows_reregistration(client, cookie_auth):
    heartbeat(client)
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="Historical work"))
    assert engine.claim("old-worker", ["codex"])["id"] == task["id"]
    engine.cancel_task(task["id"], "Already finished on this worker")
    task_before = db.get_task(task["id"])
    events_before = db.list_events(task["id"])
    if cookie_auth:
        assert client.post("/api/auth/login", json={"token": "adm"}).status_code == 200
    response = client.delete("/api/ui/workers/old-worker", headers={} if cookie_auth else ADMIN)
    assert response.status_code == 200
    assert response.json() == {"id": "old-worker", "deregistered": True}
    assert overview_workers(client) == []
    assert db.get_task(task["id"]) == task_before
    assert db.list_events(task["id"]) == events_before
    events = db.list_events(SYSTEM_EVENTS)
    assert len(events) == 1
    assert events[0]["event_type"] == "worker_deregistered"
    assert events[0]["actor"] == "admin"
    assert events[0]["payload"]["worker_id"] == "old-worker"
    # Deletion is not a ban: the worker's normal heartbeat can register it again.
    heartbeat(client)
    assert overview_workers(client)[0]["id"] == "old-worker"


@pytest.mark.parametrize("busy_source", ["reported_count", "running_lock"])
def test_deregister_rejects_either_source_of_running_work(client, busy_source):
    heartbeat(client)
    engine, db = client.app.state.engine, client.app.state.db
    if busy_source == "reported_count":
        heartbeat(client, ["not-yet-known-to-hub"])
    else:
        task = engine.create_task(TaskCreate(title="Still running"))
        assert engine.claim("old-worker", ["codex"])["id"] == task["id"]
        # Stale/missing local occupancy must not hide a live Hub task lock.
        heartbeat(client)
        assert db.list_workers()[0]["running_count"] == 0
    # Offline workers with running work must also be protected.
    with db.transaction() as conn:
        conn.execute("UPDATE workers SET last_heartbeat_at=?", ("2000-01-01T00:00:00+00:00",))
    workers_before = overview_workers(client)
    tasks_before = db.list_tasks()
    response = client.delete("/api/ui/workers/old-worker", headers=ADMIN)
    assert response.status_code == 409
    assert "运行中" in response.json()["detail"]
    assert overview_workers(client) == workers_before
    assert db.list_tasks() == tasks_before
    assert db.list_events(SYSTEM_EVENTS) == []


def test_deregister_missing_worker_is_not_found_and_not_audited(client):
    response = client.delete("/api/ui/workers/missing", headers=ADMIN)
    assert response.status_code == 404
    assert client.app.state.db.list_events(SYSTEM_EVENTS) == []


def test_deregister_rolls_back_if_audit_cannot_be_written(client, monkeypatch):
    heartbeat(client)

    def fail_audit(*args, **kwargs):
        raise RuntimeError("synthetic audit failure")

    monkeypatch.setattr(client.app.state.db, "add_event", fail_audit)
    with pytest.raises(RuntimeError, match="synthetic audit failure"):
        client.delete("/api/ui/workers/old-worker", headers=ADMIN)
    assert len(overview_workers(client)) == 1
    assert client.app.state.db.list_events(SYSTEM_EVENTS) == []


@pytest.mark.parametrize("age,stored_status,online", [
    (0, "offline", True), (75, "online", True), (89, "online", True),
    (90, "online", False), (91, "online", False), (None, "online", False),
])
def test_worker_liveness_uses_heartbeat_in_overview_and_mcp(client, monkeypatch, age, stored_status, online):
    heartbeat(client)
    now = datetime(2026, 12, 9, 18, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("server.db.now_dt", lambda: now)
    timestamp = iso(now - timedelta(seconds=age)) if age is not None else None
    db = client.app.state.db
    with db.transaction() as conn:
        conn.execute("UPDATE workers SET last_heartbeat_at=?, status=?", (timestamp, stored_status))
    worker = overview_workers(client)[0]
    assert worker["online"] is online
    assert worker["status"] == ("online" if online else "offline")
    response = client.post("/mcp/muse", headers={
        "Authorization": "Bearer muse-tok", "Accept": "application/json, text/event-stream",
    }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
             "params": {"name": "list_workers", "arguments": {}}})
    assert response.status_code == 200
    content = response.json()["result"]["structuredContent"]
    workers = content.get("result", content)
    assert workers[0]["online"] is online
    # Reads must not rewrite the legacy stored status field.
    with db.transaction() as conn:
        assert conn.execute("SELECT status FROM workers").fetchone()[0] == stored_status


def test_worker_liveness_follows_configured_task_lease(client, monkeypatch):
    heartbeat(client)
    now = datetime(2026, 12, 9, 18, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("server.db.now_dt", lambda: now)
    client.app.state.settings.lease_seconds = 120
    with client.app.state.db.transaction() as conn:
        conn.execute("UPDATE workers SET last_heartbeat_at=?", (iso(now - timedelta(seconds=100)),))
    assert overview_workers(client)[0]["online"] is True


@pytest.mark.parametrize("timed_out", [False, True])
def test_expired_draining_worker_is_offline_until_heartbeat_recovers(client, monkeypatch, timed_out):
    now = datetime(2026, 12, 9, 18, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("server.db.now_dt", lambda: now)
    request = {
        "worker_id": "old-worker", "capabilities": ["codex"],
        "draining": True, "drain_timed_out": timed_out,
        "drain_started_at": iso(now - timedelta(minutes=10)),
    }
    assert client.post("/api/workers/heartbeat", headers=WORKER, json=request).status_code == 200

    def snapshots():
        response = client.post("/mcp/muse", headers={
            "Authorization": "Bearer muse-tok", "Accept": "application/json, text/event-stream",
        }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                 "params": {"name": "list_workers", "arguments": {}}})
        assert response.status_code == 200
        content = response.json()["result"]["structuredContent"]
        return overview_workers(client)[0], content["result"][0]

    monkeypatch.setattr("server.db.now_dt", lambda: now + timedelta(seconds=91))
    for worker in snapshots():
        assert worker["online"] is False
        assert worker["status"] == "offline"
        assert worker["draining"] is True
        assert worker["drain_timed_out"] is timed_out

    assert client.post("/api/workers/heartbeat", headers=WORKER, json=request).status_code == 200
    for worker in snapshots():
        assert worker["online"] is True
        assert worker["status"] == "draining"
        assert worker["draining"] is True
        assert worker["drain_timed_out"] is timed_out


def test_push_node_keeps_its_existing_liveness_contract(client, monkeypatch):
    heartbeat(client)
    now = datetime(2026, 12, 9, 18, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("server.db.now_dt", lambda: now)
    with client.app.state.db.transaction() as conn:
        conn.execute("UPDATE workers SET node_kind='push_mcp', last_heartbeat_at=NULL, liveness_until=?",
                     (iso(now + timedelta(seconds=10)),))
    assert overview_workers(client)[0]["online"] is True
    monkeypatch.setattr("server.db.now_dt", lambda: now + timedelta(seconds=10))
    assert overview_workers(client)[0]["online"] is False
