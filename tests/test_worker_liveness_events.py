"""Persist only liveness edges; ordinary heartbeats and reads remain quiet."""
from datetime import timedelta

from server.db import Database, iso, now_dt
from server.event_bus import event_page
from shared.models import WorkerHeartbeatRequest


def heartbeat(stack, worker_id="worker"):
    return stack.engine.heartbeat(WorkerHeartbeatRequest(worker_id=worker_id, capabilities=["codex"]))


def test_offline_and_recovery_edges_are_durable_and_idempotent(stack, monkeypatch):
    start = now_dt()
    monkeypatch.setattr("server.db.now_dt", lambda: start)
    heartbeat(stack)
    heartbeat(stack)
    assert stack.db.list_events("_system") == []
    later = start + timedelta(seconds=stack.settings.lease_seconds)
    monkeypatch.setattr("server.db.now_dt", lambda: later)
    assert stack.engine.reconcile_worker_liveness() == 1
    assert stack.engine.reconcile_worker_liveness() == 0
    assert not stack.db.list_workers(stack.settings.lease_seconds)[0]["online"]

    other = Database(stack.settings.db_path)
    try:
        assert other.reconcile_worker_liveness(stack.settings.lease_seconds) == 0
        assert [e["event_type"] for e in other.list_events("_system")] == ["worker_offline"]
    finally:
        other.close()
    heartbeat(stack)
    heartbeat(stack)
    events = stack.db.list_events("_system")
    assert [e["event_type"] for e in events] == ["worker_offline", "worker_online"]
    assert events[0]["payload"]["effective_at"] == iso(later)
    assert events[0]["payload"]["last_heartbeat_at"] == iso(start)
    assert events[1]["payload"]["from_status"] == "offline"
    assert stack.db.list_workers()[0]["online"]
    public = event_page(stack.db, 0)["events"]
    assert [e["type"] for e in public] == ["worker.offline", "worker.online"]
    assert all(e["payload"]["worker_id"] == "worker" for e in public)
    assert public[0]["payload"]["from_status"] == "online"
    assert public[0]["payload"]["to_status"] == "offline"
    assert public[0]["payload"]["effective_at"] == iso(later)
    assert public[0]["payload"]["last_heartbeat_at"] == iso(start)
    assert all("actor" not in e and "content" not in e for e in public)
    scoped = event_page(stack.db, 0, space_id="agenthub")["events"]
    assert [e["type"] for e in scoped] == ["worker.offline", "worker.online"]


def test_late_heartbeat_records_gap_even_when_scan_has_not_run(stack, monkeypatch):
    start = now_dt()
    monkeypatch.setattr("server.db.now_dt", lambda: start)
    heartbeat(stack)
    later = start + timedelta(seconds=stack.settings.lease_seconds + 1)
    monkeypatch.setattr("server.db.now_dt", lambda: later)
    heartbeat(stack)
    assert [e["event_type"] for e in stack.db.list_events("_system")] == ["worker_offline", "worker_online"]
    assert stack.engine.reconcile_worker_liveness() == 0


def test_observation_uses_heartbeat_threshold_and_excludes_push_nodes(stack, monkeypatch):
    start = now_dt()
    monkeypatch.setattr("server.db.now_dt", lambda: start)
    heartbeat(stack)
    stack.engine.register_dot_node()
    monkeypatch.setattr("server.db.now_dt", lambda: start + timedelta(seconds=stack.settings.lease_seconds - 1))
    assert stack.engine.reconcile_worker_liveness() == 0
    assert stack.db.list_events("_system") == []
    monkeypatch.setattr("server.db.now_dt", lambda: start + timedelta(seconds=stack.settings.lease_seconds))
    assert stack.engine.reconcile_worker_liveness() == 1
    assert len(stack.db.list_events("_system")) == 1


def test_liveness_events_rollback_with_the_observation(stack, monkeypatch):
    heartbeat(stack)
    later = now_dt() + timedelta(minutes=10)
    monkeypatch.setattr("server.db.now_dt", lambda: later)
    try:
        with stack.db.transaction():
            assert stack.engine.reconcile_worker_liveness() == 1
            raise RuntimeError("rollback")
    except RuntimeError:
        pass
    assert stack.db.list_events("_system") == []
    assert stack.engine.reconcile_worker_liveness() == 1
