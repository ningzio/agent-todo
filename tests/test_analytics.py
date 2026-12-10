from __future__ import annotations

from datetime import timedelta

from fastapi.testclient import TestClient

from server.analytics import build_stats
from server.db import now_dt, iso
from server.main import create_app
from shared.models import TaskCreate, WorkflowType


def _task(engine, title: str, *, created, started, finished, status="done", workflow=WorkflowType.SIMPLE):
    task = engine.create_task(TaskCreate(title=title, workflow_type=workflow))
    engine.db.update_task(
        task["id"], created_at=iso(created), started_at=iso(started),
        finished_at=iso(finished) if finished else None, status=status,
    )
    return task["id"]


def test_stats_throughput_and_timing_use_utc_days_and_separate_durations(stack):
    now = now_dt().replace(hour=12, minute=0, second=0, microsecond=0)
    yesterday = now - timedelta(days=1)
    _task(
        stack.engine, "cross day", created=yesterday.replace(hour=23),
        started=now.replace(hour=1), finished=now.replace(hour=3),
    )
    _task(
        stack.engine, "failed", created=now.replace(hour=4),
        started=now.replace(hour=4), finished=now.replace(hour=5), status="failed",
    )
    stats = build_stats(stack.db, "7d")

    assert stats["throughput"]["totals"] == {
        "created": 2, "completed": 1, "failed": 1, "cancelled": 0, "terminal": 2,
    }
    assert stats["throughput"]["completion_rate"] == 0.5
    assert stats["throughput"]["days"][-1]["completed"] == 1
    simple = next(row for row in stats["timing"] if row["workflow_type"] == "simple")
    assert simple["average_completion_seconds"] == 7200
    assert simple["average_queue_seconds"] == 3600


def test_stats_empty_database_has_stable_zero_values(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        assert client.post("/api/auth/login", json={"token": "adm"}).status_code == 200
        response = client.get("/api/ui/stats?range=30d")
    assert response.status_code == 200
    payload = response.json()
    assert payload["throughput"]["days"]
    assert payload["throughput"]["totals"] == {
        "created": 0, "completed": 0, "failed": 0, "cancelled": 0, "terminal": 0,
    }
    assert payload["throughput"]["completion_rate"] == 0
    assert payload["throughput"]["failure_cancel_rate"] == 0
    assert {item["workflow_type"] for item in payload["timing"]} == {
        "simple", "dev_review", "design_first", "research",
    }
    assert all(item["average_completion_seconds"] == 0 for item in payload["timing"])
    assert all(item["count"] == 0 for item in payload["backlog"])


def test_stats_respect_fixed_space_scope(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        headers = {"Authorization": "Bearer adm"}
        engine = app.state.engine
        agenthub = engine.create_task(TaskCreate(title="AgentHub task", repo="agent-todo"))
        app.state.engine.create_task(TaskCreate(title="Mandou task", repo="rss-pipeline"))
        app.state.db.update_task(
            agenthub["id"], session_refs={"execute": {"worker_id": "agent-worker"}}
        )
        app.state.db.heartbeat("agent-worker", "AgentHub worker", ["codex"], 2, [], {}, 90)
        app.state.db.heartbeat("mandou-worker", "Mandou worker", ["codex"], 2, [], {}, 90)

        response = client.get("/api/ui/stats?range=all&space_id=agenthub", headers=headers)
        assert response.status_code == 200
        payload = response.json()
        assert payload["throughput"]["totals"]["created"] == 1
        assert payload["distribution"]["repo"] == [
            {"key": "agent-todo", "label": "agent-todo", "count": 1}
        ]
        assert [worker["id"] for worker in payload["workers"]] == ["agent-worker"]
        assert client.get("/api/ui/stats?space_id=unknown", headers=headers).status_code == 422

