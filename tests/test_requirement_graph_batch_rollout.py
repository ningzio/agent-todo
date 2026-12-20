from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from server.config import Settings
from server.db import iso, now_dt
from server.engine import EngineError
from server.main import create_app
from server.notifier.base import SendResult
from shared.models import TaskCreate, WorkerHeartbeatRequest


ADMIN = {"Authorization": "Bearer adm"}


@contextmanager
def _client(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        yield app, client


def _batch_task(engine, title: str, *, model: str = "gpt-6.3-astra"):
    return engine.create_task(TaskCreate(
        title=title,
        description="Read-only research input",
        acceptance_criteria="Return the research result",
        workflow_type="research",
        stage_executor="codex",
        model=model,
        repo="agent-todo",
        draft=True,
        notify_policy="immediate",
    ))


def _enable_batch(settings, task_ids: list[str], rollout_id: str = "osaka-first"):
    settings.requirement_graph_batch_enabled = True
    settings.requirement_graph_batch_rollout_id = rollout_id
    settings.requirement_graph_batch_task_ids = ",".join(task_ids)


def _activate_batch_task(engine, task_id: str):
    engine.create_requirement_graph_draft(task_id)
    engine.approve_proposal(task_id)
    state = engine.seal_requirement_graph(task_id, 0)
    return next(node for node in state["graph"]["nodes"] if node["node_key"] == "research")


def _heartbeat(engine):
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01",
        name="Osaka Codex",
        capabilities=["codex", "linux"],
        max_concurrency=2,
    ))


def _claim(engine, task_id: str, node_id: str):
    return engine.claim_requirement_graph_node(
        task_id, node_id, "osaka-a1-01", executor="codex",
    )


def test_batch_settings_are_fail_closed_and_capped_at_three(tmp_path):
    common = {
        "db_path": str(tmp_path / "settings.db"),
        "_env_file": None,
        "requirement_graph_batch_enabled": True,
        "requirement_graph_batch_rollout_id": "osaka-first",
    }
    with pytest.raises(ValueError, match="TASK_IDS is required"):
        Settings(**common)
    with pytest.raises(ValueError, match="cannot exceed 3"):
        Settings(**{**common, "requirement_graph_batch_task_ids": "T-1,T-2,T-3,T-4"})
    with pytest.raises(ValueError, match="cannot overlap"):
        Settings(**{
            **common,
            "requirement_graph_batch_task_ids": "T-1",
            "requirement_graph_canary_task_id": "T-1",
        })
    settings = Settings(**{
        **common,
        "requirement_graph_batch_enabled": False,
        "requirement_graph_batch_task_ids": "",
    })
    assert settings.requirement_graph_batch_enabled is False


def test_batch_graph_is_osaka_only_and_running_attempt_survives_manual_kill_switch(settings):
    with _client(settings) as (app, client):
        task = _batch_task(app.state.engine, "batch happy path")
        _enable_batch(app.state.settings, [task["id"]])
        node = _activate_batch_task(app.state.engine, task["id"])

        status = client.get(
            "/api/admin/requirement-graph/batch-rollout", headers=ADMIN,
        )
        assert status.status_code == 200, status.text
        assert status.json()["gate_open"] is True
        assert status.json()["admitted_count"] == 1

        with pytest.raises(EngineError) as denied:
            app.state.engine.claim_requirement_graph_node(
                task["id"], node["node_id"], "mac-worker", executor="codex",
            )
        assert denied.value.code == "forbidden"

        _heartbeat(app.state.engine)
        claim = _claim(app.state.engine, task["id"], node["node_id"])
        app.state.settings.requirement_graph_batch_enabled = False

        renewed = app.state.engine.renew_requirement_graph_lease(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01",
        )
        assert renewed["ok"] is True
        result = app.state.engine.report_requirement_graph_node_result(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01", exit_code=0,
            summary="research complete\nAgentTodo acceptance: satisfied",
            session_ref={"thread_id": "batch-session"},
        )
        assert result["task_status"] == "in_review"
        assert result["root_status"] == "awaiting_acceptance"

        rolled_back = client.get(
            "/api/admin/requirement-graph/batch-rollout", headers=ADMIN,
        ).json()
        assert rolled_back["enabled"] is False
        assert rolled_back["gate_open"] is False
        assert rolled_back["tripped"] is False
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task["id"],),
        )["n"] == 1

        legacy = app.state.engine.create_task(TaskCreate(
            title="legacy fallback remains available",
            workflow_type="simple",
            stage_executor="codex",
            required_capabilities=["server-ops"],
        ))
        legacy_claim = app.state.engine.claim(
            "osaka-a1-01", ["codex", "linux", "server-ops"],
            available_executors=["codex"],
        )
        assert legacy_claim["id"] == legacy["id"]


def test_reconfigured_rollout_cannot_claim_an_old_batch_member(settings):
    with _client(settings) as (app, _client_instance):
        task = _batch_task(app.state.engine, "old rollout member")
        _enable_batch(app.state.settings, [task["id"]], rollout_id="old-rollout")
        node = _activate_batch_task(app.state.engine, task["id"])
        _heartbeat(app.state.engine)

        app.state.settings.requirement_graph_batch_rollout_id = "new-rollout"
        with pytest.raises(EngineError) as denied:
            _claim(app.state.engine, task["id"], node["node_id"])
        assert denied.value.code == "graph_rollout_disabled"

        app.state.settings.requirement_graph_batch_rollout_id = "old-rollout"
        app.state.settings.requirement_graph_batch_task_ids = ""
        with pytest.raises(EngineError) as removed:
            _claim(app.state.engine, task["id"], node["node_id"])
        assert removed.value.code == "graph_rollout_disabled"


def test_batch_candidate_validation_rejects_unlisted_and_unsafe_tasks(settings):
    with _client(settings) as (app, _client_instance):
        allowed = _batch_task(app.state.engine, "allowed task")
        unlisted = _batch_task(app.state.engine, "unlisted task")
        unsafe = _batch_task(app.state.engine, "wrong model", model="gpt-6.2-astra")
        _enable_batch(app.state.settings, [allowed["id"], unsafe["id"]])

        with pytest.raises(EngineError) as unlisted_error:
            app.state.engine.create_requirement_graph_draft(unlisted["id"])
        assert unlisted_error.value.code == "graph_batch_not_allowed"

        with pytest.raises(EngineError) as unsafe_error:
            app.state.engine.create_requirement_graph_draft(unsafe["id"])
        assert unsafe_error.value.code == "graph_batch_not_safe"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (unsafe["id"],),
        )["n"] == 0


def test_batch_concurrency_overrun_trips_gate_before_second_graph(settings):
    with _client(settings) as (app, _client_instance):
        first = _batch_task(app.state.engine, "first batch task")
        second = _batch_task(app.state.engine, "second batch task")
        _enable_batch(app.state.settings, [first["id"], second["id"]])
        _activate_batch_task(app.state.engine, first["id"])

        with pytest.raises(EngineError) as overrun:
            app.state.engine.create_requirement_graph_draft(second["id"])
        assert overrun.value.code == "graph_rollout_tripped"
        status = app.state.engine.requirement_graph_batch_rollout_status()
        assert status["tripped"] is True
        assert status["trigger_reason"] == "concurrency_limit_exceeded"
        assert set(status["affected_task_ids"]) == {first["id"], second["id"]}
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (second["id"],),
        )["n"] == 0


def test_batch_cumulative_limit_does_not_trip_at_acceptance_or_block_rework(settings):
    with _client(settings) as (app, _client_instance):
        tasks = [_batch_task(app.state.engine, f"sequential batch task {index}")
                 for index in range(1, 4)]
        _enable_batch(app.state.settings, [task["id"] for task in tasks])

        for index, task in enumerate(tasks, start=1):
            node = _activate_batch_task(app.state.engine, task["id"])
            _heartbeat(app.state.engine)
            claim = _claim(app.state.engine, task["id"], node["node_id"])
            result = app.state.engine.report_requirement_graph_node_result(
                task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
                "osaka-a1-01", exit_code=0,
                summary="research complete\nAgentTodo acceptance: satisfied",
            )
            assert result["root_status"] == "awaiting_acceptance"
            rollout = app.state.engine.requirement_graph_batch_rollout_status()
            assert rollout["admitted_count"] == index
            assert rollout["tripped"] is False

            if index < 3:
                app.state.engine.accept_requirement_graph(task["id"], "synthetic acceptance")
                continue

            reopened = app.state.engine.request_rework(
                task["id"], "Please clarify the source evidence.",
                actor="muse", node_id=node["node_id"],
            )
            assert reopened["graph_rework"]["status"] == "pending"
            assert reopened["graph_rework"]["root_status"] == "running"
            assert app.state.engine.requirement_graph_batch_rollout_status()["tripped"] is False


def test_batch_lease_expiry_fails_without_automatic_retry(settings):
    with _client(settings) as (app, _client_instance):
        task = _batch_task(app.state.engine, "lease failure")
        _enable_batch(app.state.settings, [task["id"]])
        node = _activate_batch_task(app.state.engine, task["id"])
        _heartbeat(app.state.engine)
        claim = _claim(app.state.engine, task["id"], node["node_id"])

        reclaimed = app.state.engine.reclaim_expired_requirement_graph_leases(
            as_of=now_dt() + timedelta(seconds=91),
        )
        assert reclaimed == 1
        assert app.state.db.query_one(
            "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],),
        )["outcome"] == "lease_expired"
        assert app.state.db.get_task(task["id"])["status"] == "failed"
        status = app.state.engine.requirement_graph_batch_rollout_status()
        assert status["tripped"] is True
        assert status["trigger_reason"] == "graph_lease_expired"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (node["node_id"],),
        )["n"] == 1


def test_batch_worker_heartbeat_loss_trips_admission_gate_but_preserves_running_attempt(settings):
    with _client(settings) as (app, _client_instance):
        task = _batch_task(app.state.engine, "stale worker heartbeat")
        _enable_batch(app.state.settings, [task["id"]])
        node = _activate_batch_task(app.state.engine, task["id"])
        _heartbeat(app.state.engine)
        claim = _claim(app.state.engine, task["id"], node["node_id"])

        running_attempt = app.state.db.query_one(
            "SELECT lease_expires_at FROM attempt_history WHERE attempt_id=?",
            (claim["attempt_id"],),
        )
        assert running_attempt["lease_expires_at"] > iso(now_dt())
        stale_heartbeat = iso(now_dt() - timedelta(seconds=app.state.settings.lease_seconds + 1))
        with app.state.db.transaction() as conn:
            conn.execute(
                "UPDATE workers SET last_heartbeat_at=? WHERE id=?",
                (stale_heartbeat, "osaka-a1-01"),
            )

        assert app.state.engine.reclaim_expired_requirement_graph_leases() == 0
        rollout = app.state.db.query_one(
            "SELECT tripped_at,trigger_reason FROM requirement_graph_batch_rollouts "
            "WHERE rollout_id=?", ("osaka-first",),
        )
        assert rollout["tripped_at"] is not None
        assert rollout["trigger_reason"] == "worker_heartbeat_lost"
        status = app.state.engine.requirement_graph_batch_rollout_status()
        assert status["tripped"] is True
        assert status["trigger_reason"] == "worker_heartbeat_lost"

        with pytest.raises(EngineError) as denied:
            _claim(app.state.engine, task["id"], node["node_id"])
        assert denied.value.code == "graph_rollout_tripped"

        # A recovered worker can continue its still-live attempt after the
        # persistent gate has stopped additional batch admissions.
        _heartbeat(app.state.engine)
        renewed = app.state.engine.renew_requirement_graph_lease(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01",
        )
        assert renewed["ok"] is True
        result = app.state.engine.report_requirement_graph_node_result(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01", exit_code=0,
            summary=(
                "research complete\nEvidence: synthetic result.\n"
                "AgentTodo acceptance: satisfied"
            ),
        )
        assert result["task_status"] == "in_review"
        assert result["root_status"] == "awaiting_acceptance"
        assert app.state.db.query_one(
            "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],),
        )["outcome"] == "completed"
        persisted_gate = app.state.engine.requirement_graph_batch_rollout_status()
        assert persisted_gate["tripped"] is True
        assert persisted_gate["trigger_reason"] == "worker_heartbeat_lost"


def test_batch_result_failure_is_terminal_and_trips_breaker(settings):
    with _client(settings) as (app, _client_instance):
        task = _batch_task(app.state.engine, "result failure")
        _enable_batch(app.state.settings, [task["id"]])
        node = _activate_batch_task(app.state.engine, task["id"])
        _heartbeat(app.state.engine)
        claim = _claim(app.state.engine, task["id"], node["node_id"])

        result = app.state.engine.report_requirement_graph_node_result(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01", exit_code=1, summary="research failed",
        )
        assert result["task_status"] == "failed"
        assert result["node_status"] == "failed"
        status = app.state.engine.requirement_graph_batch_rollout_status()
        assert status["tripped"] is True
        assert status["trigger_reason"] == "graph_task_failed_or_blocked"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (node["node_id"],),
        )["n"] == 1


def test_batch_notification_delivery_failure_trips_breaker(settings, monkeypatch):
    with _client(settings) as (app, _client_instance):
        task = _batch_task(app.state.engine, "notification failure")
        _enable_batch(app.state.settings, [task["id"]])
        node = _activate_batch_task(app.state.engine, task["id"])
        _heartbeat(app.state.engine)
        claim = _claim(app.state.engine, task["id"], node["node_id"])
        app.state.engine.report_requirement_graph_node_result(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01", exit_code=0, summary="research complete",
        )
        outbox = app.state.db.query_one(
            "SELECT id FROM notifications_outbox WHERE task_id=?", (task["id"],),
        )
        assert outbox is not None

        async def failed_send(_message):
            return SendResult(provider="console", ok=False, error="synthetic delivery failure")

        monkeypatch.setattr(app.state.notifier.provider, "send", failed_send)
        assert asyncio.run(app.state.notifier.process_outbox_once()) == 0

        row = app.state.db.query_one(
            "SELECT status FROM notifications_outbox WHERE id=?", (outbox["id"],),
        )
        assert row["status"] == "failed"
        status = app.state.engine.requirement_graph_batch_rollout_status()
        assert status["tripped"] is True
        assert status["trigger_reason"] == "notification_delivery_failed"
