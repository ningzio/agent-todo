from __future__ import annotations

import json
import sqlite3
from datetime import timedelta

from fastapi.testclient import TestClient
import pytest

from server.agent_registry.audit import ATTEMPT_AUDIT_FIELDS
from server.agent_registry.catalog import (
    DEFAULT_USER_ID,
    DEFAULT_WORKSPACE_ID,
    PROJECT_GRANT_SEEDS,
    REGISTERED_PROJECTS,
)
from server.agent_registry.models import ProjectAgentGrantRecord
from server.agent_registry.store import (
    backfill_legacy_attempt_ownership,
    initialize_schema,
    legacy_attempt_identity_fields,
)
from server.config import Settings
from server.db import Database, iso, now_dt
from server.main import create_app
from shared.models import TaskCreate, WorkerHeartbeatRequest, WorkflowType
from shared.permissions import PERMISSION_ATOMS


def _heartbeat(engine, worker_id, capabilities, max_concurrency, executor_concurrency=None):
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id=worker_id,
        capabilities=capabilities,
        max_concurrency=max_concurrency,
        executor_concurrency=executor_concurrency or {},
    ))


@pytest.fixture
def dot_app(settings):
    dot_settings = Settings(
        **{**settings.model_dump(), "dot_enabled": True, "dot_mcp_token": "dot-tok"},
        _env_file=None,
    )
    app = create_app(dot_settings)
    yield app
    app.state.db.close()


def test_registry_schema_is_versioned_seeded_and_idempotent(settings):
    db = Database(settings.db_path)
    snapshot = db.agent_registry.snapshot()
    assert len(snapshot["agents"]) == 7
    assert len(snapshot["instances"]) == 7
    assert len(snapshot["grants"]) == 14

    agents = {agent["id"]: agent for agent in snapshot["agents"]}
    assert agents["human-ning"]["permissions"] == sorted(PERMISSION_ATOMS)
    assert agents["wally-muse"]["permissions"] == sorted({
        "task.create", "task.review", "task.cancel", "task.assign", "project.view",
        "agent.list", "agent.manage", "code.read", "pr.merge", "deploy",
    })
    assert agents["agy"]["status"] == "paused"
    assert agents["codex-osaka"]["max_concurrency"] == 5
    assert agents["dot"]["max_concurrency"] == 1
    assert {grant["project_id"] for grant in snapshot["grants"]} == set(REGISTERED_PROJECTS)
    expected_grants = {
        ("agent-todo", "wally-muse"), ("agent-todo", "dot"),
        ("agent-todo", "cue"), ("agent-todo", "codex-osaka"),
        ("agent-todo", "codex-mac"), ("agent-todo", "agy"),
        ("agent-todo", "human-ning"),
        ("rss-pipeline", "wally-muse"), ("rss-pipeline", "dot"),
        ("rss-pipeline", "cue"), ("rss-pipeline", "codex-osaka"),
        ("rss-pipeline", "codex-mac"), ("rss-pipeline", "agy"),
        ("rss-pipeline", "human-ning"),
    }
    assert {(seed.project_id, seed.agent_id) for seed in PROJECT_GRANT_SEEDS} == expected_grants
    assert {(grant["project_id"], grant["agent_id"]) for grant in snapshot["grants"]} == expected_grants
    default_grant = ProjectAgentGrantRecord(
        id="grant:unapproved", project_id="agent-todo", agent_id="cue",
        permissions=[], user_id=DEFAULT_USER_ID, workspace_id=DEFAULT_WORKSPACE_ID,
    )
    assert default_grant.enabled is False
    grants_by_pair = {(grant["project_id"], grant["agent_id"]): grant for grant in snapshot["grants"]}
    for project_id, agent_id in expected_grants:
        assert grants_by_pair[(project_id, agent_id)]["permissions"] == agents[agent_id]["permissions"]
        assert grants_by_pair[(project_id, agent_id)]["enabled"] is True
    assert all(
        record["user_id"] == DEFAULT_USER_ID and record["workspace_id"] == DEFAULT_WORKSPACE_ID
        for collection in snapshot.values() for record in collection
    )
    assert all(record["created_by_user_id"] is None
               for collection in snapshot.values() for record in collection)
    wally = db.agent_registry.attempt_audit_fields(
        worker_id="muse", executor="muse", project_id="agent-todo",
        required_permissions=[], session_permissions_max=[], required_capabilities=[],
    )
    assert wally["agent_id"] == "wally-muse"
    assert wally["identity_source"] == "legacy_self_reported"

    version = db._conn.execute(
        "SELECT version FROM agent_registry_versions WHERE name='agent_registry'"
    ).fetchone()["version"]
    assert version == 1
    for table in ("agents", "agent_instances", "project_agent_grants"):
        columns = {row["name"] for row in db._conn.execute(f"PRAGMA table_info({table})")}
        assert {"user_id", "workspace_id", "created_by_user_id"} <= columns
    db.close()

    db = Database(settings.db_path)
    assert len(db.agent_registry.snapshot()["agents"]) == 7
    assert len(db.agent_registry.snapshot()["grants"]) == 14
    db.close()


def test_schema_seed_switch_is_additive_and_does_not_lower_schema_version(settings):
    db = Database(settings.db_path, agent_registry_enabled=False)
    assert db.agent_registry.snapshot() == {"agents": [], "instances": [], "grants": []}
    assert db._conn.execute(
        "SELECT version FROM agent_registry_versions WHERE name='agent_registry'"
    ).fetchone()["version"] == 1
    with db.transaction() as connection:
        connection.execute(
            "UPDATE agent_registry_versions SET version=2 WHERE name='agent_registry'"
        )
        initialize_schema(connection)
    assert db._conn.execute(
        "SELECT version FROM agent_registry_versions WHERE name='agent_registry'"
    ).fetchone()["version"] == 2
    assert len(db.agent_registry.snapshot()["agents"]) == 7
    db.close()


def test_muse_gate_identity_and_resumable_backfill_mapping(settings):
    assert legacy_attempt_identity_fields({
        "executor": "human", "actor": "muse",
    }) == {
        "agent_id": "wally-muse",
        "agent_instance_id": "instance:wally-muse:muse",
        "identity_source": "legacy_self_reported",
        "identity_mapping_status": "mapped",
    }
    app = create_app(settings)
    db = app.state.db
    task = app.state.engine.create_task(TaskCreate(
        title="late legacy gate", repo="agent-todo",
    ))
    db.update_task(task["id"], stage_history=[{
        "stage": "execute", "attempt_id": "muse-gate", "executor": "human",
        "actor": "muse", "outcome": "completed",
    }])
    with db.transaction() as connection:
        connection.execute(
            "INSERT INTO agent_registry_backfill_state(name,last_task_number,completed) "
            "VALUES ('attempt_agent_ownership',100,1) "
            "ON CONFLICT(name) DO UPDATE SET last_task_number=100,completed=1"
        )
    db.agent_registry.reset_attempt_backfill()
    db.agent_registry.backfill_legacy_attempt_ownership()
    attempt = db.get_task(task["id"])["stage_history"][0]
    assert attempt["agent_id"] == "wally-muse"
    assert attempt["agent_instance_id"] == "instance:wally-muse:muse"
    db.close()


def test_attempt_backfill_start_resumes_cursor_and_reset_is_explicit(stack):
    engine = stack.engine
    tasks = [
        engine.create_task(TaskCreate(title=f"backfill resume {index}", repo="agent-todo"))
        for index in range(2)
    ]
    for task in tasks:
        stack.db.update_task(task["id"], stage_history=[{
            "stage": "execute", "attempt_id": f"attempt-{task['id']}",
            "worker_id": "osaka-a1-01", "executor": "codex", "outcome": "completed",
        }])

    registry = stack.db.agent_registry
    registry.start_attempt_backfill()
    registry.backfill_legacy_attempt_ownership(batch_size=1)
    first_cursor = stack.db.query_one(
        "SELECT last_task_number, completed FROM agent_registry_backfill_state "
        "WHERE name='attempt_agent_ownership'"
    )
    registry.start_attempt_backfill()
    resumed_cursor = stack.db.query_one(
        "SELECT last_task_number, completed FROM agent_registry_backfill_state "
        "WHERE name='attempt_agent_ownership'"
    )
    assert resumed_cursor == first_cursor
    registry.backfill_legacy_attempt_ownership(batch_size=1)
    assert stack.db.get_task(tasks[1]["id"])["stage_history"][0]["agent_id"] == "codex-osaka"

    registry.reset_attempt_backfill()
    reset_cursor = stack.db.query_one(
        "SELECT last_task_number, completed FROM agent_registry_backfill_state "
        "WHERE name='attempt_agent_ownership'"
    )
    assert reset_cursor == {"last_task_number": 0, "completed": 0}


def test_claim_records_legacy_self_reported_attempt_ownership(stack):
    _heartbeat(stack.engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    task = stack.engine.create_task(TaskCreate(
        title="registry attribution", repo="agent-todo", workflow_type=WorkflowType.SIMPLE,
    ))

    claimed = stack.engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )
    assert claimed["id"] == task["id"]
    attempt = claimed["stage_history"][-1]
    assert attempt["agent_id"] == "codex-osaka"
    assert attempt["agent_instance_id"] == "instance:codex-osaka:osaka-a1-01"
    assert attempt["identity_source"] == "legacy_self_reported"
    assert attempt["identity_mapping_status"] == "mapped"
    assert attempt["project_agent_grant_id"] == "grant:agent-todo:codex-osaka"
    assert set(attempt["effective_session_permissions"]) == {
        *attempt["required_permissions"], "code.push",
    }
    assert set(ATTEMPT_AUDIT_FIELDS) <= set(attempt)


def test_registry_claim_audit_failure_does_not_block_legacy_claim(stack, monkeypatch):
    _heartbeat(stack.engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    task = stack.engine.create_task(TaskCreate(title="audit failure fallback", repo="agent-todo"))

    def fail_audit(**kwargs):
        raise RuntimeError("simulated registry read failure")

    monkeypatch.setattr(stack.db.agent_registry, "attempt_audit_fields", fail_audit)
    claimed = stack.engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )
    assert claimed["id"] == task["id"]
    assert claimed["status"] == "running"
    assert claimed["stage_history"][-1]["outcome"] == "running"
    assert "agent_id" not in claimed["stage_history"][-1]


def test_unknown_worker_attempt_keeps_agent_ownership_null(stack):
    _heartbeat(stack.engine, "unmapped-worker", ["codex"], 1)
    task = stack.engine.create_task(TaskCreate(
        title="unmapped attribution", repo="agent-todo", workflow_type=WorkflowType.SIMPLE,
    ))
    claimed = stack.engine.claim("unmapped-worker", ["codex"], available_executors=["codex"])
    assert claimed["id"] == task["id"]
    attempt = claimed["stage_history"][-1]
    assert attempt["agent_id"] is None
    assert attempt["agent_instance_id"] is None
    assert attempt["identity_mapping_status"] == "unmapped"
    unresolved = stack.engine.agent_shadow_report()["unmapped_attempts"]
    assert unresolved == [{
        "task_id": task["id"],
        "attempt_id": attempt["attempt_id"],
        "stage": "execute",
        "worker_id": "unmapped-worker",
        "executor": "codex",
        "agent_id": None,
        "agent_instance_id": None,
        "reason": "no_seed_mapping",
    }]


def test_legacy_attempt_backfill_preserves_unknown_ownership(settings):
    app = create_app(settings)
    db = app.state.db
    engine = app.state.engine
    known_task = engine.create_task(TaskCreate(title="legacy known", repo="agent-todo"))
    unknown_task = engine.create_task(TaskCreate(title="legacy unknown", repo="agent-todo"))
    db.update_task(known_task["id"], stage_history=[{
        "stage": "execute", "attempt_id": "known-attempt", "worker_id": "osaka-a1-01",
        "executor": "codex", "outcome": "completed",
    }])
    db.update_task(unknown_task["id"], stage_history=[{
        "stage": "execute", "attempt_id": "unknown-attempt", "worker_id": "other-worker",
        "executor": "codex", "outcome": "completed",
    }])
    app.state.db.close()

    connection = sqlite3.connect(settings.db_path)
    connection.execute("PRAGMA foreign_keys=OFF")
    connection.execute("DROP TABLE project_agent_grants")
    connection.execute("DROP TABLE agent_instances")
    connection.execute("DROP TABLE agents")
    connection.execute("DROP TABLE agent_registry_versions")
    connection.execute("DROP TABLE agent_registry_backfill_state")
    connection.commit()
    connection.close()

    migrated = Database(settings.db_path)
    while not migrated.agent_registry.attempt_backfill_complete():
        migrated.agent_registry.backfill_legacy_attempt_ownership(batch_size=1)
    known = migrated.get_task(known_task["id"])["stage_history"][0]
    unknown = migrated.get_task(unknown_task["id"])["stage_history"][0]
    assert known["agent_id"] == "codex-osaka"
    assert known["agent_instance_id"] == "instance:codex-osaka:osaka-a1-01"
    assert known["identity_source"] == "legacy_self_reported"
    assert unknown.get("agent_id") is None
    assert unknown.get("agent_instance_id") is None

    with migrated.transaction() as conn:
        conn.execute(
            "UPDATE agent_registry_backfill_state SET last_task_number=0, completed=0 "
            "WHERE name='attempt_agent_ownership'"
        )
        first_batch = backfill_legacy_attempt_ownership(conn, batch_size=1)
        first_cursor = conn.execute(
            "SELECT last_task_number, completed FROM agent_registry_backfill_state "
            "WHERE name='attempt_agent_ownership'"
        ).fetchone()
        second_batch = backfill_legacy_attempt_ownership(conn, batch_size=1)
    assert first_batch == 0
    assert first_cursor["last_task_number"] == 1
    assert first_cursor["completed"] == 0
    assert second_batch == 0
    assert migrated.get_task(known_task["id"])["status"] == known_task["status"]
    assert migrated.get_task(unknown_task["id"])["status"] == unknown_task["status"]
    migrated.close()


def test_shadow_report_marks_tightening_expansion_and_human_gate_without_side_effects(dot_app):
    with TestClient(dot_app) as client:
        engine = dot_app.state.engine
        _heartbeat(engine, "mac-local", ["codex", "antigravity", "cue", "macos", "local-dev"], 2)
        _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)

        review_task = engine.create_task(TaskCreate(
            title="review permission comparison", repo="agent-todo",
            workflow_type=WorkflowType.DEV_REVIEW,
        ))
        dev_claim = engine.claim(
            "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
        )
        engine.submit_stage_result(
            review_task["id"], "implementation ready", actor="executor",
            attempt_id=dev_claim["session_refs"]["dev"]["claim_id"],
        )

        dot_task = engine.create_task(TaskCreate(
            title="dot adviser comparison", repo="agent-todo", workflow_type=WorkflowType.RESEARCH,
            stage_overrides={"research": {"executor": "dot", "required_capabilities": ["dot"]}},
        ))
        cue_read_task = engine.create_task(TaskCreate(
            title="Cue read-only comparison", repo="agent-todo", workflow_type=WorkflowType.RESEARCH,
            stage_overrides={"research": {"executor": "cue", "required_capabilities": ["cue"]}},
        ))
        cue_write_task = engine.create_task(TaskCreate(
            title="Cue write restriction comparison", repo="agent-todo", workflow_type=WorkflowType.SIMPLE,
            stage_overrides={"execute": {"executor": "cue", "required_capabilities": ["cue"]}},
        ))
        engine.grant_dot_project("agent-todo", True)
        engine.dot.subscribe(
            "dot", "dot", "agent-todo", "task.assigned",
            iso(now_dt() + timedelta(hours=1)),
        )

        gate_task = engine.create_task(TaskCreate(
            title="existing human gate", repo="agent-todo", workflow_type=WorkflowType.BUG_UI,
            acceptance_executor="human", stage_options={"qc_repro": False},
            bug_ui_triage={"trivial": True},
        ))
        gate_dev_claim = engine.claim(
            "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
        )
        assert gate_dev_claim["id"] == gate_task["id"]
        engine.submit_stage_result(
            gate_task["id"], "development ready", actor="executor",
            attempt_id=gate_dev_claim["session_refs"]["dev"]["claim_id"],
        )
        gate_task = dot_app.state.db.get_task(gate_task["id"])
        before_task = dot_app.state.db.get_task(dot_task["id"])
        before_events = dot_app.state.db.list_events(dot_task["id"], limit=100)
        before_outbox = dot_app.state.db.list_outbox(limit=100)
        before_dispatches = engine.dot.rows("SELECT * FROM dot_dispatches")

        response = client.get("/api/admin/agent-shadow-report", headers={"Authorization": "Bearer adm"})
        assert response.status_code == 200, response.text
        report = response.json()
        assert report["mode"] == "shadow_only"
        assert report["report_version"] == 3
        assert report["snapshot"]["consistent_read_transaction"] is True
        assert report["snapshot"]["captured_at"] == report["generated_at"]
        assert report["snapshot"]["worker_online_evaluated_at"] == report["generated_at"]
        assert report["dot_routing_snapshot"]["captured_at"] == report["generated_at"]
        assert report["dispatch_authority"] == "legacy_worker_and_dot_routes"
        assert report["registry_mapping_used_for_authorization"] is False
        assert report["side_effects"] == {"claims": 0, "notifications": 0, "credentials": 0}

        by_task = {task["task_id"]: task for task in report["tasks"]}
        review = by_task[review_task["id"]]
        assert review["difference_types"] == ["old_allowed_new_denied"]
        tightening = review["differences"]["old_allowed_new_denied"][0]
        assert tightening["new_reason"] == "missing_permissions"
        assert tightening["classification"] == "needs_review"
        assert tightening["legacy_request_state"] == "unknown"
        assert tightening["review_status"] == "needs_review"
        assert review["legacy_request"]["missing_inputs"] == [
            "claim.capabilities", "claim.available_executors",
        ]
        assert review["legacy_signals"]["dispatchability"]["state"] == "unknown"
        dot = by_task[dot_task["id"]]
        assert dot["difference_types"] == ["old_denied_new_allowed"]
        expansion = dot["differences"]["old_denied_new_allowed"][0]
        assert expansion["risk"] == "high"
        assert expansion["legacy_reason"] == "no_active_dot_dispatch"
        assert dot["legacy_signals"]["dispatchability"]["state"] == "dispatchable"
        assert dot["legacy_signals"]["notifiability"]["state"] == "subscription_active"
        assert dot["legacy_signals"]["claimability"]["state"] == "not_claimable"
        cue_read = by_task[cue_read_task["id"]]
        assert cue_read["difference_types"] == []
        assert cue_read["shadow_candidates"][0]["agent_id"] == "cue"
        cue_write = by_task[cue_write_task["id"]]
        assert cue_write["difference_types"] == ["old_allowed_new_denied"]
        assert cue_write["differences"]["old_allowed_new_denied"][0]["missing_permissions"] == [
            "code.write",
        ]
        gate = by_task[gate_task["id"]]
        assert gate["comparison"] == "human_gate_baseline"
        assert gate["shadow_decision"] == "not_evaluated_human_nodes_out_of_scope"

        assert dot_app.state.db.get_task(dot_task["id"]) == before_task
        assert dot_app.state.db.list_events(dot_task["id"], limit=100) == before_events
        assert dot_app.state.db.list_outbox(limit=100) == before_outbox
        assert engine.dot.rows("SELECT * FROM dot_dispatches") == before_dispatches

        assert engine.prepare_dot_dispatches() == 1
        dispatch = engine.dot.rows(
            "SELECT dispatch_id FROM dot_dispatches WHERE task_id=?", (dot_task["id"],)
        )[0]
        engine.claim_for_push_node(dot_task["id"], dispatch["dispatch_id"], "dot")
        dot_attempt = dot_app.state.db.get_task(dot_task["id"])["stage_history"][-1]
        assert dot_attempt["agent_id"] == "dot"
        assert dot_attempt["agent_instance_id"] == "instance:dot:dot"
        assert dot_attempt["identity_source"] == "legacy_self_reported"


def test_shadow_uses_node_declarations_and_limits_sensitive_candidates_to_humans(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    _heartbeat(engine, "mac-local", ["codex", "macos", "local-dev"], 2)

    sensitive_task = engine.create_task(TaskCreate(
        title="sensitive declared permission", repo="agent-todo",
        stage_overrides={"execute": {"required_permissions": ["pr.merge", "deploy"]}},
    ))
    permission_task = engine.create_task(TaskCreate(
        title="declared permission checked first", repo="agent-todo",
        stage_overrides={
            "execute": {
                "required_permissions": ["agent.manage"],
                "required_capabilities": ["missing-capability"],
            },
        },
    ))
    capability_task = engine.create_task(TaskCreate(
        title="declared capability checked after permission", repo="agent-todo",
        stage_overrides={
            "execute": {
                "required_permissions": ["task.claim"],
                "required_capabilities": ["missing-capability"],
            },
        },
    ))

    registered_agents = {
        agent["id"]: agent for agent in stack.db.agent_registry.snapshot()["agents"]
    }
    with sqlite3.connect(stack.settings.db_path) as connection:
        for agent_id in ("codex-osaka", "codex-mac"):
            declared_permissions = json.dumps(
                sorted(set(registered_agents[agent_id]["permissions"]) | {"pr.merge", "deploy"})
            )
            connection.execute(
                "UPDATE agents SET permissions_json=? WHERE id=?",
                (declared_permissions, agent_id),
            )
            connection.execute(
                "UPDATE project_agent_grants SET permissions_json=? "
                "WHERE project_id='agent-todo' AND agent_id=?",
                (declared_permissions, agent_id),
            )

    task_ids = [sensitive_task["id"], permission_task["id"], capability_task["id"]]
    before_tasks = {task_id: stack.db.get_task(task_id) for task_id in task_ids}
    before_events = {
        task_id: stack.db.list_events(task_id, limit=100) for task_id in task_ids
    }
    before_outbox = stack.db.list_outbox(limit=100)
    before_dispatches = engine.dot.rows("SELECT * FROM dot_dispatches")

    report = engine.agent_shadow_report()
    by_task = {item["task_id"]: item for item in report["tasks"]}
    sensitive = by_task[sensitive_task["id"]]
    assert sensitive["required_permissions"] == ["deploy", "pr.merge"]
    assert sensitive["session_permissions_max"] == ["deploy", "pr.merge"]
    assert sensitive["human_only_permissions"] == ["deploy", "pr.merge"]
    assert {candidate["agent_id"] for candidate in sensitive["shadow_candidates"]} == {
        "human-ning",
    }
    assert sensitive["shadow_candidates"][0]["human_only_sensitive_candidate"] is True
    assert {candidate["reason"] for candidate in sensitive["shadow_rejections"]} == {
        "sensitive_permission_requires_human_agent",
    }
    assert all(
        item["classification"] == "intentional_tightening"
        for item in sensitive["differences"]["old_allowed_new_denied"]
    )
    assert sensitive["differences"]["old_denied_new_allowed"][0]["risk"] == "high"

    permission_rejections = by_task[permission_task["id"]]["shadow_rejections"]
    assert {item["reason"] for item in permission_rejections} == {"missing_permissions"}
    capability_rejections = by_task[capability_task["id"]]["shadow_rejections"]
    assert {item["reason"] for item in capability_rejections} == {"missing_capabilities"}

    assert report["mode"] == "shadow_only"
    assert report["side_effects"] == {"claims": 0, "notifications": 0, "credentials": 0}
    assert {task_id: stack.db.get_task(task_id) for task_id in task_ids} == before_tasks
    assert {
        task_id: stack.db.list_events(task_id, limit=100) for task_id in task_ids
    } == before_events
    assert stack.db.list_outbox(limit=100) == before_outbox
    assert engine.dot.rows("SELECT * FROM dot_dispatches") == before_dispatches


def test_existing_ui_gate_audit_maps_to_human_ning(stack):
    _heartbeat(stack.engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    task = stack.engine.create_task(TaskCreate(
        title="human gate identity", repo="agent-todo", workflow_type=WorkflowType.BUG_UI,
        acceptance_executor="human", stage_options={"qc_repro": False},
        bug_ui_triage={"trivial": True},
    ))
    claimed = stack.engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )
    stack.engine.submit_stage_result(
        task["id"], "development ready", actor="executor",
        attempt_id=claimed["session_refs"]["dev"]["claim_id"],
    )
    stack.engine.approve_gate(task["id"], note="approved", actor="admin")
    decision = stack.db.get_task(task["id"])["stage_history"][-1]
    assert decision["agent_id"] == "human-ning"
    assert decision["agent_instance_id"] == "instance:human-ning:ui-login"
    assert decision["identity_source"] == "legacy_self_reported"
    assert decision["project_agent_grant_id"] == "grant:agent-todo:human-ning"


def test_shadow_pin_only_removes_new_candidates(stack):
    _heartbeat(stack.engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    _heartbeat(stack.engine, "mac-local", ["codex", "antigravity", "macos", "local-dev"], 2)
    task = stack.engine.create_task(TaskCreate(
        title="pinned agent comparison", repo="agent-todo", workflow_type=WorkflowType.SIMPLE,
        stage_overrides={"execute": {"pinned_agent_id": "codex-osaka"}},
    ))
    unpinned_task = stack.engine.create_task(TaskCreate(
        title="Mac Codex baseline candidate", repo="agent-todo", workflow_type=WorkflowType.SIMPLE,
    ))

    report = stack.engine.agent_shadow_report()
    by_task = {item["task_id"]: item for item in report["tasks"]}
    comparison = by_task[task["id"]]
    assert comparison["pinned_agent_id"] == "codex-osaka"
    assert {candidate["worker_id"] for candidate in comparison["legacy_candidates"]} == {
        "osaka-a1-01", "mac-local",
    }
    assert {candidate["agent_id"] for candidate in comparison["shadow_candidates"]} == {"codex-osaka"}
    assert len(comparison["differences"]["old_allowed_new_denied"]) == 1
    mac_baseline = by_task[unpinned_task["id"]]
    assert {candidate["agent_id"] for candidate in mac_baseline["shadow_candidates"]} == {
        "codex-osaka", "codex-mac",
    }


def test_shadow_report_reads_registry_from_the_same_database_snapshot(stack, monkeypatch):
    original_list_workers = stack.db.list_workers

    def update_grant_between_domain_reads(*, as_of):
        with sqlite3.connect(stack.settings.db_path) as writer:
            writer.execute(
                "UPDATE project_agent_grants SET enabled=0 "
                "WHERE project_id='agent-todo' AND agent_id='cue'"
            )
        return original_list_workers(as_of=as_of)

    monkeypatch.setattr(stack.db, "list_workers", update_grant_between_domain_reads)
    report = stack.engine.agent_shadow_report()
    report_grant = next(
        grant for grant in report["registry_snapshot"]["grants"]
        if grant["project_id"] == "agent-todo" and grant["agent_id"] == "cue"
    )
    assert report_grant["enabled"] is True

    current_grant = next(
        grant for grant in stack.db.agent_registry.snapshot()["grants"]
        if grant["project_id"] == "agent-todo" and grant["agent_id"] == "cue"
    )
    assert current_grant["enabled"] is False


def test_shadow_applies_online_preferred_worker_to_both_candidate_sets(stack):
    _heartbeat(stack.engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    _heartbeat(stack.engine, "mac-local", ["codex", "macos", "local-dev"], 2)
    task = stack.engine.create_task(TaskCreate(
        title="preferred worker shadow parity", repo="agent-todo",
        preferred_worker_id="osaka-a1-01",
    ))

    report = stack.engine.agent_shadow_report()
    comparison = next(item for item in report["tasks"] if item["task_id"] == task["id"])
    assert comparison["preferred_worker_online"] is True
    assert {candidate["worker_id"] for candidate in comparison["legacy_candidates"]} == {
        "osaka-a1-01",
    }
    assert {candidate["worker_id"] for candidate in comparison["shadow_candidates"]} == {
        "osaka-a1-01",
    }


def test_shadow_dot_signals_mark_missing_subscription_and_unclaimable_dispatch(dot_app):
    with TestClient(dot_app):
        engine = dot_app.state.engine
        engine.grant_dot_project("agent-todo", True)
        task = engine.create_task(TaskCreate(
            title="Dot without notify subscription", repo="agent-todo",
            workflow_type=WorkflowType.RESEARCH,
            stage_overrides={"research": {"executor": "dot", "required_capabilities": ["dot"]}},
        ))

        report = engine.agent_shadow_report()
        comparison = next(item for item in report["tasks"] if item["task_id"] == task["id"])
        assert comparison["legacy_signals"]["dispatchability"] == {
            "state": "blocked", "reason": "active_subscription_missing",
        }
        assert comparison["legacy_signals"]["notifiability"]["state"] == "subscription_missing"
        assert comparison["legacy_signals"]["claimability"]["state"] == "not_claimable"
        assert comparison["legacy_request"]["state"] == "snapshot_evaluated"


def test_shadow_reports_dependencies_and_design_approval_before_candidates(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
    dependency = engine.create_task(TaskCreate(title="unfinished dependency", repo="agent-todo"))
    blocked = engine.create_task(TaskCreate(
        title="dependency gated", repo="agent-todo", depends_on=[dependency["id"]],
    ))
    design = engine.create_task(TaskCreate(
        title="design approval gate", repo="agent-todo", workflow_type=WorkflowType.DESIGN_FIRST,
    ))

    report = engine.agent_shadow_report()
    by_task = {task["task_id"]: task for task in report["tasks"]}
    dependency_result = by_task[blocked["id"]]
    assert dependency_result["task_rejection"] == "dependencies_incomplete"
    assert dependency_result["legacy_candidates"] == []
    assert dependency_result["shadow_candidates"] == []
    assert dependency_result["shadow_rejections"][0]["reason"] == "dependencies_incomplete"
    design_result = by_task[design["id"]]
    assert design_result["task_rejection"] is None
    assert {candidate["agent_id"] for candidate in design_result["shadow_candidates"]} == {
        "codex-osaka",
    }


def test_shadow_counts_pending_dot_dispatch_against_agent_concurrency(dot_app):
    with TestClient(dot_app):
        engine = dot_app.state.engine
        engine.grant_dot_project("agent-todo", True)
        engine.dot.subscribe(
            "dot", "dot", "agent-todo", "task.assigned",
            iso(now_dt() + timedelta(hours=1)),
        )
        assigned = engine.create_task(TaskCreate(
            title="reserved Dot slot", repo="agent-todo", workflow_type=WorkflowType.RESEARCH,
            stage_overrides={"research": {"executor": "dot", "required_capabilities": ["dot"]}},
        ))
        waiting = engine.create_task(TaskCreate(
            title="wait for Dot slot", repo="agent-todo", workflow_type=WorkflowType.RESEARCH,
            stage_overrides={"research": {"executor": "dot", "required_capabilities": ["dot"]}},
        ))
        assert engine.prepare_dot_dispatches() == 1

        report = engine.agent_shadow_report()
        by_task = {task["task_id"]: task for task in report["tasks"]}
        assert by_task[assigned["id"]]["shadow_candidates"][0]["agent_id"] == "dot"
        waiting_result = by_task[waiting["id"]]
        assert waiting_result["legacy_candidates"] == []
        assert waiting_result["shadow_candidates"] == []
        assert waiting_result["shadow_rejections"][0]["reason"] == "no_capacity"
        assert waiting_result["shadow_rejections"][0]["reserved_dispatches"] == 1
        assigned_result = by_task[assigned["id"]]
        assert assigned_result["legacy_signals"]["dispatchability"]["state"] == "already_dispatched"
        assert assigned_result["legacy_signals"]["claimability"]["state"] == "claimable"


def test_registry_switches_restore_legacy_attempt_shape_and_hide_shadow_report(settings):
    settings.agent_registry_enabled = False
    settings.agent_shadow_enabled = False
    app = create_app(settings)
    with TestClient(app) as client:
        engine = app.state.engine
        _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 5)
        task = engine.create_task(TaskCreate(title="registry disabled", repo="agent-todo"))
        claimed = engine.claim("osaka-a1-01", ["codex", "linux", "server-ops"])
        assert claimed["id"] == task["id"]
        assert "agent_id" not in claimed["stage_history"][-1]
        response = client.get("/api/admin/agent-shadow-report", headers={"Authorization": "Bearer adm"})
        assert response.status_code == 404
    app.state.db.close()
