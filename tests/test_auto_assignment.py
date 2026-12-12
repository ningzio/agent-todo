import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from server.config import Settings
from server.db import Database
from server.engine import TaskEngine
from server.main import create_app
from shared.models import TaskCreate, WorkerHeartbeatRequest, WorkflowType


def _heartbeat(engine, worker_id, capabilities, max_concurrency, executor_concurrency=None):
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id=worker_id,
        capabilities=capabilities,
        max_concurrency=max_concurrency,
        executor_concurrency=executor_concurrency or {},
    ))


def _enable_project(engine, project_id="agent-todo"):
    return engine.db.auto_assignment.set_project_enabled(project_id, True)


def test_project_auto_assignment_is_disabled_by_default(settings):
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            response = client.get(
                "/api/admin/auto-assignment/projects/agent-todo",
                headers={"Authorization": "Bearer adm"},
            )

        assert response.status_code == 200
        assert response.json()["enabled"] is False
    finally:
        app.state.db.close()


def test_default_off_keeps_legacy_claim_path_unchanged(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 2)
    task = engine.create_task(TaskCreate(title="legacy route", repo="agent-todo"))

    result = engine.auto_assign_queued()
    claimed = engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )

    assert result["enabled_projects"] == []
    assert claimed["id"] == task["id"]
    assert stack.db.auto_assignment.get_assignment(task["id"], "execute") is None
    assert stack.db.auto_assignment.list_events(project_id="agent-todo") == []


def test_project_config_changes_are_queryable_and_audited(settings):
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            headers = {"Authorization": "Bearer adm"}
            initial = client.get(
                "/api/admin/auto-assignment/projects/agent-todo", headers=headers,
            )
            enabled = client.put(
                "/api/admin/auto-assignment/projects/agent-todo",
                headers=headers,
                json={"enabled": True},
            )
            repeated = client.put(
                "/api/admin/auto-assignment/projects/agent-todo",
                headers=headers,
                json={"enabled": True},
            )
            listing = client.get("/api/admin/auto-assignment/projects", headers=headers)
            events = client.get(
                "/api/admin/auto-assignment/events?project_id=agent-todo", headers=headers,
            )

        assert initial.status_code == 200
        assert initial.json()["enabled"] is False
        assert enabled.json()["changed"] is True
        assert repeated.json()["changed"] is False
        assert listing.json()["projects"][0]["project_id"] == "agent-todo"
        assert listing.json()["projects"][0]["enabled"] is True
        assert [event["event_type"] for event in events.json()["events"]] == [
            "project_config_changed",
        ]
        assert events.json()["events"][0]["payload"]["enabled"] is True
    finally:
        app.state.db.close()


def test_admin_events_expose_refusal_reason_and_per_candidate_details(settings):
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            headers = {"Authorization": "Bearer adm"}
            client.put(
                "/api/admin/auto-assignment/projects/agent-todo",
                headers=headers,
                json={"enabled": True},
            )
            task = app.state.engine.create_task(TaskCreate(
                title="query refusal diagnostics", repo="agent-todo",
            ))
            app.state.engine.auto_assign_queued()
            response = client.get(
                f"/api/admin/auto-assignment/events?task_id={task['id']}", headers=headers,
            )

        assert response.status_code == 200
        decision = next(event for event in response.json()["events"]
                        if event["event_type"] == "auto_assignment_refused")
        assert decision["payload"]["reason"] == "all_candidates_offline_or_deferred"
        assert decision["payload"]["policy_version"] == "agent_auto_assignment_v1"
        assert any(candidate.get("reason") == "offline"
                   for candidate in decision["payload"]["candidates"])
    finally:
        app.state.db.close()


def test_assignment_reserves_one_legacy_worker_and_claims_with_old_contract(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 2)
    _heartbeat(engine, "mac-local", ["codex", "macos", "local-dev"], 2)
    _enable_project(engine)
    task = engine.create_task(TaskCreate(
        title="old Mac claim shape", repo="agent-todo",
        stage_overrides={"execute": {"required_capabilities": []}},
    ))

    result = engine.auto_assign_queued()
    assignment = stack.db.auto_assignment.get_assignment(task["id"], "execute")
    other_worker = engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )
    mac_claim = engine.claim(
        "mac-local", ["codex", "macos", "local-dev"], available_executors=["codex"],
    )

    assert result["assigned"] == 1
    assert assignment["worker_id"] == "mac-local"
    assert other_worker is None
    assert mac_claim["id"] == task["id"]
    assert stack.db.auto_assignment.get_assignment(task["id"], "execute")["status"] == "claimed"
    assert mac_claim["stage_history"][-1]["agent_id"] == "codex-mac"
    assert mac_claim["stage_history"][-1]["agent_instance_id"] == "instance:codex-mac:mac-local"


def test_legacy_worker_claim_endpoint_needs_no_new_assignment_fields(settings):
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            worker_headers = {"Authorization": "Bearer work-tok"}
            admin_headers = {"Authorization": "Bearer adm"}
            heartbeat = client.post(
                "/api/workers/heartbeat",
                headers=worker_headers,
                json={
                    "worker_id": "mac-local",
                    "capabilities": ["codex", "macos", "local-dev"],
                    "max_concurrency": 2,
                },
            )
            assert heartbeat.status_code == 200
            client.put(
                "/api/admin/auto-assignment/projects/agent-todo",
                headers=admin_headers,
                json={"enabled": True},
            )
            task = app.state.engine.create_task(TaskCreate(
                title="legacy endpoint assignment", repo="agent-todo",
                stage_overrides={"execute": {"required_capabilities": []}},
            ))
            app.state.engine.auto_assign_queued()

            response = client.post(
                "/api/workers/claim",
                headers=worker_headers,
                json={
                    "worker_id": "mac-local",
                    "capabilities": ["codex", "macos", "local-dev"],
                    "available_executors": ["codex"],
                },
            )

        assert response.status_code == 200
        assert response.json()["task"]["id"] == task["id"]
        assert response.json()["task"]["stage_history"][-1]["agent_id"] == "codex-mac"
    finally:
        app.state.db.close()


def test_pin_only_restricts_auto_assignment_candidates(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 2)
    _heartbeat(engine, "mac-local", ["codex", "macos", "local-dev"], 2)
    _enable_project(engine)
    task = engine.create_task(TaskCreate(
        title="pinned assignment", repo="agent-todo",
        stage_overrides={"execute": {
            "required_capabilities": [],
            "pinned_agent_id": "codex-mac",
        }},
    ))

    engine.auto_assign_queued()
    assignment = stack.db.auto_assignment.get_assignment(task["id"], "execute")

    assert assignment["agent_id"] == "codex-mac"
    assert any(candidate.get("agent_id") == "codex-osaka"
               and candidate.get("reason") == "pin_mismatch"
               for candidate in assignment["candidates"])


def test_permission_capability_offline_and_capacity_refusals_are_audited(stack):
    engine = stack.engine
    _enable_project(engine)

    permission_task = engine.create_task(TaskCreate(
        title="missing grant permission", repo="agent-todo",
    ))
    with sqlite3.connect(stack.settings.db_path) as connection:
        connection.execute(
            "UPDATE project_agent_grants SET permissions_json=? WHERE project_id=? "
            "AND agent_id IN ('codex-osaka', 'codex-mac')",
            (json.dumps([]), "agent-todo"),
        )
    engine.auto_assign_queued()
    permission_assignment = stack.db.auto_assignment.get_assignment(permission_task["id"], "execute")
    assert permission_assignment["status"] == "refused"
    assert permission_assignment["decision_reason"] == "missing_permissions"
    assert any(candidate["reason"] == "missing_permissions"
               for candidate in permission_assignment["candidates"])

    agents = {agent["id"]: agent for agent in stack.db.agent_registry.snapshot()["agents"]}
    with sqlite3.connect(stack.settings.db_path) as connection:
        for agent_id in ("codex-osaka", "codex-mac"):
            connection.execute(
                "UPDATE project_agent_grants SET permissions_json=? WHERE project_id=? AND agent_id=?",
                (json.dumps(agents[agent_id]["permissions"]), "agent-todo", agent_id),
            )

    capability_task = engine.create_task(TaskCreate(
        title="missing declared capability", repo="agent-todo",
        stage_overrides={"execute": {"required_capabilities": ["safety-check"]}},
    ))
    engine.auto_assign_queued()
    capability_assignment = stack.db.auto_assignment.get_assignment(capability_task["id"], "execute")
    assert capability_assignment["decision_reason"] == "missing_capabilities"
    assert any(candidate["reason"] == "missing_capabilities"
               for candidate in capability_assignment["candidates"])

    _enable_project(engine, "rss-pipeline")
    offline_task = engine.create_task(TaskCreate(
        title="all workers offline", repo="rss-pipeline",
    ))
    engine.auto_assign_queued()
    offline_assignment = stack.db.auto_assignment.get_assignment(offline_task["id"], "execute")
    assert offline_assignment["decision_reason"] == "all_candidates_offline_or_deferred"
    assert any(candidate["reason"] == "offline" for candidate in offline_assignment["candidates"])


def test_reserved_capacity_refusal_remains_queued_with_candidate_reason(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 1)
    _enable_project(engine)
    first = engine.create_task(TaskCreate(title="first slot", repo="agent-todo"))
    second = engine.create_task(TaskCreate(title="second waits", repo="agent-todo"))

    result = engine.auto_assign_queued()
    first_state = stack.db.get_task(first["id"])
    second_state = stack.db.get_task(second["id"])
    second_assignment = stack.db.auto_assignment.get_assignment(second["id"], "execute")

    assert result["assigned"] == 1
    assert result["refused"] == 1
    assert first_state["status"] == second_state["status"] == "queued"
    assert first_state["locked_by_worker_id"] is None
    assert second_assignment["decision_reason"] == "capacity_full"
    assert any(candidate.get("reason") == "no_capacity"
               for candidate in second_assignment["candidates"])


def test_paused_agy_is_never_assigned_and_sensitive_nodes_only_select_human(stack):
    engine = stack.engine
    _heartbeat(engine, "mac-local", ["antigravity", "codex", "macos"], 2)
    _enable_project(engine)
    agy_task = engine.create_task(TaskCreate(
        title="paused agy candidate", repo="agent-todo",
        stage_overrides={"execute": {
            "executor": "antigravity", "required_capabilities": ["macos"],
        }},
    ))
    sensitive_tasks = [
        engine.create_task(TaskCreate(
            title=f"sensitive human assignment {permission}", repo="agent-todo",
            stage_overrides={"execute": {"required_permissions": [permission]}},
        ))
        for permission in ("pr.merge", "deploy")
    ]

    engine.auto_assign_queued()
    agy_assignment = stack.db.auto_assignment.get_assignment(agy_task["id"], "execute")
    sensitive_assignments = [
        stack.db.auto_assignment.get_assignment(task["id"], "execute")
        for task in sensitive_tasks
    ]
    unsafe_claim = engine.claim(
        "mac-local", ["antigravity", "codex", "macos"],
        available_executors=["antigravity", "codex"],
    )

    assert agy_assignment["status"] == "refused"
    assert agy_assignment["decision_reason"] == "all_candidates_paused"
    assert all(candidate.get("agent_id") != "agy" or candidate.get("reason") == "agent_paused"
               for candidate in agy_assignment["candidates"])
    assert all(assignment["status"] == "assigned_human" for assignment in sensitive_assignments)
    assert all(assignment["agent_id"] == "human-ning" for assignment in sensitive_assignments)
    assert all(assignment["executor"] == "human" for assignment in sensitive_assignments)
    assert unsafe_claim is None


def test_dot_nodes_are_recorded_but_keep_the_existing_dispatch_path(settings):
    dot_settings = Settings(
        **{**settings.model_dump(), "dot_enabled": True, "dot_mcp_token": "dot-tok"},
        _env_file=None,
    )
    app = create_app(dot_settings)
    try:
        with TestClient(app):
            engine = app.state.engine
            _enable_project(engine)
            task = engine.create_task(TaskCreate(
                title="Dot stays on push route", repo="agent-todo",
                workflow_type=WorkflowType.RESEARCH,
                stage_overrides={"research": {"executor": "dot", "required_capabilities": ["dot"]}},
            ))
            before = engine.dot.rows("SELECT * FROM dot_dispatches")

            result = engine.auto_assign_queued()

            after = engine.dot.rows("SELECT * FROM dot_dispatches")
            assignment = app.state.db.auto_assignment.get_assignment(task["id"], "research")
            assert result["refused"] == 1
            assert assignment["decision_reason"] == "dot_dispatch_path_out_of_scope"
            assert before == after
            assert engine.prepare_dot_dispatches() == 0
    finally:
        app.state.db.close()


def test_shadow_report_compares_enabled_project_assignment_to_shadow_candidate(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 2)
    _enable_project(engine)
    task = engine.create_task(TaskCreate(title="shadow parity", repo="agent-todo"))
    engine.auto_assign_queued()

    report = engine.agent_shadow_report()
    comparison = next(item for item in report["tasks"] if item["task_id"] == task["id"])

    assert report["mode"] == "actual_vs_shadow"
    assert report["report_version"] == 4
    assert comparison["auto_assignment"]["status"] == "assigned"
    assert comparison["actual_vs_shadow"]["consistent"] is True
    assert report["auto_assignment_consistency"]["mismatched_task_ids"] == []


def test_disabling_project_revokes_unclaimed_reservations_and_preserves_running_work(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 3)
    _heartbeat(engine, "mac-local", ["codex", "macos", "local-dev"], 3)
    _enable_project(engine)
    queued = engine.create_task(TaskCreate(
        title="unclaimed reservation", repo="agent-todo",
        stage_overrides={"execute": {"required_capabilities": []}},
    ))
    running = engine.create_task(TaskCreate(
        title="claimed before rollback", repo="agent-todo",
    ))
    engine.auto_assign_queued()
    running_assignment = stack.db.auto_assignment.get_assignment(running["id"], "execute")
    running_task = engine.claim(
        running_assignment["worker_id"],
        ["codex", "linux", "server-ops"] if running_assignment["worker_id"] == "osaka-a1-01"
        else ["codex", "macos", "local-dev"],
        available_executors=["codex"],
    )
    assert running_task["id"] == running["id"]

    stack.db.auto_assignment.set_project_enabled("agent-todo", False)
    queued_assignment = stack.db.auto_assignment.get_assignment(queued["id"], "execute")
    legacy_claim = engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )
    after = stack.db.get_task(running["id"])

    assert queued_assignment["status"] == "revoked"
    assert legacy_claim["id"] == queued["id"]
    assert after["status"] == "running"
    assert after["locked_by_worker_id"] == running_assignment["worker_id"]
    assert stack.db.auto_assignment.get_assignment(running["id"], "execute")["status"] == "claimed"


def test_parallel_assignment_dispatchers_create_one_lease(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 2)
    _enable_project(engine)
    task = engine.create_task(TaskCreate(title="single reservation", repo="agent-todo"))
    second_db = Database(stack.settings.db_path)
    second_engine = TaskEngine(second_db, stack.settings, stack.notifier)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda candidate: candidate.auto_assign_queued(), [engine, second_engine]))

        assignments = stack.db.auto_assignment.list_assignments(project_id="agent-todo")
        task_assignments = [row for row in assignments if row["task_id"] == task["id"]]
        assigned_events = [event for event in stack.db.auto_assignment.list_events(task_id=task["id"])
                           if event["event_type"] == "auto_assignment_assigned"]
        assert sum(result["assigned"] for result in results) == 1
        assert len(task_assignments) == 1
        assert len(assigned_events) == 1
        assert task_assignments[0]["status"] == "assigned"
        assert task_assignments[0]["claim_token"]
    finally:
        second_db.close()


def test_assignment_reservations_consume_capacity_on_legacy_project_claims(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 1)
    _enable_project(engine)
    assigned = engine.create_task(TaskCreate(
        title="reserved gray slot", repo="agent-todo", priority="P1",
    ))
    legacy = engine.create_task(TaskCreate(
        title="legacy higher priority", repo="rss-pipeline", priority="P0",
    ))
    engine.auto_assign_queued()
    assignment = stack.db.auto_assignment.get_assignment(assigned["id"], "execute")

    claimed = engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )

    assert assignment["status"] == "assigned"
    assert claimed["id"] == assigned["id"]
    assert stack.db.get_task(legacy["id"])["status"] == "queued"


def test_expired_assignment_lease_is_reassigned_and_cannot_be_claimed_stale(stack):
    engine = stack.engine
    _heartbeat(engine, "osaka-a1-01", ["codex", "linux", "server-ops"], 2)
    _enable_project(engine)
    task = engine.create_task(TaskCreate(title="reclaim expired reservation", repo="agent-todo"))
    engine.auto_assign_queued()
    previous = stack.db.auto_assignment.get_assignment(task["id"], "execute")
    with sqlite3.connect(stack.settings.db_path) as connection:
        connection.execute(
            "UPDATE task_auto_assignments SET lease_expires_at=? WHERE task_id=? AND stage=?",
            ("2000-01-01T00:00:00+00:00", task["id"], "execute"),
        )

    stale_claim = engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"], available_executors=["codex"],
    )
    engine.auto_assign_queued()
    current = stack.db.auto_assignment.get_assignment(task["id"], "execute")
    event_types = [event["event_type"] for event in stack.db.auto_assignment.list_events(task_id=task["id"])]

    assert stale_claim is None
    assert current["status"] == "assigned"
    assert current["claim_token"] != previous["claim_token"]
    assert "auto_assignment_lease_expired" in event_types
    assert event_types.count("auto_assignment_assigned") == 2
