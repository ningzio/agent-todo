from __future__ import annotations

import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import pytest

from server.db import Database, iso, now_iso
from server.engine import EngineError, TaskEngine
from server.notifier.console import ConsoleEmailProvider
from server.notifier.dispatcher import NotificationDispatcher
from shared.models import TaskCreate, WorkerFinalizeRequest, WorkerHeartbeatRequest
from shared.requirement_graph import canonical_json, manifest_digest


_PERMISSIONS = ["code.read", "task.claim", "task.submit"]
_CAPABILITIES = ["server-ops"]


def _new_task(stack, *, max_retries: int = 2):
    task = stack.engine.create_task(TaskCreate(
        title="graph scheduler test", repo="agent-todo", max_retries=max_retries,
    ))
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01",
        name="Osaka Codex",
        capabilities=["codex", "linux", "server-ops"],
        max_concurrency=5,
    ))
    return task


def _insert_requirement(
    db, task_id: str, requirement_id: str, *, status: str = "sealed",
    depth: int = 0, parent_requirement_id: str | None = None,
    parent_node_id: str | None = None, permission_ceiling: list[str] | None = None,
):
    manifest = {"task_id": task_id, "requirement_id": requirement_id}
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements(requirement_id,task_id,parent_requirement_id,parent_node_id,"
            "depth,manifest_json,manifest_sha256,status,permission_ceiling_snapshot_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (requirement_id, task_id, parent_requirement_id, parent_node_id, depth,
             canonical_json(manifest), manifest_digest(manifest), status,
             canonical_json(permission_ceiling or []), now_iso()),
        )


def _insert_node(
    db, task_id: str, requirement_id: str, node_id: str, *, key: str,
    dependencies: tuple[str, ...] = (), can_expand: bool = False,
    require_verdict: bool = False, on_reject: str | None = None,
    max_reject_rounds: int = 2, permission_mode: str = "readonly",
    require_code_delivery: bool = False,
    permissions: list[str] | None = None,
    capabilities: list[str] | None = None,
):
    if permissions is None:
        permissions = [*_PERMISSIONS]
        if permission_mode == "workspace-write":
            permissions.append("code.write")
    else:
        permissions = list(permissions)
    capabilities = list(_CAPABILITIES if capabilities is None else capabilities)
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO nodes(node_id,task_id,requirement_id,node_key,kind,execution_mode,status,"
            "can_expand,permission_mode,required_permissions_json,required_capabilities_json,"
            "session_permissions_max_json,require_code_delivery,require_verdict,required_gate,on_reject,"
            "max_reject_rounds,legacy_stage_config_json) "
            "VALUES (?,?,?,?, 'agent','auto','pending',?,?,?,?,?,?,?,?,?,?,'{}')",
            (node_id, task_id, requirement_id, key, int(can_expand), permission_mode,
             canonical_json(permissions), canonical_json(capabilities), canonical_json(permissions),
             int(require_code_delivery), int(require_verdict), int(require_verdict),
             on_reject, max_reject_rounds),
        )
        for dependency in dependencies:
            conn.execute(
                "INSERT INTO node_dependencies(requirement_id,node_id,depends_on_node_id,created_at) "
                "VALUES (?,?,?,?)", (requirement_id, node_id, dependency, now_iso()),
            )


def _activate(engine, task, root_id: str):
    return engine.activate_requirement_graph(
        task["id"], root_id,
        expected_status_revision=task["status_revision"],
        expected_plan_sha256=engine._graph_plan_sha256(task),
    )


def _root_graph(stack, *, max_retries: int = 2, nodes: list[dict] | None = None):
    task = _new_task(stack, max_retries=max_retries)
    root = f"req:{task['id']}"
    _insert_requirement(stack.db, task["id"], root)
    nodes = nodes or [{"id": f"node:{task['id']}:only", "key": "only"}]
    for spec in nodes:
        node_id = spec.get("id") or f"node:{task['id']}:{spec['key']}"
        _insert_node(
            stack.db, task["id"], root, node_id, key=spec["key"],
            dependencies=tuple(spec.get("dependencies", ())),
            can_expand=spec.get("can_expand", False),
            require_verdict=spec.get("require_verdict", False),
            require_code_delivery=spec.get("require_code_delivery", False),
            on_reject=spec.get("on_reject") or (node_id if spec.get("on_reject") == "" else None),
            max_reject_rounds=spec.get("max_reject_rounds", 2),
            permission_mode=spec.get("permission_mode", "readonly"),
            permissions=spec.get("permissions"),
            capabilities=spec.get("capabilities"),
        )
    _activate(stack.engine, task, root)
    return task, root


def test_ready_claim_and_real_concurrent_double_claim_is_serialized(stack):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    first, second, parallel = (f"node:{task['id']}:{name}" for name in ("first", "second", "parallel"))
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(stack.db, task["id"], root, first, key="first")
    _insert_node(stack.db, task["id"], root, second, key="second", dependencies=(first,))
    _insert_node(stack.db, task["id"], root, parallel, key="parallel")

    assert _activate(stack.engine, task, root)["root_requirement_id"] == root
    assert {node["node_id"] for node in stack.engine.list_ready_requirement_nodes(task["id"])} == {
        first, parallel,
    }
    assert stack.engine.claim("osaka-a1-01", ["codex", "server-ops"]) is None
    with pytest.raises(EngineError, match="owned by the Requirement graph"):
        stack.engine.submit_stage_result(task["id"], "legacy submit")
    finalized = stack.engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="osaka-a1-01", exit_code=1, summary="late legacy fallback",
    ))
    assert finalized["status"] == "queued"
    candidates = stack.engine.graph_authorized_candidates(task["id"], first)
    assert candidates == [{
        "worker_id": "osaka-a1-01", "executor": "codex", "agent_id": "codex-osaka",
        "agent_instance_id": "instance:codex-osaka:osaka-a1-01",
        "permissions": _PERMISSIONS,
        "capabilities": ["codex", "linux", "server-ops"],
    }]
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE nodes SET legacy_stage_config_json=? WHERE node_id=?",
            (canonical_json({"default_executor": "codex", "pinned_agent_id": "codex-mac"}), first),
        )
    assert stack.engine.graph_authorized_candidates(task["id"], first) == []
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE nodes SET legacy_stage_config_json=? WHERE node_id=?",
            (canonical_json({"default_executor": "codex"}), first),
        )

    other_db = Database(stack.settings.db_path)
    other_engine = TaskEngine(
        other_db, stack.settings,
        NotificationDispatcher(other_db, stack.settings, ConsoleEmailProvider()),
    )
    try:
        def claim_with(engine):
            try:
                return engine.claim_requirement_graph_node(
                    task["id"], first, "osaka-a1-01", executor="codex",
                )
            except EngineError as exc:
                return exc

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(claim_with, [stack.engine, other_engine]))
        claims = [item for item in outcomes if isinstance(item, dict)]
        denials = [item for item in outcomes if isinstance(item, EngineError)]
        assert len(claims) == 1 and len(denials) == 1
        assert claims[0]["lease_seconds"] == 90
        assert claims[0]["fence"] == 1
        assert stack.db.query_one(
            "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=? AND outcome='running'",
            (first,),
        )["n"] == 1
        with pytest.raises(EngineError, match="not ready"):
            stack.engine.claim_requirement_graph_node(task["id"], first, "osaka-a1-01")
        stack.engine.finish_requirement_graph_node(
            task["id"], first, claims[0]["attempt_id"], claims[0]["fence"],
            "osaka-a1-01", "first complete",
        )
        assert {node["node_id"] for node in stack.engine.list_ready_requirement_nodes(task["id"])} == {
            second, parallel,
        }
    finally:
        other_db.close()


def test_graph_allows_readonly_parallelism_and_serializes_repo_target_writers(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "writer-one", "permission_mode": "workspace-write"},
        {"key": "readonly", "permission_mode": "readonly"},
        {"key": "writer-two", "permission_mode": "workspace-write"},
    ])
    writer = stack.engine.claim_requirement_graph_node(
        task["id"], f"node:{task['id']}:writer-one", "osaka-a1-01",
    )
    readonly = stack.engine.claim_requirement_graph_node(
        task["id"], f"node:{task['id']}:readonly", "osaka-a1-01",
    )
    assert writer["attempt_id"] != readonly["attempt_id"]
    with pytest.raises(EngineError, match="repo_write_locked"):
        stack.engine.claim_requirement_graph_node(
            task["id"], f"node:{task['id']}:writer-two", "osaka-a1-01",
        )

    same_target, _ = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write"},
    ])
    with pytest.raises(EngineError, match="repo_write_locked"):
        stack.engine.claim_requirement_graph_node(
            same_target["id"], f"node:{same_target['id']}:writer", "osaka-a1-01",
        )

    other_target = stack.engine.create_task(TaskCreate(
        title="other graph target", repo="agent-todo", base_branch="release",
    ))
    other_root = f"req:{other_target['id']}"
    _insert_requirement(stack.db, other_target["id"], other_root)
    _insert_node(
        stack.db, other_target["id"], other_root, f"node:{other_target['id']}:writer",
        key="writer", permission_mode="workspace-write",
    )
    _activate(stack.engine, other_target, other_root)
    different_target = stack.engine.claim_requirement_graph_node(
        other_target["id"], f"node:{other_target['id']}:writer", "osaka-a1-01",
    )
    assert different_target["attempt_id"]


def test_require_code_delivery_success_waits_for_delivery_proof(stack):
    task, _ = _root_graph(stack, nodes=[{
        "key": "deliver", "permission_mode": "workspace-write",
        "require_code_delivery": True,
    }])
    node_id = f"node:{task['id']}:deliver"
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")

    result = stack.engine.report_requirement_graph_node_result(
        task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01",
        exit_code=0, summary="worker completed without delivery proof",
    )

    assert result["node_status"] == "in_review"
    assert stack.engine.list_ready_requirement_nodes(task["id"]) == []
    assert stack.db.get_task(task["id"])["status"] == "in_review"
    attempt = stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],),
    )
    assert attempt["outcome"] == "completed"


def test_result_stores_adapter_session_ref_only_with_fenced_completion(stack):
    task, _ = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    attempt = stack.db.query_one(
        "SELECT session_ref_json FROM attempt_history WHERE attempt_id=?",
        (claim["attempt_id"],),
    )
    forged_ref = json.loads(attempt["session_ref_json"])
    forged_ref["worker_id"] = "different-worker"
    forged_ref["execution_session_ref"] = {"executor": "codex", "thread_id": "forged"}

    with pytest.raises(sqlite3.IntegrityError, match="only permits lease renewal"):
        with stack.db.transaction() as conn:
            conn.execute(
                "UPDATE attempt_history SET outcome='failed',finished_at=?,session_ref_json=? "
                "WHERE attempt_id=?",
                (now_iso(), canonical_json(forged_ref), claim["attempt_id"]),
            )

    result = stack.engine.report_requirement_graph_node_result(
        task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01",
        exit_code=0, summary="completed with a Codex session reference",
        session_ref={"executor": "codex", "thread_id": "codex-thread"},
    )
    assert result["ok"] is True
    stored = json.loads(stack.db.query_one(
        "SELECT session_ref_json FROM attempt_history WHERE attempt_id=?",
        (claim["attempt_id"],),
    )["session_ref_json"])
    assert stored["worker_id"] == "osaka-a1-01"
    assert stored["execution_session_ref"] == {
        "executor": "codex", "thread_id": "codex-thread",
    }


def test_failure_retry_expiry_and_attempt_fence_preserve_history(stack):
    task, root = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    first = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    renewed = stack.engine.renew_requirement_graph_lease(
        task["id"], node_id, first["attempt_id"], first["fence"], "osaka-a1-01",
    )
    assert renewed["ok"] is True
    assert renewed["lease_seconds"] == 90
    assert renewed["lease_expires_at"] > first["lease_expires_at"]
    failed = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, first["attempt_id"], first["fence"],
        "osaka-a1-01", "transient failure", outcome="failed",
    )
    assert failed["node_status"] == "ready"
    second = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    assert second["fence"] == 2
    with pytest.raises(EngineError, match="stale"):
        stack.engine.finish_requirement_graph_node(
            task["id"], node_id, first["attempt_id"], first["fence"],
            "osaka-a1-01", "late result",
        )

    expires_at = datetime.fromisoformat(second["lease_expires_at"])
    assert stack.engine.reclaim_expired_requirement_graph_leases(
        as_of=expires_at + timedelta(seconds=1),
    ) == 1
    rows = stack.db.query_all(
        "SELECT ordinal,outcome,previous_attempt_id FROM attempt_history WHERE node_id=? ORDER BY ordinal",
        (node_id,),
    )
    assert [(row["ordinal"], row["outcome"]) for row in rows] == [
        (1, "failed"), (2, "lease_expired"),
    ]
    assert rows[1]["previous_attempt_id"] == first["attempt_id"]
    third = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    assert third["fence"] == 3
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (node_id,),
    )["n"] == 3
    exhausted = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, third["attempt_id"], third["fence"],
        "osaka-a1-01", "retry budget exhausted", outcome="failed",
    )
    assert exhausted["node_status"] == "failed"
    assert stack.db.get_task(task["id"])["status"] == "failed"


@pytest.mark.parametrize("route", [
    {"only": {"pinned_agent_id": "codex-mac"}},
    {"only": {"executor": "antigravity"}},
])
def test_stage_routes_constrain_graph_authorized_candidates(stack, route):
    task = _new_task(stack)
    task = stack.db.update_task(task["id"], stage_routes=route)
    root = f"req:{task['id']}"
    node_id = f"node:{task['id']}:only"
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(stack.db, task["id"], root, node_id, key="only")
    _activate(stack.engine, task, root)

    # The live worker is codex-osaka. A frozen pin to codex-mac or an executor
    # override to antigravity must not be silently bypassed by graph claiming.
    assert stack.engine.graph_authorized_candidates(
        task["id"], node_id, executor="codex",
    ) == []


def test_null_route_capabilities_preserve_node_capability_requirements(stack):
    task = _new_task(stack)
    task = stack.db.update_task(
        task["id"], stage_routes={"only": {"required_capabilities": None}},
    )
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01",
        name="Osaka Codex",
        capabilities=["codex", "linux"],
        max_concurrency=5,
    ))
    root = f"req:{task['id']}"
    node_id = f"node:{task['id']}:only"
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(stack.db, task["id"], root, node_id, key="only")
    _activate(stack.engine, task, root)

    assert stack.engine.graph_authorized_candidates(task["id"], node_id) == []


def test_readonly_graph_claim_does_not_grant_write_or_push_permissions(stack):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    node_id = f"node:{task['id']}:readonly"
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(stack.db, task["id"], root, node_id, key="readonly")
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE nodes SET session_permissions_max_json=? WHERE node_id=?",
            (canonical_json([*_PERMISSIONS, "code.write", "code.push"]), node_id),
        )
    _activate(stack.engine, task, root)

    candidates = stack.engine.graph_authorized_candidates(task["id"], node_id)
    assert candidates[0]["permissions"] == _PERMISSIONS
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    assert claim["permission_mode"] == "readonly"
    assert claim["permissions"] == _PERMISSIONS


def test_graph_activation_requires_matching_task_revision_and_plan_digest(stack):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    node = f"node:{task['id']}:only"
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(stack.db, task["id"], root, node, key="only")
    with pytest.raises(EngineError, match="status changed"):
        stack.engine.activate_requirement_graph(
            task["id"], root,
            expected_status_revision=task["status_revision"] + 1,
            expected_plan_sha256=stack.engine._graph_plan_sha256(task),
        )
    with pytest.raises(EngineError, match="plan changed"):
        stack.engine.activate_requirement_graph(
            task["id"], root,
            expected_status_revision=task["status_revision"],
            expected_plan_sha256="0" * 64,
        )
    assert stack.db.query_one(
        "SELECT 1 FROM requirement_graph_runtime WHERE task_id=?", (task["id"],)
    ) is None
    _activate(stack.engine, task, root)


def test_revoked_project_permission_fences_active_attempt(stack):
    write_permissions = [*sorted(_PERMISSIONS), "code.write"]
    task, _ = _root_graph(stack, nodes=[{
        "id": "", "key": "write", "permission_mode": "workspace-write",
        "permissions": write_permissions,
    }])
    node_id = f"node:{task['id']}:write"
    # The helper's empty explicit ID is replaced here before graph activation in a normal plan.
    # Rebuild this test's node ID through its stable key after activation.
    node_id = stack.db.query_one(
        "SELECT node_id FROM nodes WHERE task_id=? AND requirement_id LIKE 'req:%'", (task["id"],)
    )["node_id"]
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE project_agent_grants SET permissions_json='[]' "
            "WHERE project_id='agent-todo' AND agent_id='codex-osaka'",
        )
    assert stack.engine.graph_authorized_candidates(task["id"], node_id) == []
    result = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, claim["attempt_id"], claim["fence"],
        "osaka-a1-01", "permission was withdrawn",
    )
    assert result == {"ok": False, "reason": "authorization_revoked", "attempt_id": claim["attempt_id"]}
    attempt = stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],)
    )
    assert attempt["outcome"] == "revoked"
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (node_id,))["status"] == "ready"


def test_rejection_rework_is_local_bounded_and_notification_is_deduplicated(stack):
    task, _ = _root_graph(stack, nodes=[{
        "id": "", "key": "review", "require_verdict": True,
        "on_reject": "", "max_reject_rounds": 2,
    }])
    node_id = stack.db.query_one(
        "SELECT node_id FROM nodes WHERE task_id=?", (task["id"],)
    )["node_id"]
    initial = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    with pytest.raises(EngineError, match="explicit.*verdict"):
        stack.engine.finish_requirement_graph_node(
            task["id"], node_id, initial["attempt_id"], initial["fence"],
            "osaka-a1-01", "missing verdict",
        )
    # A missing verdict leaves the fenced attempt running so the caller can submit it correctly.
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (initial["attempt_id"],)
    )["outcome"] == "running"
    stack.engine.finish_requirement_graph_node(
        task["id"], node_id, initial["attempt_id"], initial["fence"],
        "osaka-a1-01", "rejected cycle 1", verdict="changes_requested",
    )
    for cycle in range(1, 3):
        claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
        result = stack.engine.finish_requirement_graph_node(
            task["id"], node_id, claim["attempt_id"], claim["fence"],
            "osaka-a1-01", f"rejected cycle {cycle + 1}", verdict="changes_requested",
        )
        expected = "ready" if cycle < 2 else "blocked"
        assert result["node_status"] == expected
    assert stack.db.get_task(task["id"])["status"] == "blocked"
    assert stack.db.get_task(task["id"])["needs_human"] is True
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE task_id=? AND depth=0", (task["id"],)
    )["status"] == "needs_review"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=? AND outcome='rejected'",
        (node_id,),
    )["n"] == 3
    outbox_before = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM notifications_outbox WHERE task_id=?", (task["id"],)
    )["n"]
    stack.engine.refresh_requirement_graph(task["id"])
    stack.engine.refresh_requirement_graph(task["id"])
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM notifications_outbox WHERE task_id=?", (task["id"],)
    )["n"] == outbox_before == 1


def test_child_requirement_waits_for_yield_then_wakes_parent_for_fresh_attempt(stack):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    parent_id = f"node:{task['id']}:expand"
    child_id = f"req:{task['id']}:child"
    child_node_id = f"node:{task['id']}:child:work"
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(stack.db, task["id"], root, parent_id, key="expand", can_expand=True)
    _insert_requirement(
        stack.db, task["id"], child_id, status="draft", depth=1,
        parent_requirement_id=root, parent_node_id=parent_id,
        permission_ceiling=_PERMISSIONS,
    )
    _insert_node(stack.db, task["id"], child_id, child_node_id, key="work")
    _activate(stack.engine, task, root)
    assert [item["node_id"] for item in stack.engine.list_ready_requirement_nodes(task["id"])] == [parent_id]

    parent_attempt = stack.engine.claim_requirement_graph_node(task["id"], parent_id, "osaka-a1-01")
    yielded = stack.engine.yield_requirement_graph_node_for_children(
        task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
        "osaka-a1-01", child_id, "child plan is ready",
    )
    assert yielded["ok"] is True
    assert [item["node_id"] for item in stack.engine.list_ready_requirement_nodes(task["id"])] == [child_node_id]
    child_attempt = stack.engine.claim_requirement_graph_node(task["id"], child_node_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        task["id"], child_node_id, child_attempt["attempt_id"], child_attempt["fence"],
        "osaka-a1-01", "child complete",
    )
    parent = stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (parent_id,))
    assert parent["status"] == "ready"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (child_id,)
    )["status"] == "succeeded"
    resumed = stack.engine.claim_requirement_graph_node(task["id"], parent_id, "osaka-a1-01")
    assert resumed["fence"] == 2
    stack.engine.finish_requirement_graph_node(
        task["id"], parent_id, resumed["attempt_id"], resumed["fence"],
        "osaka-a1-01", "parent resumed",
    )
    assert stack.db.get_task(task["id"])["status"] == "in_review"
    accepted = stack.engine.accept_requirement_graph(task["id"], "accepted", actor="admin")
    assert accepted["status"] == "done"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (root,),
    )["status"] == "succeeded"


def test_rework_route_deadlock_and_corrupt_cycle_fail_closed(stack):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    first = f"node:{task['id']}:review"
    target = f"node:{task['id']}:target"
    _insert_requirement(stack.db, task["id"], root)
    _insert_node(
        stack.db, task["id"], root, first, key="review", require_verdict=True,
        on_reject=target,
    )
    _insert_node(stack.db, task["id"], root, target, key="target", dependencies=(first,))
    _activate(stack.engine, task, root)
    claim = stack.engine.claim_requirement_graph_node(task["id"], first, "osaka-a1-01")
    result = stack.engine.finish_requirement_graph_node(
        task["id"], first, claim["attempt_id"], claim["fence"], "osaka-a1-01",
        "rejected with impossible downstream rework", verdict="changes_requested",
    )
    assert result["deadlock"] is True
    assert stack.db.get_task(task["id"])["status"] == "blocked"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_deadlock'", (task["id"],),
    )["n"] == 1

    corrupt = _new_task(stack)
    corrupt_root = f"req:{corrupt['id']}"
    a, b = f"node:{corrupt['id']}:a", f"node:{corrupt['id']}:b"
    _insert_requirement(stack.db, corrupt["id"], corrupt_root)
    _insert_node(stack.db, corrupt["id"], corrupt_root, a, key="a")
    _insert_node(stack.db, corrupt["id"], corrupt_root, b, key="b")
    with stack.db.transaction() as conn:
        conn.execute("DROP TRIGGER node_dependencies_reject_cycles_insert")
        conn.execute(
            "INSERT INTO node_dependencies(requirement_id,node_id,depends_on_node_id,created_at) "
            "VALUES (?,?,?,?)", (corrupt_root, a, b, now_iso()),
        )
        conn.execute(
            "INSERT INTO node_dependencies(requirement_id,node_id,depends_on_node_id,created_at) "
            "VALUES (?,?,?,?)", (corrupt_root, b, a, now_iso()),
        )
    with pytest.raises(EngineError, match="dependency cycle"):
        _activate(stack.engine, corrupt, corrupt_root)
    assert stack.db.query_one(
        "SELECT 1 FROM requirement_graph_runtime WHERE task_id=?", (corrupt["id"],)
    ) is None


def test_graph_clarification_holds_attempt_and_resumes_with_a_fresh_fence(stack):
    task, _ = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")

    with pytest.raises(EngineError) as missing_identity:
        stack.engine.request_clarification(task["id"], "Need a decision")
    assert missing_identity.value.code == "state_conflict"
    assert "node_id, attempt_id, and fence" in str(missing_identity.value)

    held = stack.engine.request_clarification(
        task["id"], "Which scope should the audit cover?",
        attempt_id=claim["attempt_id"], node_id=node_id, fence=claim["fence"],
    )
    assert held["status"] == "in_review"
    assert held["needs_human"] is True
    assert held["blocking_question"] == "Which scope should the audit cover?"
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],)
    )["outcome"] == "blocked"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,)
    )["status"] == "in_review"
    with pytest.raises(EngineError) as no_live_attempt:
        stack.engine.get_my_requirement_graph_node(
            task["id"], node_id, claim["attempt_id"], claim["fence"],
        )
    assert no_live_attempt.value.code == "stale_attempt"
    assert "scheduler policy decide whether to retry" in str(no_live_attempt.value)

    resumed = stack.engine.answer_clarification(task["id"], "Audit the listed docs and cite each finding.")
    assert resumed["status"] == "running"
    assert resumed["blocking_question"] is None
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,)
    )["status"] == "ready"
    next_claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    assert next_claim["attempt_id"] != claim["attempt_id"]
    assert next_claim["fence"] == claim["fence"] + 1


@pytest.mark.parametrize(("summary", "reason"), [
    ("", "empty_result"),
    (
        "无法开始审计：节点查询返回 stale_attempt。当前没有可交付的 findings。",
        "acceptance_unconfirmed",
    ),
    (
        "Reviewed the rollout docs.\nAgentTodo acceptance: satisfied\nMore findings were omitted.",
        "acceptance_unconfirmed",
    ),
])
def test_graph_completion_with_empty_or_unconfirmed_acceptance_is_held(stack, summary, reason):
    task, _ = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    acceptance = "Findings list with source citations and checked scope."
    with stack.db.transaction() as conn:
        conn.execute("UPDATE nodes SET acceptance=? WHERE node_id=?", (acceptance, node_id))
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")

    held = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01", summary,
    )
    assert held["ok"] is True
    assert held["completion_status"] == "needs_human_guidance"
    assert held["completion_reason"] == reason
    assert held["node_status"] == "in_review"
    assert held["root_status"] == "needs_review"
    assert held["task_status"] == "in_review"
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],)
    )["outcome"] == "blocked"
    stored_result = stack.db.query_one(
        "SELECT outcome,summary FROM result_summaries WHERE source_attempt_id=?",
        (claim["attempt_id"],),
    )
    assert stored_result["outcome"] == "blocked"
    assert stored_result["summary"] == summary
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE task_id=? AND depth=0", (task["id"],)
    )["status"] == "needs_review"
    assert stack.engine.finalize_requirement_graph_attempt(
        task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01",
    )["ok"] is True

    stack.engine.answer_clarification(task["id"], "Continue and provide evidence for each acceptance item.")
    retry = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    completed = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, retry["attempt_id"], retry["fence"], "osaka-a1-01",
        "Reviewed the documented rollout path and cited each relevant file and line.\n"
        "AgentTodo acceptance: satisfied",
    )
    assert completed["node_status"] == "succeeded"
    assert completed["root_status"] == "awaiting_acceptance"
