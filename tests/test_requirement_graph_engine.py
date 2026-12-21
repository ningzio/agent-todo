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
    manifest_fields: dict | None = None, template_key: str | None = None,
    template_revision: int | None = None,
):
    manifest = {"task_id": task_id, "requirement_id": requirement_id, **(manifest_fields or {})}
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements(requirement_id,task_id,parent_requirement_id,parent_node_id,"
            "depth,template_key,template_revision,manifest_json,manifest_sha256,status,"
            "permission_ceiling_snapshot_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (requirement_id, task_id, parent_requirement_id, parent_node_id, depth,
             template_key, template_revision, canonical_json(manifest), manifest_digest(manifest), status,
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
    instruction: str = "",
    acceptance: str = "",
    session_permissions: list[str] | None = None,
    legacy_stage_config: dict | None = None,
):
    if permissions is None:
        permissions = [*_PERMISSIONS]
        if permission_mode == "workspace-write":
            permissions.append("code.write")
    else:
        permissions = list(permissions)
    capabilities = list(_CAPABILITIES if capabilities is None else capabilities)
    session_permissions = list(permissions if session_permissions is None else session_permissions)
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO nodes(node_id,task_id,requirement_id,node_key,kind,execution_mode,status,"
            "can_expand,permission_mode,required_permissions_json,required_capabilities_json,"
            "session_permissions_max_json,require_code_delivery,require_verdict,required_gate,on_reject,"
            "max_reject_rounds,legacy_stage_config_json) "
            "VALUES (?,?,?,?, 'agent','auto','pending',?,?,?,?,?,?,?,?,?,?,'{}')",
            (node_id, task_id, requirement_id, key, int(can_expand), permission_mode,
             canonical_json(permissions), canonical_json(capabilities), canonical_json(session_permissions),
             int(require_code_delivery), int(require_verdict), int(require_verdict),
             on_reject, max_reject_rounds),
        )
        conn.execute(
            "UPDATE nodes SET instruction=?,acceptance=?,legacy_stage_config_json=? WHERE node_id=?",
            (instruction, acceptance, canonical_json(legacy_stage_config or {}), node_id),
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
        dependencies = tuple(
            f"node:{task['id']}:{item[1:]}" if item.startswith("@") else item
            for item in spec.get("dependencies", ())
        )
        _insert_node(
            stack.db, task["id"], root, node_id, key=spec["key"],
            dependencies=dependencies,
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


def _t618_like_enrolled_graph(stack):
    """Seed the historical empty-success shape on one existing batch enrollment."""
    task = stack.engine.create_task(TaskCreate(
        title="[DAG batch 1/3] Requirement graph research fixture",
        description="Read the runbook and report concrete gaps.",
        acceptance_criteria="Return findings with source evidence.",
        workflow_type="research",
        stage_executor="codex",
        model="gpt-6.3-astra",
        required_capabilities=["server-ops"],
        repo="agent-todo",
    ))
    rollout_id = "test-osaka-batch"
    stack.settings.requirement_graph_batch_enabled = True
    stack.settings.requirement_graph_batch_rollout_id = rollout_id
    stack.settings.requirement_graph_batch_task_ids = task["id"]
    with stack.db.transaction() as conn:
        now = now_iso()
        conn.execute(
            "INSERT INTO requirement_graph_batch_rollouts(rollout_id,created_at,updated_at) "
            "VALUES (?,?,?)", (rollout_id, now, now),
        )
        conn.execute(
            "INSERT INTO requirement_graph_batch_tasks(rollout_id,task_id,admitted_at) "
            "VALUES (?,?,?)", (rollout_id, task["id"], now),
        )

    root = f"req:{task['id']}"
    node_id = f"node:{task['id']}:research"
    stage = task["plan"]["stages"][0]
    _insert_requirement(
        stack.db, task["id"], root,
        manifest_fields={
            "source": "legacy_task_plan",
            "plan": task["plan"],
            "stage_routes": task["stage_routes"],
        },
        template_key="research", template_revision=1,
    )
    _insert_node(
        stack.db, task["id"], root, node_id, key="research",
        instruction=task["description"], acceptance=task["acceptance_criteria"],
        permissions=stage["required_permissions"],
        session_permissions=stage["session_permissions_max"],
        capabilities=stage["required_capabilities"], legacy_stage_config=stage,
    )
    _activate(stack.engine, task, root)
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01", name="Osaka Codex",
        capabilities=["codex", "linux", "server-ops"], max_concurrency=5,
    ))
    first_claim = stack.engine.claim_requirement_graph_node(
        task["id"], node_id, "osaka-a1-01", executor="codex",
    )

    # T-618 predates the empty-result guard. Reproduce its persisted graph shape
    # directly so the test does not weaken the current result-submission rule.
    with stack.db.transaction() as conn:
        row = conn.execute(
            "SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task["id"], node_id),
        ).fetchone()
        node = stack.engine._decode_graph_node(row)
        attempt = dict(conn.execute(
            "SELECT * FROM attempt_history WHERE attempt_id=?", (first_claim["attempt_id"],),
        ).fetchone())
        stack.engine._finish_graph_attempt_locked(
            conn, task["id"], node, attempt, outcome="completed", summary="",
            verdict=None, finished_at=now_iso(),
        )
        conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (node_id,))
        stack.engine._rollup_requirement_graph_locked(
            conn, stack.engine._get(task["id"]), root,
        )
    return task, root, node_id, first_claim, rollout_id


def test_request_rework_reopens_t618_shape_without_admission_and_fences_old_attempt(stack):
    task, root, node_id, first, rollout_id = _t618_like_enrolled_graph(stack)
    assert stack.db.get_task(task["id"])["status"] == "in_review"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (root,),
    )["status"] == "awaiting_acceptance"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,),
    )["status"] == "succeeded"
    prior_result = dict(stack.db.query_one(
        "SELECT source_attempt_id,outcome,summary FROM result_summaries WHERE node_id=?",
        (node_id,),
    ))
    assert prior_result == {
        "source_attempt_id": first["attempt_id"], "outcome": "completed", "summary": "",
    }

    enrollment_before = dict(stack.db.query_one(
        "SELECT rollout_id,task_id,admitted_at FROM requirement_graph_batch_tasks WHERE task_id=?",
        (task["id"],),
    ))
    rollout_before = dict(stack.db.query_one(
        "SELECT rollout_id,tripped_at,trigger_reason,affected_task_ids_json,created_at,updated_at "
        "FROM requirement_graph_batch_rollouts WHERE rollout_id=?", (rollout_id,),
    ))
    admitted_before = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirement_graph_batch_tasks WHERE rollout_id=?",
        (rollout_id,),
    )["n"]
    allowlist_before = stack.settings.requirement_graph_batch_task_ids

    reopened = stack.engine.request_rework(
        task["id"], "请完成只读审计并提交证据。", actor="muse",
    )
    assert reopened["status"] == "running"
    assert reopened["graph_rework"]["node_id"] == node_id
    assert reopened["graph_rework"]["previous_attempt_id"] == first["attempt_id"]
    assert reopened["graph_rework"]["previous_fence"] == first["fence"] == 1
    assert reopened["graph_rework"]["reason"] == "请完成只读审计并提交证据。"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,),
    )["status"] == "pending"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (root,),
    )["status"] == "running"

    old_attempt = dict(stack.db.query_one(
        "SELECT attempt_id,ordinal,outcome FROM attempt_history WHERE attempt_id=?",
        (first["attempt_id"],),
    ))
    assert old_attempt == {
        "attempt_id": first["attempt_id"], "ordinal": 1, "outcome": "completed",
    }
    assert dict(stack.db.query_one(
        "SELECT source_attempt_id,outcome,summary FROM result_summaries WHERE node_id=?",
        (node_id,),
    )) == prior_result

    event = dict(stack.db.query_one(
        "SELECT actor,event_type,content,payload_json,created_at FROM task_events "
        "WHERE task_id=? AND event_type='requirement_graph_node_reopened' ORDER BY id DESC LIMIT 1",
        (task["id"],),
    ))
    audit = json.loads(event["payload_json"])
    assert event["actor"] == "muse"
    assert event["event_type"] == "requirement_graph_node_reopened"
    assert event["content"] == "请完成只读审计并提交证据。"
    assert event["created_at"] and audit["reason"] == event["content"]
    assert audit["node_id"] == node_id
    assert audit["previous_attempt_id"] == first["attempt_id"]
    assert audit["previous_fence"] == first["fence"]

    assert dict(stack.db.query_one(
        "SELECT rollout_id,task_id,admitted_at FROM requirement_graph_batch_tasks WHERE task_id=?",
        (task["id"],),
    )) == enrollment_before
    assert dict(stack.db.query_one(
        "SELECT rollout_id,tripped_at,trigger_reason,affected_task_ids_json,created_at,updated_at "
        "FROM requirement_graph_batch_rollouts WHERE rollout_id=?", (rollout_id,),
    )) == rollout_before
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirement_graph_batch_tasks WHERE rollout_id=?",
        (rollout_id,),
    )["n"] == admitted_before == 1
    assert stack.settings.requirement_graph_batch_task_ids == allowlist_before

    with pytest.raises(EngineError) as stale_submit:
        stack.engine.report_requirement_graph_node_result(
            task["id"], node_id, first["attempt_id"], first["fence"],
            "osaka-a1-01", exit_code=0, summary="",
        )
    assert stale_submit.value.code == "stale_attempt"
    assert dict(stack.db.query_one(
        "SELECT rollout_id,tripped_at,trigger_reason,affected_task_ids_json,created_at,updated_at "
        "FROM requirement_graph_batch_rollouts WHERE rollout_id=?", (rollout_id,),
    )) == rollout_before
    with pytest.raises(EngineError) as stale_renewal:
        stack.engine.renew_requirement_graph_lease(
            task["id"], node_id, first["attempt_id"], first["fence"], "osaka-a1-01",
        )
    assert stale_renewal.value.code == "stale_attempt"

    second = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert second is not None and second["task_id"] == task["id"]
    assert second["node"]["node_id"] == node_id
    assert second["fence"] > first["fence"]
    assert second["fence"] == 2
    assert stack.db.query_one(
        "SELECT previous_attempt_id FROM attempt_history WHERE attempt_id=?",
        (second["attempt_id"],),
    )["previous_attempt_id"] == first["attempt_id"]
    first_input_digest = stack.db.query_one(
        "SELECT input_digest FROM attempt_history WHERE attempt_id=?",
        (first["attempt_id"],),
    )["input_digest"]
    second_input_digest = stack.db.query_one(
        "SELECT input_digest FROM attempt_history WHERE attempt_id=?",
        (second["attempt_id"],),
    )["input_digest"]
    assert second_input_digest != first_input_digest
    assert second["node"]["rework_feedback"] == {
        "reason": "请完成只读审计并提交证据。",
        "previous_status": "succeeded",
        "previous_attempt_id": first["attempt_id"],
        "previous_fence": first["fence"],
        "previous_outcome": "completed",
        "previous_reason": None,
    }
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirement_graph_batch_tasks WHERE rollout_id=?",
        (rollout_id,),
    )["n"] == admitted_before
    assert dict(stack.db.query_one(
        "SELECT tripped_at,trigger_reason,affected_task_ids_json,updated_at "
        "FROM requirement_graph_batch_rollouts WHERE rollout_id=?", (rollout_id,),
    )) == {
        key: rollout_before[key]
        for key in ("tripped_at", "trigger_reason", "affected_task_ids_json", "updated_at")
    }

    empty = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, second["attempt_id"], second["fence"],
        "osaka-a1-01", "",
    )
    assert empty["node_status"] == "in_review"
    assert empty["root_status"] == "needs_review"
    assert empty["task_status"] == "in_review"
    held = stack.db.query_one(
        "SELECT payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_incomplete' ORDER BY id DESC LIMIT 1",
        (task["id"],),
    )
    assert json.loads(held["payload_json"])["reason"] == "empty_result"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (root,),
    )["status"] != "awaiting_acceptance"


def test_changed_rework_feedback_changes_the_next_attempt_digest(stack):
    task, _, node_id, first, _ = _t618_like_enrolled_graph(stack)
    stack.engine.request_rework(
        task["id"], "Complete the findings with source evidence.",
        actor="muse", node_id=node_id,
    )
    second = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert second is not None
    second_digest = stack.db.query_one(
        "SELECT input_digest FROM attempt_history WHERE attempt_id=?",
        (second["attempt_id"],),
    )["input_digest"]

    stack.engine.finish_requirement_graph_node(
        task["id"], node_id, second["attempt_id"], second["fence"],
        "osaka-a1-01", "Findings were returned, but acceptance was not confirmed.",
    )
    stack.engine.request_rework(
        task["id"], "Address exactly six findings and preserve the evidence references.",
        actor="muse", node_id=node_id,
    )
    third = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert third is not None
    third_digest = stack.db.query_one(
        "SELECT input_digest FROM attempt_history WHERE attempt_id=?",
        (third["attempt_id"],),
    )["input_digest"]

    assert third_digest != second_digest
    assert third["node"]["rework_feedback"] == {
        "reason": "Address exactly six findings and preserve the evidence references.",
        "previous_status": "in_review",
        "previous_attempt_id": second["attempt_id"],
        "previous_fence": second["fence"],
        "previous_outcome": "blocked",
        "previous_reason": "acceptance_unconfirmed",
    }
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (first["attempt_id"],),
    )["outcome"] == "completed"


def test_graph_node_input_digest_tracks_feedback_text():
    node = {
        "node_id": "node:T-digest:research",
        "node_key": "research",
        "instruction": "Review the runbook.",
        "acceptance": "Return evidence.",
    }
    rework = {
        "reason": "Use the six specified findings.",
        "previous_status": "in_review",
        "previous_attempt_id": "attempt-5",
        "previous_fence": 5,
        "previous_outcome": "blocked",
        "previous_reason": "acceptance_unconfirmed",
    }

    first_digest = TaskEngine._graph_node_input_digest("a" * 64, node, rework)
    changed_digest = TaskEngine._graph_node_input_digest(
        "a" * 64, node, {**rework, "reason": "Use the original six findings and sources."},
    )

    assert changed_digest != first_digest


def test_request_rework_rejects_running_or_leased_agent_node(stack):
    task, _ = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    active = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")

    with pytest.raises(EngineError, match="running or leased") as denied:
        stack.engine.request_rework(task["id"], "restart", actor="muse", node_id=node_id)
    assert denied.value.code == "state_conflict"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,),
    )["status"] == "running"
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (active["attempt_id"],),
    )["outcome"] == "running"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened'", (task["id"],),
    )["n"] == 0


def test_request_rework_rejects_started_downstream_node(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "first"}, {"key": "downstream", "dependencies": ("@first",)},
    ])
    first_id = f"node:{task['id']}:first"
    downstream_id = f"node:{task['id']}:downstream"
    first = stack.engine.claim_requirement_graph_node(task["id"], first_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        task["id"], first_id, first["attempt_id"], first["fence"],
        "osaka-a1-01", "first completed",
    )
    downstream = stack.engine.claim_requirement_graph_node(
        task["id"], downstream_id, "osaka-a1-01",
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], downstream_id, downstream["attempt_id"], downstream["fence"],
        "osaka-a1-01", "downstream completed",
    )

    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded") as denied:
        stack.engine.request_rework(task["id"], "rerun upstream", actor="muse", node_id=first_id)
    assert denied.value.code == "state_conflict"
    assert denied.value.context["downstream_node_ids"] == [downstream_id]
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (first_id,),
    )["status"] == "succeeded"


def test_request_rework_requires_explicit_node_when_multiple_agents_are_reopenable(stack):
    task, _ = _root_graph(stack, nodes=[{"key": "one"}, {"key": "two"}])
    node_ids = [f"node:{task['id']}:one", f"node:{task['id']}:two"]
    for node_id in node_ids:
        claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
        stack.engine.finish_requirement_graph_node(
            task["id"], node_id, claim["attempt_id"], claim["fence"],
            "osaka-a1-01", f"completed {node_id}",
        )

    with pytest.raises(EngineError, match="multiple reopenable agent Nodes") as denied:
        stack.engine.request_rework(task["id"], "redo", actor="muse")
    assert denied.value.code == "invalid_arguments"
    assert denied.value.field == "node_id"
    assert denied.value.context["candidate_node_ids"] == node_ids
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened'", (task["id"],),
    )["n"] == 0


def test_repeated_request_rework_for_pending_node_is_a_noop_error(stack):
    task, _, node_id, _, _ = _t618_like_enrolled_graph(stack)
    stack.engine.request_rework(task["id"], "redo", actor="muse", node_id=node_id)
    before_events = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task["id"],),
    )["n"]
    before_task = stack.db.get_task(task["id"])

    with pytest.raises(EngineError, match="already pending/ready") as duplicate:
        stack.engine.request_rework(task["id"], "duplicate redo", actor="muse", node_id=node_id)
    assert duplicate.value.code == "state_conflict"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,),
    )["status"] == "pending"
    assert stack.db.get_task(task["id"]) == before_task
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task["id"],),
    )["n"] == before_events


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


def _set_worker_draining(stack, draining: bool) -> None:
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01",
        name="Osaka Codex",
        capabilities=["codex", "linux", "server-ops"],
        max_concurrency=5,
        draining=draining,
        drain_started_at=now_iso() if draining else None,
    ))


def test_draining_worker_can_renew_and_submit_existing_attempt_but_cannot_claim(stack):
    task, _ = _root_graph(stack, nodes=[
        {"id": "", "key": "first"},
        {"id": "", "key": "second"},
    ])
    node_ids = {
        row["node_key"]: row["node_id"]
        for row in stack.db.query_all(
            "SELECT node_key,node_id FROM nodes WHERE task_id=?", (task["id"],),
        )
    }
    claim = stack.engine.claim_requirement_graph_node(
        task["id"], node_ids["first"], "osaka-a1-01",
    )
    _set_worker_draining(stack, True)

    assert stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    ) is None
    with pytest.raises(EngineError) as mismatched_worker:
        stack.engine.renew_requirement_graph_lease(
            task["id"], node_ids["first"], claim["attempt_id"], claim["fence"], "other-worker",
        )
    assert mismatched_worker.value.code == "stale_attempt"

    renewed = stack.engine.renew_requirement_graph_lease(
        task["id"], node_ids["first"], claim["attempt_id"], claim["fence"], "osaka-a1-01",
    )
    assert renewed["ok"] is True
    result = stack.engine.report_requirement_graph_node_result(
        task["id"], node_ids["first"], claim["attempt_id"], claim["fence"],
        "osaka-a1-01", exit_code=0,
        summary="Evidence: result completed during drain.\nAgentTodo acceptance: satisfied",
    )
    assert result["ok"] is True
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (claim["attempt_id"],),
    )["outcome"] == "completed"
    assert stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    ) is None


def test_draining_worker_cannot_renew_expired_or_revoked_attempt(stack):
    task, _ = _root_graph(stack, nodes=[
        {"id": "", "key": "expired"},
        {"id": "", "key": "revoked"},
    ])
    node_ids = {
        row["node_key"]: row["node_id"]
        for row in stack.db.query_all(
            "SELECT node_key,node_id FROM nodes WHERE task_id=?", (task["id"],),
        )
    }
    expired_claim = stack.engine.claim_requirement_graph_node(
        task["id"], node_ids["expired"], "osaka-a1-01",
    )
    _set_worker_draining(stack, True)
    with pytest.raises(EngineError) as mismatched_worker:
        stack.engine.renew_requirement_graph_lease(
            task["id"], node_ids["expired"], expired_claim["attempt_id"],
            expired_claim["fence"], "other-worker",
        )
    assert mismatched_worker.value.code == "stale_attempt"

    expired_at = datetime.fromisoformat(expired_claim["lease_expires_at"])
    assert stack.engine.reclaim_expired_requirement_graph_leases(
        as_of=expired_at + timedelta(seconds=1),
    ) == 1
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (expired_claim["attempt_id"],),
    )["outcome"] == "lease_expired"
    with pytest.raises(EngineError) as expired_attempt:
        stack.engine.renew_requirement_graph_lease(
            task["id"], node_ids["expired"], expired_claim["attempt_id"],
            expired_claim["fence"], "osaka-a1-01",
        )
    assert expired_attempt.value.code == "stale_attempt"

    _set_worker_draining(stack, False)
    revoked_claim = stack.engine.claim_requirement_graph_node(
        task["id"], node_ids["revoked"], "osaka-a1-01",
    )
    _set_worker_draining(stack, True)
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE project_agent_grants SET permissions_json='[]' "
            "WHERE project_id='agent-todo' AND agent_id='codex-osaka'",
        )
    revoked = stack.engine.renew_requirement_graph_lease(
        task["id"], node_ids["revoked"], revoked_claim["attempt_id"],
        revoked_claim["fence"], "osaka-a1-01",
    )
    assert revoked == {
        "ok": False, "reason": "authorization_revoked", "attempt_id": revoked_claim["attempt_id"],
    }
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE project_agent_grants SET permissions_json=? "
            "WHERE project_id='agent-todo' AND agent_id='codex-osaka'",
            (canonical_json(_PERMISSIONS),),
        )
    with pytest.raises(EngineError) as revoked_attempt:
        stack.engine.renew_requirement_graph_lease(
            task["id"], node_ids["revoked"], revoked_claim["attempt_id"],
            revoked_claim["fence"], "osaka-a1-01",
        )
    assert revoked_attempt.value.code == "stale_attempt"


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


def _draft_reachability_graph(stack, *, key: str, executor: str, capabilities: list[str],
                              permissions: list[str] | None = None,
                              permission_mode: str = "readonly"):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    node_id = f"node:{task['id']}:{key}"
    permissions = list(permissions or _PERMISSIONS)
    _insert_requirement(
        stack.db, task["id"], root, status="draft",
        manifest_fields={
            "source": "direct_v2_test",
            "plan": task["plan"],
            "stage_routes": task["stage_routes"],
        },
    )
    _insert_node(
        stack.db, task["id"], root, node_id, key=key,
        permission_mode=permission_mode, permissions=permissions,
        capabilities=capabilities,
        session_permissions=permissions,
        legacy_stage_config={"default_executor": executor},
    )
    return task, root, node_id


def test_seal_reachability_dry_run_accepts_online_cue_and_reports_contract(stack):
    task, _root, node_id = _draft_reachability_graph(
        stack, key="cue-qc", executor="cue", capabilities=["cue"],
    )
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="mac-local", name="Cue browser QC",
        capabilities=["cue", "macos", "local-dev"], max_concurrency=1,
    ))

    report = stack.engine.dry_run_requirement_graph_reachability(task["id"])
    assert report["ok"] is True
    assert report["reachable"] is True
    node = next(item for item in report["nodes"] if item["node_id"] == node_id)
    assert node["executor"] == "cue"
    assert node["required_capabilities"] == ["cue"]
    assert node["required_permissions"] == sorted(_PERMISSIONS)
    assert node["required_gate"] is False
    assert node["availability"] == "online"
    assert node["candidates"][0]["worker_id"] == "mac-local"

    sealed = stack.engine.seal_requirement_graph(task["id"], expected_revision=0)
    assert sealed["active"] is True
    assert sealed["graph"]["nodes"][0]["node_id"] == node_id


def test_seal_reachability_dry_run_distinguishes_offline_from_bad_declaration(stack):
    task, _root, _node_id = _draft_reachability_graph(
        stack, key="cue-offline", executor="cue", capabilities=["cue"],
    )
    report = stack.engine.requirement_graph_reachability_dry_run(task["id"])
    assert report["ok"] is True
    assert report["temporarily_unavailable_nodes"][0]["availability"] == "temporarily_unavailable"
    # A known Cue identity with no current heartbeat is a liveness condition,
    # so sealing remains possible and the scheduler can wait for the worker.
    assert stack.engine.seal_requirement_graph(task["id"], expected_revision=0)["active"] is True


def test_seal_reachability_rejects_dot_route_that_has_no_graph_claim_path(stack):
    task, _root, node_id = _draft_reachability_graph(
        stack, key="dot-review", executor="dot", capabilities=["dot"],
    )
    report = stack.engine.dry_run_requirement_graph_reachability(task["id"])
    assert report["ok"] is False
    node = next(item for item in report["unreachable_nodes"] if item["node_id"] == node_id)
    assert node["executor"] == "dot"
    assert {item["reason"] for item in node["rejections"]} == {"executor_route_unavailable"}
    with pytest.raises(EngineError) as exc_info:
        stack.engine.seal_requirement_graph(task["id"], expected_revision=0)
    assert exc_info.value.code == "graph_reachability_conflict"
    assert exc_info.value.context["unreachable_nodes"][0]["node_key"] == "dot-review"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (_root,),
    )["status"] == "draft"


def test_seal_reachability_rejects_online_worker_capability_conflict(stack):
    task, _root, node_id = _draft_reachability_graph(
        stack, key="cue-capability", executor="cue", capabilities=["cue", "macos"],
    )
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="mac-local", name="Cue without browser capability",
        capabilities=["cue"], max_concurrency=1,
    ))
    report = stack.engine.dry_run_requirement_graph_reachability(task["id"])
    node = next(item for item in report["unreachable_nodes"] if item["node_id"] == node_id)
    assert node["rejections"] == [{
        "reason": "missing_capabilities",
        "worker_id": "mac-local",
        "missing_capabilities": ["macos"],
    }]
    with pytest.raises(EngineError, match="cue-capability"):
        stack.engine.seal_requirement_graph(task["id"], expected_revision=0)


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
