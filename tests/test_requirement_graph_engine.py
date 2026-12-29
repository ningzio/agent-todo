from __future__ import annotations

import base64
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Barrier
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest

from server.db import Database, iso, now_dt, now_iso
from server.engine import EngineError, TaskEngine
from server.github import BranchComparison, GitHubError
from server.notifier.console import ConsoleEmailProvider
from server.notifier.dispatcher import NotificationDispatcher
from shared.models import AttachmentUpload, TaskCreate, WorkerFinalizeRequest, WorkerHeartbeatRequest
from shared.requirement_graph import canonical_json, graph_attempt_branch, manifest_digest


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


def _register_cue_worker(stack):
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="mac-local", name="Cue", capabilities=["cue", "macos"],
        max_concurrency=3,
    ))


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
    workspace_policy: str = "auto", code_input: str | dict = "auto",
    code_output: str = "auto",
    kind: str = "agent", execution_mode: str = "auto", required_gate: bool | None = None,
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
            "VALUES (?,?,?,?,?,?,'pending',?,?,?,?,?,?,?,?,?,?,'{}')",
            (node_id, task_id, requirement_id, key, kind, execution_mode,
             int(can_expand), permission_mode,
             canonical_json(permissions), canonical_json(capabilities), canonical_json(session_permissions),
             int(require_code_delivery), int(require_verdict),
             int(require_verdict if required_gate is None else required_gate),
             on_reject, max_reject_rounds),
        )
        conn.execute(
            "UPDATE nodes SET instruction=?,acceptance=?,workspace_policy=?,code_input_json=?,code_output=?,"
            "legacy_stage_config_json=? WHERE node_id=?",
            (instruction, acceptance, workspace_policy, canonical_json(code_input), code_output,
             canonical_json(legacy_stage_config or {}), node_id),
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


def _root_graph(
    stack, *, max_retries: int = 2, nodes: list[dict] | None = None,
    stage_routes: dict | None = None,
):
    task = _new_task(stack, max_retries=max_retries)
    if stage_routes is not None:
        task = stack.db.update_task(task["id"], stage_routes=stage_routes)
    root = f"req:{task['id']}"
    _insert_requirement(stack.db, task["id"], root)
    nodes = nodes or [{"id": f"node:{task['id']}:only", "key": "only"}]
    node_ids = {spec["key"]: spec.get("id") or f"node:{task['id']}:{spec['key']}" for spec in nodes}
    for spec in nodes:
        node_id = node_ids[spec["key"]]
        dependencies = tuple(
            node_ids[item[1:]] if item.startswith("@") else item
            for item in spec.get("dependencies", ())
        )
        _insert_node(
            stack.db, task["id"], root, node_id, key=spec["key"],
            dependencies=dependencies,
            can_expand=spec.get("can_expand", False),
            require_verdict=spec.get("require_verdict", False),
            require_code_delivery=spec.get("require_code_delivery", False),
            on_reject=(node_ids[spec["on_reject"][1:]]
                       if (spec.get("on_reject") or "").startswith("@")
                       else spec.get("on_reject") or (node_id if spec.get("on_reject") == "" else None)),
            max_reject_rounds=spec.get("max_reject_rounds", 2),
            permission_mode=spec.get("permission_mode", "readonly"),
            workspace_policy=spec.get("workspace_policy", "auto"),
            code_input=spec.get("code_input", "auto"),
            code_output=spec.get("code_output", "auto"),
            kind=spec.get("kind", "agent"),
            execution_mode=spec.get("execution_mode", "auto"),
            required_gate=spec.get("required_gate"),
            permissions=spec.get("permissions"),
            session_permissions=spec.get("session_permissions"),
            capabilities=spec.get("capabilities"),
            instruction=spec.get("instruction", ""),
            acceptance=spec.get("acceptance", ""),
            legacy_stage_config=spec.get("legacy_stage_config"),
        )
    _activate(stack.engine, task, root)
    return task, root


def _expandable_writer_graph(stack, *, root_node_count: int = 1):
    _register_cue_worker(stack)
    root_nodes = [{
        "key": "parent",
        "can_expand": True,
        "permission_mode": "workspace-write",
        "require_code_delivery": True,
    }]
    root_nodes.extend({"key": f"root-{index}"} for index in range(root_node_count - 1))
    task, root = _root_graph(stack, nodes=root_nodes)
    parent_id = f"node:{task['id']}:parent"
    attempt = stack.engine.claim_requirement_graph_node(
        task["id"], parent_id, "osaka-a1-01",
    )
    return task, root, parent_id, attempt


def _child_spec(key: str, *, permission_mode: str = "readonly", **overrides):
    if permission_mode == "readonly" and "legacy_stage_config" not in overrides:
        overrides["legacy_stage_config"] = {"name": key, "default_executor": "cue"}
    return {
        "node_key": key,
        "instruction": f"Complete the standalone work for {key}.",
        "acceptance": f"Verify the expected {key} result.",
        "permission_mode": permission_mode,
        "required_permissions": [
            "code.read", "task.claim", "task.submit",
            *(["code.write"] if permission_mode == "workspace-write" else []),
        ],
        **overrides,
    }


def test_expandability_defaults_on_for_root_agent_nodes_only(stack):
    root_nodes, _ = stack.engine._compile_requirement_node_specs(
        "T-expand-default", "requirement:root", [{"node_key": "default"}],
    )
    child_nodes, _ = stack.engine._compile_requirement_node_specs(
        "T-expand-default", "requirement:child", [{"node_key": "child"}], depth=1,
    )
    closed_nodes, _ = stack.engine._compile_requirement_node_specs(
        "T-expand-default", "requirement:root-closed", [
            {"node_key": "closed", "can_expand": False},
        ],
    )
    dot_nodes, _ = stack.engine._compile_requirement_node_specs(
        "T-expand-default", "requirement:root-dot", [
            {"node_key": "dot", "legacy_stage_config": {"default_executor": "dot"}},
        ],
    )
    assert root_nodes[0].can_expand is True
    assert child_nodes[0].can_expand is False
    assert closed_nodes[0].can_expand is False
    assert dot_nodes[0].can_expand is False


def test_dot_parent_expansion_is_rejected_before_graph_activation(stack):
    with pytest.raises(EngineError, match="Dot's current protocol does not expose expand_plan"):
        _root_graph(
            stack,
            stage_routes={"parent": {"executor": "dot"}},
            nodes=[{"key": "parent", "can_expand": True}],
        )


def test_failed_graph_model_reroute_then_rework_uses_new_model_and_preserves_contracts(stack):
    task, root = _root_graph(stack, max_retries=0, nodes=[
        {
            "key": "prior",
            "legacy_stage_config": {"default_executor": "codex", "model": "legacy-test-model"},
        },
        {
            "key": "develop",
            "dependencies": ("@prior",),
            "legacy_stage_config": {"default_executor": "codex", "model": "legacy-test-model"},
        },
        {
            "key": "independent_test",
            "dependencies": ("@develop",),
            "legacy_stage_config": {"default_executor": "codex", "model": "legacy-test-model"},
        },
        {
            "key": "deploy",
            "dependencies": ("@independent_test",),
            "legacy_stage_config": {"default_executor": "codex", "model": "legacy-test-model"},
        },
        {
            "key": "release_gate",
            "dependencies": ("@deploy",),
            "kind": "approval",
            "execution_mode": "interactive",
            "required_gate": True,
        },
    ])
    node_ids = {key: f"node:{task['id']}:{key}" for key in (
        "prior", "develop", "independent_test", "deploy", "release_gate",
    )}

    prior_claim = stack.engine.claim_requirement_graph_node(
        task["id"], node_ids["prior"], "osaka-a1-01", executor="codex",
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], node_ids["prior"], prior_claim["attempt_id"], prior_claim["fence"],
        "osaka-a1-01", "Prior work completed.",
    )
    failed_claim = stack.engine.claim_requirement_graph_node(
        task["id"], node_ids["develop"], "osaka-a1-01", executor="codex",
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], node_ids["develop"], failed_claim["attempt_id"], failed_claim["fence"],
        "osaka-a1-01", "The worker stream ended.", outcome="failed",
    )

    before = stack.engine.get_requirement_graph_state(task["id"])
    assert before["task_status"] == "failed"
    assert before["root_status"] == "failed"
    original_nodes = {node["node_key"]: node for node in before["graph"]["nodes"]}
    assert original_nodes["prior"]["status"] == "succeeded"
    assert original_nodes["develop"]["status"] == "failed"
    assert original_nodes["independent_test"]["status"] == "blocked"
    assert original_nodes["deploy"]["status"] == "blocked"
    assert original_nodes["release_gate"]["status"] == "blocked"
    prior_attempt_before = dict(stack.db.query_one(
        "SELECT attempt_id,ordinal,outcome,session_ref_json FROM attempt_history WHERE attempt_id=?",
        (prior_claim["attempt_id"],),
    ))
    failed_attempt_before = dict(stack.db.query_one(
        "SELECT attempt_id,ordinal,outcome,session_ref_json FROM attempt_history WHERE attempt_id=?",
        (failed_claim["attempt_id"],),
    ))

    for key in ("develop", "independent_test", "deploy"):
        stack.engine.reroute_requirement_graph_node(
            task["id"], node_ids[key], "gpt-6.3-astra", "Use the approved Astra route.",
            actor="muse",
        )

    rerouted = stack.engine.get_requirement_graph_state(task["id"])
    assert rerouted["revision"] == before["revision"]
    rerouted_nodes = {node["node_key"]: node for node in rerouted["graph"]["nodes"]}
    protected_fields = (
        "instruction", "acceptance", "kind", "depends_on", "permission_mode",
        "required_permissions", "required_capabilities", "session_permissions_max",
        "workspace_policy", "code_input", "code_output",
    )
    for key, original in original_nodes.items():
        current = rerouted_nodes[key]
        assert current["status"] == original["status"]
        assert {field: current[field] for field in protected_fields} == {
            field: original[field] for field in protected_fields
        }
        expected_config = dict(original["legacy_stage_config"])
        if key in {"develop", "independent_test", "deploy"}:
            expected_config["model"] = "gpt-6.3-astra"
        assert current["legacy_stage_config"] == expected_config

    audit = stack.db.query_one(
        "SELECT actor,event_type,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_model_rerouted' "
        "AND json_extract(payload_json,'$.node_id')=? ORDER BY id DESC LIMIT 1",
        (task["id"], node_ids["develop"]),
    )
    audit_payload = json.loads(audit["payload_json"])
    assert audit["actor"] == "muse"
    assert audit_payload["actor"] == "muse"
    assert audit_payload["previous_model"] == "legacy-test-model"
    assert audit_payload["requested_model"] == "gpt-6.3-astra"
    assert audit_payload["node_id"] == node_ids["develop"]
    assert audit_payload["reason"] == "Use the approved Astra route."

    reopened = stack.engine.request_rework(
        task["id"], "Retry development after changing its model.",
        actor="muse", node_id=node_ids["develop"],
    )
    assert reopened["status"] == "running"
    assert reopened["graph_rework"]["reset_blocked_descendant_node_ids"] == [
        node_ids["independent_test"], node_ids["deploy"], node_ids["release_gate"],
    ]
    current_nodes = {
        node["node_key"]: node
        for node in stack.engine.get_requirement_graph_state(task["id"])["graph"]["nodes"]
    }
    assert current_nodes["prior"]["status"] == "succeeded"
    assert current_nodes["develop"]["status"] == "pending"
    assert current_nodes["independent_test"]["status"] == "pending"
    assert current_nodes["deploy"]["status"] == "pending"
    assert current_nodes["release_gate"]["status"] == "pending"
    assert current_nodes["release_gate"]["required_gate"] is True

    next_claim = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert next_claim["node_id"] == node_ids["develop"]
    assert next_claim["model"] == "gpt-6.3-astra"
    assert next_claim["node"]["legacy_stage_config"]["model"] == "gpt-6.3-astra"
    live = stack.engine.get_my_requirement_graph_node(
        task["id"], node_ids["develop"], next_claim["attempt_id"], next_claim["fence"],
        worker_id="osaka-a1-01",
    )
    assert live["attempt"]["model"] == "gpt-6.3-astra"
    assert live["node"]["legacy_stage_config"]["model"] == live["attempt"]["model"]

    stack.engine.finish_requirement_graph_node(
        task["id"], node_ids["develop"], next_claim["attempt_id"], next_claim["fence"],
        "osaka-a1-01", "Development is complete.",
    )
    test_claim = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert test_claim["node_id"] == node_ids["independent_test"]
    assert test_claim["model"] == "gpt-6.3-astra"
    stack.engine.finish_requirement_graph_node(
        task["id"], node_ids["independent_test"], test_claim["attempt_id"], test_claim["fence"],
        "osaka-a1-01", "Independent tests passed.",
    )
    deploy_claim = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert deploy_claim["node_id"] == node_ids["deploy"]
    assert deploy_claim["model"] == "gpt-6.3-astra"
    stack.engine.finish_requirement_graph_node(
        task["id"], node_ids["deploy"], deploy_claim["attempt_id"], deploy_claim["fence"],
        "osaka-a1-01", "Deployment verification is complete.",
    )
    held_for_gate = stack.engine.get_requirement_graph_state(task["id"])
    release_gate = next(
        node for node in held_for_gate["graph"]["nodes"]
        if node["node_id"] == node_ids["release_gate"]
    )
    assert held_for_gate["task_status"] == "in_review"
    assert release_gate["status"] == "in_review"
    assert release_gate["kind"] == "approval"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (node_ids["release_gate"],),
    )["n"] == 0

    prior_attempt_after = dict(stack.db.query_one(
        "SELECT attempt_id,ordinal,outcome,session_ref_json FROM attempt_history WHERE attempt_id=?",
        (prior_claim["attempt_id"],),
    ))
    failed_attempt_after = dict(stack.db.query_one(
        "SELECT attempt_id,ordinal,outcome,session_ref_json FROM attempt_history WHERE attempt_id=?",
        (failed_claim["attempt_id"],),
    ))
    assert prior_attempt_after == prior_attempt_before
    assert failed_attempt_after == failed_attempt_before
    assert json.loads(failed_attempt_after["session_ref_json"])["model"] == "legacy-test-model"
    next_attempt_ref = json.loads(stack.db.query_one(
        "SELECT session_ref_json FROM attempt_history WHERE attempt_id=?", (next_claim["attempt_id"],),
    )["session_ref_json"])
    assert next_attempt_ref["model"] == "gpt-6.3-astra"


def test_failed_parallel_rework_restores_unattempted_cancelled_sibling_and_finishes_graph(stack):
    task, _ = _root_graph(stack, max_retries=0, nodes=[
        {"key": "failed-work", "legacy_stage_config": {
            "name": "failed-work", "default_executor": "codex", "model": "previous-model",
        }},
        {"key": "parallel-work", "legacy_stage_config": {
            "name": "parallel-work", "default_executor": "codex", "model": "previous-model",
        }},
    ])
    failed_id = f"node:{task['id']}:failed-work"
    sibling_id = f"node:{task['id']}:parallel-work"
    failed_attempt = stack.engine.claim_requirement_graph_node(
        task["id"], failed_id, "osaka-a1-01", executor="codex",
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], failed_id, failed_attempt["attempt_id"], failed_attempt["fence"],
        "osaka-a1-01", "provider stream stopped", outcome="failed",
    )
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (sibling_id,))["status"] == "cancelled"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (sibling_id,),
    )["n"] == 0

    stack.engine.reroute_requirement_graph_node(
        task["id"], failed_id, "gpt-6.3-astra", "Use the requested Codex route.", actor="muse",
    )
    reopened = stack.engine.request_rework(
        task["id"], "Retry the failed work after rerouting.", actor="muse", node_id=failed_id,
    )
    assert reopened["status"] == "running"
    assert reopened["graph_rework"]["reset_cancelled_unattempted_node_ids"] == [sibling_id]
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (sibling_id,))["status"] == "pending"
    assert stack.db.query_one(
        "SELECT outcome,session_ref_json FROM attempt_history WHERE attempt_id=?",
        (failed_attempt["attempt_id"],),
    )["outcome"] == "failed"

    rerun = stack.engine.claim_requirement_graph_node(
        task["id"], failed_id, "osaka-a1-01", executor="codex",
    )
    assert rerun["model"] == "gpt-6.3-astra"
    stack.engine.finish_requirement_graph_node(
        task["id"], failed_id, rerun["attempt_id"], rerun["fence"],
        "osaka-a1-01", "failed work completed",
    )
    sibling = stack.engine.claim_requirement_graph_node(
        task["id"], sibling_id, "osaka-a1-01", executor="codex",
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], sibling_id, sibling["attempt_id"], sibling["fence"],
        "osaka-a1-01", "parallel work completed",
    )
    final = stack.engine.get_requirement_graph_state(task["id"])
    assert final["root_status"] == "awaiting_acceptance"
    statuses = {node["node_id"]: node["status"] for node in final["graph"]["nodes"]}
    assert statuses[failed_id] == statuses[sibling_id] == "succeeded"


@pytest.mark.parametrize("blocker", ["sibling_attempt", "other_failed", "child_requirement"])
def test_failed_graph_rework_fails_closed_without_partial_mutation(stack, blocker):
    if blocker == "child_requirement":
        task = _new_task(stack, max_retries=0)
        _register_cue_worker(stack)
        root = f"req:{task['id']}"
        failed_id = f"node:{task['id']}:failed-work"
        parent_id = f"node:{task['id']}:expand"
        child_id = f"req:{task['id']}:child"
        child_node_id = f"node:{task['id']}:child:work"
        _insert_requirement(stack.db, task["id"], root)
        _insert_node(stack.db, task["id"], root, failed_id, key="failed-work")
        _insert_node(stack.db, task["id"], root, parent_id, key="expand", can_expand=True)
        _insert_requirement(
            stack.db, task["id"], child_id, status="draft", depth=1,
            parent_requirement_id=root, parent_node_id=parent_id,
            permission_ceiling=_PERMISSIONS,
        )
        _insert_node(
            stack.db, task["id"], child_id, child_node_id, key="work",
            capabilities=[],
            instruction="Inspect the completed implementation.",
            acceptance="Confirm the implementation passes the stated checks.",
            legacy_stage_config={"default_executor": "cue"},
        )
        _activate(stack.engine, task, root)
        failed = stack.engine.claim_requirement_graph_node(
            task["id"], failed_id, "osaka-a1-01", executor="codex",
        )
        parent = stack.engine.claim_requirement_graph_node(
            task["id"], parent_id, "osaka-a1-01", executor="codex",
        )
        stack.engine.yield_requirement_graph_node_for_children(
            task["id"], parent_id, parent["attempt_id"], parent["fence"],
            "osaka-a1-01", child_id, "Expanded a child Requirement.",
        )
        stack.engine.finish_requirement_graph_node(
            task["id"], failed_id, failed["attempt_id"], failed["fence"],
            "osaka-a1-01", "failed work stopped", outcome="failed",
        )
    else:
        task, _ = _root_graph(stack, max_retries=0, nodes=[
            {"key": "failed-work", "legacy_stage_config": {"default_executor": "codex"}},
            {"key": "parallel-work", "legacy_stage_config": {"default_executor": "codex"}},
        ])
        failed_id = f"node:{task['id']}:failed-work"
        sibling_id = f"node:{task['id']}:parallel-work"
        failed = stack.engine.claim_requirement_graph_node(
            task["id"], failed_id, "osaka-a1-01", executor="codex",
        )
        if blocker == "sibling_attempt":
            stack.engine.claim_requirement_graph_node(
                task["id"], sibling_id, "osaka-a1-01", executor="codex",
            )
        stack.engine.finish_requirement_graph_node(
            task["id"], failed_id, failed["attempt_id"], failed["fence"],
            "osaka-a1-01", "failed work stopped", outcome="failed",
        )
        if blocker == "other_failed":
            with stack.db.transaction() as conn:
                conn.execute("UPDATE nodes SET status='failed' WHERE node_id=?", (sibling_id,))

    node_before = [dict(row) for row in stack.db.query_all(
        "SELECT node_id,status,legacy_stage_config_json FROM nodes WHERE task_id=? ORDER BY node_id",
        (task["id"],),
    )]
    attempts_before = [dict(row) for row in stack.db.query_all(
        "SELECT attempt_id,node_id,ordinal,outcome,session_ref_json FROM attempt_history "
        "WHERE task_id=? ORDER BY ordinal,node_id", (task["id"],),
    )]
    task_before = dict(stack.db.query_one(
        "SELECT status,needs_human,blocking_question,finished_at,status_revision "
        "FROM tasks WHERE id=?", (task["id"],),
    ))
    requirements_before = [dict(row) for row in stack.db.query_all(
        "SELECT requirement_id,status,revision FROM requirements WHERE task_id=? "
        "ORDER BY depth,requirement_id", (task["id"],),
    )]
    event_count_before = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task["id"],),
    )["n"]
    reopened_events_before = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened'", (task["id"],),
    )["n"]

    with pytest.raises(EngineError) as denied:
        stack.engine.request_rework(
            task["id"], "Retry only after proving recovery is safe.",
            actor="muse", node_id=failed_id,
        )
    assert denied.value.code == "state_conflict"
    assert [dict(row) for row in stack.db.query_all(
        "SELECT node_id,status,legacy_stage_config_json FROM nodes WHERE task_id=? ORDER BY node_id",
        (task["id"],),
    )] == node_before
    assert [dict(row) for row in stack.db.query_all(
        "SELECT attempt_id,node_id,ordinal,outcome,session_ref_json FROM attempt_history "
        "WHERE task_id=? ORDER BY ordinal,node_id", (task["id"],),
    )] == attempts_before
    assert dict(stack.db.query_one(
        "SELECT status,needs_human,blocking_question,finished_at,status_revision "
        "FROM tasks WHERE id=?", (task["id"],),
    )) == task_before
    assert [dict(row) for row in stack.db.query_all(
        "SELECT requirement_id,status,revision FROM requirements WHERE task_id=? "
        "ORDER BY depth,requirement_id", (task["id"],),
    )] == requirements_before
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task["id"],),
    )["n"] == event_count_before
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened'", (task["id"],),
    )["n"] == reopened_events_before


@pytest.mark.parametrize("status", ["pending", "blocked"])
def test_requirement_graph_model_reroute_keeps_pending_and_blocked_status(stack, status):
    task, _ = _root_graph(stack, nodes=[
        {"key": "upstream"},
        {"key": "target", "dependencies": ("@upstream",)},
    ])
    node_id = f"node:{task['id']}:target"
    if status == "blocked":
        with stack.db.transaction() as conn:
            conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?", (node_id,))

    state = stack.engine.get_requirement_graph_state(task["id"])
    original = next(node for node in state["graph"]["nodes"] if node["node_id"] == node_id)
    assert original["status"] == status
    changed = stack.engine.reroute_requirement_graph_node(
        task["id"], node_id, "gpt-6.3-astra", "Use the alternate model.", actor="muse",
    )
    rerouted = next(node for node in changed["graph"]["nodes"] if node["node_id"] == node_id)
    assert rerouted["status"] == status
    assert rerouted["legacy_stage_config"]["model"] == "gpt-6.3-astra"


def test_requirement_graph_model_reroute_rejects_running_succeeded_and_approval_nodes(stack):
    running_task, _ = _root_graph(stack)
    running_node = f"node:{running_task['id']}:only"
    stack.engine.claim_requirement_graph_node(
        running_task["id"], running_node, "osaka-a1-01", executor="codex",
    )
    with pytest.raises(EngineError, match="running"):
        stack.engine.reroute_requirement_graph_node(
            running_task["id"], running_node, "gpt-6.3-astra", "Switch model.", actor="muse",
        )

    succeeded_task, _ = _root_graph(stack)
    succeeded_node = f"node:{succeeded_task['id']}:only"
    succeeded_attempt = stack.engine.claim_requirement_graph_node(
        succeeded_task["id"], succeeded_node, "osaka-a1-01", executor="codex",
    )
    stack.engine.finish_requirement_graph_node(
        succeeded_task["id"], succeeded_node, succeeded_attempt["attempt_id"],
        succeeded_attempt["fence"], "osaka-a1-01", "Node completed.",
    )
    with pytest.raises(EngineError, match="succeeded"):
        stack.engine.reroute_requirement_graph_node(
            succeeded_task["id"], succeeded_node, "gpt-6.3-astra", "Switch model.", actor="muse",
        )

    approval_task, _ = _root_graph(stack, nodes=[{
        "key": "approval", "kind": "approval", "execution_mode": "interactive",
        "required_gate": True,
    }])
    approval_node = f"node:{approval_task['id']}:approval"
    with pytest.raises(EngineError, match="only agent Nodes"):
        stack.engine.reroute_requirement_graph_node(
            approval_task["id"], approval_node, "gpt-6.3-astra", "Switch model.", actor="muse",
        )


@pytest.mark.parametrize(("configured_executor", "route_override"), [
    ("dot", None),
    ("cue", None),
    ("auto", None),
    ("unsupported-executor", None),
    ("codex", {"only": {"executor": "dot"}}),
    ("codex", {"only": {"executor": "auto"}}),
])
def test_requirement_graph_model_reroute_rejects_non_codex_routes_without_mutation(
    stack, configured_executor, route_override,
):
    task, _ = _root_graph(stack, nodes=[{
        "key": "only",
        "legacy_stage_config": {
            "name": "only", "default_executor": configured_executor, "model": "previous-model",
        },
    }], stage_routes=route_override)
    node_id = f"node:{task['id']}:only"
    before = stack.db.query_one(
        "SELECT status,legacy_stage_config_json FROM nodes WHERE node_id=?", (node_id,),
    )
    event_count = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_model_rerouted'", (task["id"],),
    )["n"]

    with pytest.raises(EngineError) as denied:
        stack.engine.reroute_requirement_graph_node(
            task["id"], node_id, "gpt-6.3-astra", "Use only a supported model route.", actor="muse",
        )

    assert denied.value.code == "forbidden"
    after = stack.db.query_one(
        "SELECT status,legacy_stage_config_json FROM nodes WHERE node_id=?", (node_id,),
    )
    assert tuple(after) == tuple(before)
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_model_rerouted'", (task["id"],),
    )["n"] == event_count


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
        "source": "manual_override",
        "reason": "请完成只读审计并提交证据。",
        "previous_status": "succeeded",
        "previous_attempt_id": first["attempt_id"],
        "previous_fence": first["fence"],
        "previous_outcome": "completed",
        "previous_reason": None,
        "previous_attempt_resolution": "verified",
        "rejection_round": None,
        "max_reject_rounds": 2,
        "rejected_artifacts": [],
        "reset_reviews": [],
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
        "source": "manual_override",
        "reason": "Address exactly six findings and preserve the evidence references.",
        "previous_status": "in_review",
        "previous_attempt_id": second["attempt_id"],
        "previous_fence": second["fence"],
        "previous_outcome": "blocked",
        "previous_reason": "acceptance_unconfirmed",
        "previous_attempt_resolution": "verified",
        "rejection_round": None,
        "max_reject_rounds": 2,
        "rejected_artifacts": [],
        "reset_reviews": [],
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


@pytest.mark.parametrize("review_kind", ["agent", "approval", "self"])
def test_on_reject_freezes_full_feedback_and_rejected_attachment(stack, tmp_path, review_kind):
    from worker.prompt import build_graph_prompt
    from worker.worktree import WorktreeHandle

    specs = [{"key": "design"}]
    if review_kind == "self":
        specs[0].update(require_verdict=True, on_reject="")
    else:
        specs.append({
            "key": "review", "dependencies": ("@design",), "require_verdict": True,
            "on_reject": "@design", "kind": review_kind,
            "execution_mode": "interactive" if review_kind == "approval" else "auto",
        })
    task, _ = _root_graph(stack, nodes=specs)
    tid = task["id"]
    design_id = f"node:{tid}:design"
    first = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    attachment = stack.engine.upload_requirement_graph_node_evidence(
        tid, design_id, first["attempt_id"], first["fence"], "osaka-a1-01",
        AttachmentUpload(filename="design.html", content_base64=base64.b64encode(b"old design").decode()),
    )
    feedback = "修复三个反例；禁止只改归属。\n" + "完整反馈，不可截断。\n" * 200 + "反馈全文结束。"

    def reject(design, text):
        if review_kind == "self":
            review = design
        else:
            stack.engine.finish_requirement_graph_node(
                tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "design delivered",
            )
            if review_kind == "approval":
                return stack.engine.decide_requirement_graph_approval(
                    tid, f"node:{tid}:review", approved=False, note=text,
                )
            review = stack.engine.claim_requirement_graph_node(
                tid, f"node:{tid}:review", "osaka-a1-01",
            )
        stack.engine.finish_requirement_graph_node(
            tid, review["node_id"], review["attempt_id"], review["fence"],
            "osaka-a1-01", text, verdict="changes_requested",
        )
        return review

    review = reject(first, feedback)
    second = stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
    assert second is not None and second["node_id"] == design_id
    assert second["input_digest"] != first["input_digest"]
    context = second["node"]["rework_feedback"]
    assert context["source"] == "on_reject"
    assert context["reason"] == feedback
    assert context["verdict"] == "changes_requested"
    assert context["review_attempt_id"] == review["attempt_id"]
    assert context["rejection_round"] == 1
    assert context["max_reject_rounds"] == 2
    assert context["previous_attempt_id"] == first["attempt_id"]
    assert context["rejected_artifacts"] == [{
        "id": attachment["id"], "sha256": attachment["sha256"], "name": "design.html",
        "node_id": design_id, "attempt_id": first["attempt_id"],
    }]
    frozen = json.loads(stack.db.query_one(
        "SELECT session_ref_json FROM attempt_history WHERE attempt_id=?", (second["attempt_id"],),
    )["session_ref_json"])
    assert frozen["rework_feedback"] == context
    view = stack.engine.get_my_requirement_graph_node(
        tid, design_id, second["attempt_id"], second["fence"], "osaka-a1-01",
    )
    assert view["node"]["rework_feedback"] == context
    assert view["attempt"]["input_digest"] == second["input_digest"]
    prompt = build_graph_prompt(
        {**second["task"], "description": "Long original context.\n" * 200},
        second["node"], WorktreeHandle(workdir=tmp_path, repo_path=None, is_git=False, branch_name=None),
        attempt_id=second["attempt_id"], fence=second["fence"], worker_id="osaka-a1-01",
    )
    assert prompt.index("CURRENT CODE INPUT") < prompt.index("REWORK REQUIRED")
    assert prompt.index("REWORK REQUIRED") < prompt.index("Task context")
    assert prompt.index(feedback) < prompt.index("Task context") < prompt.index("Node instruction")
    assert "Rework round 1 of 2" in prompt
    assert "Do not resubmit or restore the previous delivery unchanged" in prompt
    assert attachment["id"] in prompt and attachment["sha256"] in prompt

    # A harness failure retries the same frozen rejection, not the failed retry's artifacts.
    stack.engine.report_requirement_graph_node_result(
        tid, design_id, second["attempt_id"], second["fence"], "osaka-a1-01",
        exit_code=1, summary="harness usage limit",
    )
    retry = stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
    assert retry["node"]["rework_feedback"] == context
    assert retry["input_digest"] == second["input_digest"]
    reject(retry, feedback + "\n追加：日期必须用本地日历日。")
    third = stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
    assert third["node"]["rework_feedback"]["rejection_round"] == 2
    assert third["node"]["rework_feedback"]["reason"] == feedback + "\n追加：日期必须用本地日历日。"
    assert third["input_digest"] != second["input_digest"]


@pytest.mark.parametrize("review_kind", ["agent", "approval"])
def test_legacy_cross_node_rejection_resolves_target_attempt_and_artifacts(stack, review_kind):
    specs = [
        {"key": "design"},
        {"key": "review", "dependencies": ("@design",), "require_verdict": True,
         "on_reject": "@design", "kind": review_kind,
         "execution_mode": "interactive" if review_kind == "approval" else "auto"},
    ]
    task, _ = _root_graph(stack, nodes=specs)
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    attachment = stack.engine.upload_requirement_graph_node_evidence(
        tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01",
        AttachmentUpload(filename="legacy-design.html", content_base64=base64.b64encode(b"old design").decode()),
    )
    stack.engine.finish_requirement_graph_node(
        tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "design delivered",
    )
    if review_kind == "approval":
        stack.engine.decide_requirement_graph_approval(
            tid, review_id, approved=False, note="Add the omitted states.",
        )
    else:
        review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
        stack.engine.finish_requirement_graph_node(
            tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
            "Add the omitted states.", verdict="changes_requested",
        )
    rejection = stack.db.query_one(
        "SELECT id,payload_json,created_at FROM task_events WHERE task_id=? "
        "AND event_type=? ORDER BY id DESC LIMIT 1",
        (tid, "requirement_graph_approval_rejected" if review_kind == "approval"
         else "requirement_graph_node_rejected"),
    )
    legacy_payload = json.loads(rejection["payload_json"])
    review_attempt_id = legacy_payload["attempt_id"]
    for key in (
        "rework_target_node_id", "rework_target_previous_status", "rework_target_attempt_id",
        "rework_target_fence", "rework_target_outcome", "rejected_artifacts",
    ):
        legacy_payload.pop(key, None)
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE task_events SET payload_json=? WHERE id=?",
            (canonical_json(legacy_payload), rejection["id"]),
        )
        conn.execute(
            "INSERT INTO artifacts(artifact_id,task_id,requirement_id,node_id,attempt_id,"
            "name,media_type,size_bytes,sha256,uri,legacy,created_at) "
            "VALUES (?,?,?,?,?,'late.html','text/html',4,?,'/late',0,?)",
            (f"late-{uuid4().hex}", tid, f"req:{tid}", design_id, design["attempt_id"],
             "f" * 64, iso(now_dt() + timedelta(days=1))),
        )
    settled_target = stack.db.query_one(
        "SELECT created_at,finished_at FROM attempt_history WHERE attempt_id=?",
        (design["attempt_id"],),
    )
    assert settled_target["created_at"] <= rejection["created_at"]
    assert settled_target["finished_at"] <= rejection["created_at"]

    second = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    rework = stack.engine.get_my_requirement_graph_node(
        tid, design_id, second["attempt_id"], second["fence"], "osaka-a1-01",
    )["node"]["rework_feedback"]
    assert review_attempt_id != design["attempt_id"]
    assert rework["previous_attempt_id"] == design["attempt_id"]
    assert rework["previous_fence"] == design["fence"]
    assert rework["previous_outcome"] == "completed"
    assert rework["previous_attempt_resolution"] == "verified"
    assert rework["rework_trigger_status"] == "unknown"
    assert rework["rejected_artifacts"] == [{
        "id": attachment["id"], "sha256": attachment["sha256"], "name": "legacy-design.html",
        "node_id": design_id, "attempt_id": design["attempt_id"],
    }]


def test_legacy_self_rejection_resolves_its_own_attempt(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "review", "require_verdict": True, "on_reject": ""},
    ])
    tid = task["id"]
    review_id = f"node:{tid}:review"
    first = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    attachment = stack.engine.upload_requirement_graph_node_evidence(
        tid, review_id, first["attempt_id"], first["fence"], "osaka-a1-01",
        AttachmentUpload(filename="self-review.md", content_base64=base64.b64encode(b"initial review").decode()),
    )
    stack.engine.finish_requirement_graph_node(
        tid, review_id, first["attempt_id"], first["fence"], "osaka-a1-01",
        "Revise this review.", verdict="changes_requested",
    )
    rejection = stack.db.query_one(
        "SELECT id,payload_json,created_at FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_rejected' ORDER BY id DESC LIMIT 1", (tid,),
    )
    legacy_payload = json.loads(rejection["payload_json"])
    for key in (
        "rework_target_node_id", "rework_target_previous_status", "rework_target_attempt_id",
        "rework_target_fence", "rework_target_outcome", "rejected_artifacts",
    ):
        legacy_payload.pop(key, None)
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE task_events SET payload_json=? WHERE id=?",
            (canonical_json(legacy_payload), rejection["id"]),
        )
    settled_self = stack.db.query_one(
        "SELECT created_at,finished_at FROM attempt_history WHERE attempt_id=?",
        (first["attempt_id"],),
    )
    assert settled_self["created_at"] <= rejection["created_at"]
    assert settled_self["finished_at"] <= rejection["created_at"]

    second = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    rework = stack.engine.get_my_requirement_graph_node(
        tid, review_id, second["attempt_id"], second["fence"], "osaka-a1-01",
    )["node"]["rework_feedback"]
    assert rework["previous_attempt_id"] == first["attempt_id"]
    assert rework["previous_fence"] == first["fence"]
    assert rework["previous_outcome"] == "rejected"
    assert rework["previous_attempt_resolution"] == "verified"
    assert rework["rework_trigger_status"] == "verified_triggered"
    assert rework["rejected_artifacts"] == [{
        "id": attachment["id"], "sha256": attachment["sha256"], "name": "self-review.md",
        "node_id": review_id, "attempt_id": first["attempt_id"],
    }]


def test_legacy_cross_node_rejection_without_target_attempt_is_explicitly_missing(stack, tmp_path):
    from worker.prompt import build_graph_prompt
    from worker.worktree import WorktreeHandle

    task, _ = _root_graph(stack, nodes=[
        {"key": "design"},
        {"key": "review", "require_verdict": True, "on_reject": "@design"},
    ])
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        "No design was submitted.", verdict="changes_requested",
    )
    rejection = stack.db.query_one(
        "SELECT id,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_rejected' ORDER BY id DESC LIMIT 1", (tid,),
    )
    legacy_payload = json.loads(rejection["payload_json"])
    for key in (
        "rework_target_node_id", "rework_target_previous_status", "rework_target_attempt_id",
        "rework_target_fence", "rework_target_outcome", "rejected_artifacts",
    ):
        legacy_payload.pop(key, None)
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE task_events SET payload_json=? WHERE id=?",
            (canonical_json(legacy_payload), rejection["id"]),
        )

    next_attempt = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    view = stack.engine.get_my_requirement_graph_node(
        tid, design_id, next_attempt["attempt_id"], next_attempt["fence"], "osaka-a1-01",
    )
    rework = view["node"]["rework_feedback"]
    assert rework["review_attempt_id"] == review["attempt_id"]
    assert rework["previous_attempt_id"] is None
    assert rework["previous_fence"] is None
    assert rework["previous_outcome"] is None
    assert rework["previous_attempt_resolution"] == "missing"
    assert rework["previous_attempt_missing_reason"] == "no_target_attempt_before_rejection"
    assert rework["rejected_artifacts"] == []
    prompt = build_graph_prompt(
        {"id": tid, "title": "legacy rejection", "description": ""}, view["node"],
        WorktreeHandle(workdir=tmp_path, repo_path=None, is_git=False, branch_name=None),
        attempt_id=next_attempt["attempt_id"], fence=next_attempt["fence"], worker_id="osaka-a1-01",
    )
    assert "Previous target attempt resolution: missing (no_target_attempt_before_rejection)" in prompt
    assert "do not attribute any artifact to an unverified attempt" in prompt


def test_legacy_rejection_does_not_reuse_attempt_finished_after_rejection(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "design"},
        {"key": "review", "require_verdict": True, "on_reject": "@design"},
    ])
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    earlier_design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, design_id, earlier_design["attempt_id"], earlier_design["fence"],
        "osaka-a1-01", "Earlier settled design.",
    )
    with stack.db.transaction() as conn:
        conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (design_id,))
    design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    attachment = stack.engine.upload_requirement_graph_node_evidence(
        tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01",
        AttachmentUpload(filename="in-progress.html", content_base64=base64.b64encode(b"draft").decode()),
    )
    review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        "Revise the in-progress delivery.", verdict="changes_requested",
    )
    rejection = stack.db.query_one(
        "SELECT id,created_at,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_rejected' ORDER BY id DESC LIMIT 1", (tid,),
    )
    # The target was running at the exact rejection time. Its later completion
    # must not make it look settled in the persisted historical event.
    settled_after_rejection = iso(now_dt() + timedelta(seconds=5))
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE attempt_history SET outcome='completed',lease_expires_at=NULL,finished_at=? "
            "WHERE attempt_id=? AND outcome='running'",
            (settled_after_rejection, design["attempt_id"]),
        )
        conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (design_id,))
    attempt = stack.db.query_one(
        "SELECT created_at,finished_at FROM attempt_history WHERE attempt_id=?",
        (design["attempt_id"],),
    )
    assert attempt["created_at"] < rejection["created_at"] < attempt["finished_at"]
    assert earlier_design["attempt_id"] != design["attempt_id"]
    payload = json.loads(rejection["payload_json"])
    assert payload["on_reject"] == design_id
    assert "rework_target_attempt_id" not in payload

    with stack.db.read_snapshot():
        feedback = stack.engine._latest_graph_node_rework_feedback_locked(
            stack.db._conn, tid, design_id,
        )
    assert feedback["previous_attempt_id"] is None
    assert feedback["previous_attempt_resolution"] == "blocked"
    assert feedback["previous_attempt_missing_reason"] == "target_attempt_was_not_settled_at_rejection"
    assert feedback["rework_trigger_status"] == "not_triggered"
    assert attachment["id"] not in {item["id"] for item in feedback["rejected_artifacts"]}


@pytest.mark.parametrize("self_reject", [False, True], ids=["cross-node", "self"])
def test_legacy_rejection_with_missing_finished_at_fails_closed(stack, self_reject):
    nodes = ([{"key": "review", "require_verdict": True, "on_reject": ""}]
             if self_reject else [
                 {"key": "design"},
                 {"key": "review", "require_verdict": True, "on_reject": "@design"},
             ])
    task, root = _root_graph(stack, nodes=nodes)
    tid = task["id"]
    review_id = f"node:{tid}:review"
    design_id = review_id if self_reject else f"node:{tid}:design"
    now = now_iso()
    target_attempt_id = f"legacy-target-{uuid4().hex}"
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO attempt_history(attempt_id,task_id,requirement_id,node_id,ordinal,"
            "owner_kind,owner_id,executor,started_at,lease_expires_at,finished_at,outcome,verdict,"
            "permissions_snapshot_json,capabilities_snapshot_json,input_digest,previous_attempt_id,"
            "session_ref_json,created_at) VALUES (?,?,?,?,1,'agent','legacy-agent','codex',?,NULL,"
            "NULL,'completed',NULL,'[]','[]',?,NULL,'{}',?)",
            (target_attempt_id, tid, root, design_id, now, "a" * 64, now),
        )
        conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (design_id,))
    rejection_time = iso(now_dt() + timedelta(seconds=1))
    stack.db.add_event(
        tid, "worker:legacy", "requirement_graph_node_rejected", "legacy rejection",
        {"node_id": design_id if self_reject else review_id,
         "attempt_id": target_attempt_id if self_reject else "legacy-review-attempt",
         "on_reject": design_id,
         "verdict": "changes_requested"}, created_at=rejection_time,
    )
    with stack.db.read_snapshot():
        feedback = stack.engine._latest_graph_node_rework_feedback_locked(
            stack.db._conn, tid, design_id,
        )
    assert feedback["previous_attempt_id"] is None
    assert feedback["previous_attempt_resolution"] == "blocked"
    assert feedback["previous_attempt_missing_reason"] == (
        "self_rejected_attempt_not_settled_at_rejection" if self_reject
        else "target_attempt_was_not_settled_at_rejection"
    )
    assert feedback["rework_trigger_status"] == "not_triggered"
    assert feedback["rejected_artifacts"] == []


def test_legacy_cross_node_rejection_with_ambiguous_target_attempt_is_blocked(stack, monkeypatch):
    task, _ = _root_graph(stack, nodes=[
        {"key": "design"},
        {"key": "review", "require_verdict": True, "on_reject": "@design"},
    ])
    import server.db as db_module
    import server.engine as engine_module
    fixed_datetime = now_dt()
    monkeypatch.setattr(engine_module, "now_dt", lambda: fixed_datetime)
    monkeypatch.setattr(db_module, "now_dt", lambda: fixed_datetime)
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    first = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, design_id, first["attempt_id"], first["fence"], "osaka-a1-01", "design delivered",
    )
    review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        "The design needs another pass.", verdict="changes_requested",
    )
    second = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, design_id, second["attempt_id"], second["fence"], "osaka-a1-01", "retry delivered",
    )
    rejection = stack.db.query_one(
        "SELECT id,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_rejected' ORDER BY id DESC LIMIT 1", (tid,),
    )
    legacy_payload = json.loads(rejection["payload_json"])
    for key in (
        "rework_target_node_id", "rework_target_previous_status", "rework_target_attempt_id",
        "rework_target_fence", "rework_target_outcome", "rejected_artifacts",
    ):
        legacy_payload.pop(key, None)
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE task_events SET payload_json=? WHERE id=?",
            (canonical_json(legacy_payload), rejection["id"]),
        )
    with stack.db.read_snapshot():
        # Simulate a pre-upgrade history where two settled target attempts have
        # the same timestamp and the rejection carries no frozen target id.
        feedback = stack.engine._latest_graph_node_rework_feedback_locked(
            stack.db._conn, tid, design_id,
        )
    assert feedback["previous_attempt_id"] is None
    assert feedback["previous_attempt_resolution"] == "blocked"
    assert feedback["previous_attempt_missing_reason"] == "ambiguous_target_attempt_at_rejection"
    assert feedback["rejected_artifacts"] == []


def _held_readonly_review(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "design"},
        {"key": "review", "dependencies": ("@design",), "require_verdict": True,
         "on_reject": "@design", "permissions": [
             "task.claim", "task.submit", "code.read", "project.view",
         ]},
    ])
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "design delivered",
    )
    review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        "Please add a missing state.", verdict="blocked",
    )
    return tid, design_id, review_id, review


def _append_historical_review_attempt(
    stack, tid, review_id, previous_attempt_id, permissions_snapshot, *, executor="codex",
):
    node = next(item for item in stack.engine._graph_nodes(stack.db._conn, tid)
                if item["node_id"] == review_id)
    timestamp = now_iso()
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO attempt_history(attempt_id,task_id,requirement_id,node_id,ordinal,"
            "owner_kind,owner_id,executor,started_at,lease_expires_at,finished_at,outcome,verdict,"
            "permissions_snapshot_json,capabilities_snapshot_json,input_digest,previous_attempt_id,"
            "session_ref_json,created_at) VALUES (?,?,?,?,?,'agent',?,?,?,NULL,?,'blocked',"
            "'blocked',?,'[]',?,?,?,?)",
            (f"legacy-{uuid4().hex}", tid, node["requirement_id"], review_id, 2,
             "legacy-agent", executor, timestamp, timestamp,
             permissions_snapshot if isinstance(permissions_snapshot, str)
             else canonical_json(permissions_snapshot), "a" * 64, previous_attempt_id,
             "{}", timestamp),
        )


@pytest.mark.parametrize("permission", ["task.create", "task.cancel", "task.assign"])
@pytest.mark.parametrize("source", ["required", "ceiling", "historical_effective"])
def test_manual_reopen_rejects_review_with_any_non_allowlisted_permission(
    stack, permission, source,
):
    tid, design_id, review_id, review = _held_readonly_review(stack)
    node = stack.engine._graph_nodes(stack.db._conn, tid)
    review_node = next(item for item in node if item["node_id"] == review_id)
    required = set(review_node["required_permissions"])
    ceiling = set(review_node["session_permissions_max"])
    if source == "required":
        required.add(permission)
        ceiling.add(permission)
    elif source == "ceiling":
        ceiling.add(permission)

    with stack.db.transaction() as conn:
        if source == "historical_effective":
            old_snapshot = json.loads(conn.execute(
                "SELECT permissions_snapshot_json FROM attempt_history WHERE attempt_id=?",
                (review["attempt_id"],),
            ).fetchone()["permissions_snapshot_json"])
            old_snapshot.append(permission)
            _append_historical_review_attempt(
                stack, tid, review_id, review["attempt_id"], old_snapshot,
            )
        else:
            conn.execute(
                "UPDATE nodes SET required_permissions_json=?,session_permissions_max_json=? "
                "WHERE task_id=? AND node_id=?",
                (canonical_json(sorted(required)), canonical_json(sorted(ceiling)), tid, review_id),
            )

    with pytest.raises(EngineError) as denied:
        stack.engine.request_rework(tid, "revise after review", actor="muse", node_id=design_id)
    assert denied.value.code == "state_conflict"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (design_id,),
    )["status"] == "succeeded"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened'", (tid,),
    )["n"] == 0


def test_manual_reopen_fails_closed_when_review_permissions_history_is_unknown(stack):
    tid, design_id, review_id, review = _held_readonly_review(stack)
    with stack.db.transaction() as conn:
        _append_historical_review_attempt(
            stack, tid, review_id, review["attempt_id"], "not-json",
        )
    with pytest.raises(EngineError) as denied:
        stack.engine.request_rework(tid, "revise after review", actor="muse", node_id=design_id)
    assert denied.value.code == "state_conflict"


def test_manual_reopen_fails_closed_when_dot_oauth_scope_history_is_not_frozen(stack):
    tid, design_id, review_id, review = _held_readonly_review(stack)
    permissions = json.loads(stack.db.query_one(
        "SELECT permissions_snapshot_json FROM attempt_history WHERE attempt_id=?",
        (review["attempt_id"],),
    )["permissions_snapshot_json"])
    _append_historical_review_attempt(
        stack, tid, review_id, review["attempt_id"], permissions, executor="dot",
    )
    with pytest.raises(EngineError) as denied:
        stack.engine.request_rework(tid, "revise after review", actor="muse", node_id=design_id)
    assert denied.value.code == "state_conflict"


def test_manual_reopen_allows_an_ordinary_readonly_verdict_review(stack):
    tid, design_id, review_id, _ = _held_readonly_review(stack)
    result = stack.engine.request_rework(
        tid, "revise after review", actor="muse", node_id=design_id,
    )
    assert result["graph_rework"]["reset_review_node_ids"] == [review_id]
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (review_id,),
    )["status"] == "pending"


def _finish_graph_writer(stack, task_id, key, sha, *, missing_branch=False, node_id=None):
    node_id = node_id or f"node:{task_id}:{key}"
    claim = stack.engine.claim_requirement_graph_node(task_id, node_id, "osaka-a1-01")
    branch = graph_attempt_branch(task_id, node_id, claim["attempt_id"])
    stack.engine.finish_requirement_graph_node(
        task_id, node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01", "writer finished",
        session_ref={"commit_sha": sha, "published_branch": None if missing_branch else branch,
                     "observed_head": next((item["commit_sha"] for item in claim["upstream_artifacts"]), None)},
    )
    return {
        "repo": "agent-todo", "node_id": node_id, "attempt_id": claim["attempt_id"],
        "fence": claim["fence"], "branch_name": branch, "commit_sha": sha,
    }


def test_graph_freezes_writer_identity_through_readonly_and_approval(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "dev", "permission_mode": "workspace-write"},
        {"key": "test", "dependencies": ("@dev",)},
        {"key": "human", "dependencies": ("@test",), "kind": "approval",
         "execution_mode": "interactive", "required_gate": True, "workspace_policy": "none"},
        {"key": "deploy", "dependencies": ("@human",), "permission_mode": "workspace-write",
         "workspace_policy": "isolated_checkout", "code_input": {"from_node": "dev"}},
    ])
    tid = task["id"]
    expected = _finish_graph_writer(stack, tid, "dev", "a" * 40)
    test_id, human_id, deploy_id = [f"node:{tid}:{key}" for key in ("test", "human", "deploy")]
    test = stack.engine.claim_requirement_graph_node(tid, test_id, "osaka-a1-01")
    assert test["upstream_artifacts"] == [expected]
    stack.engine.finish_requirement_graph_node(
        tid, test_id, test["attempt_id"], test["fence"], "osaka-a1-01", "tests passed",
        session_ref={"commit_sha": "c" * 40, "published_branch": "fake",
                     "upstream_artifacts": [], "observed_head": expected["commit_sha"]},
    )
    assert stack.engine.list_ready_requirement_nodes(tid) == []
    with pytest.raises(EngineError):
        stack.engine.decide_requirement_graph_approval(tid, human_id, approved=True, actor="muse")
    decision = stack.engine.decide_requirement_graph_approval(tid, human_id, approved=True)
    assert decision["verdict"] == "approved"
    deploy = stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
    assert deploy["node_id"] == deploy_id
    assert deploy["upstream_artifacts"] == [expected]
    view = stack.engine.get_my_requirement_graph_node(
        tid, deploy_id, deploy["attempt_id"], deploy["fence"],
    )
    assert view["upstream_artifacts"] == [expected]
    assert view["node"]["depends_on"] == [human_id]
    assert view["attempt"]["input_digest"] == deploy["input_digest"]

    graph = stack.engine.get_requirement_graph_state(tid)["graph"]
    manifest_sha = graph["requirements"][0]["manifest_sha256"]
    nodes = {node["node_id"]: node for node in graph["nodes"]}
    for attempt in graph["attempt_history"]:
        if attempt["node_id"] == expected["node_id"]:
            continue
        assert attempt["session_ref"]["upstream_artifacts"] == [expected]
        current_delivery = TaskEngine._graph_current_delivery([expected])
        assert attempt["session_ref"]["current_delivery"] == current_delivery
        node = nodes[attempt["node_id"]]
        assert attempt["input_digest"] == TaskEngine._graph_node_input_digest(
            manifest_sha, node, upstream_artifacts=[expected], current_delivery=current_delivery,
        )
        changed_delivery = {**expected, "commit_sha": "b" * 40}
        assert attempt["input_digest"] != TaskEngine._graph_node_input_digest(
            manifest_sha, node, upstream_artifacts=[changed_delivery],
            current_delivery=TaskEngine._graph_current_delivery([changed_delivery]),
        )
    with pytest.raises(sqlite3.IntegrityError, match="only permits lease renewal"):
        with stack.db.transaction() as conn:
            conn.execute(
                "UPDATE attempt_history SET session_ref_json='{}' WHERE attempt_id=?",
                (deploy["attempt_id"],),
            )


def test_downstream_claim_binds_latest_delivery_without_rewriting_authored_sha_text(stack, tmp_path):
    first_sha = "a" * 40
    second_sha = "b" * 40
    first_short_sha = first_sha[:12]
    task, _ = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write", "require_code_delivery": True},
        {
            "key": "independent_test", "dependencies": ("@writer",),
            "instruction": f"Rerun against the current delivery; the previous run used {first_sha}.",
            "acceptance": f"Report the current delivery and retain prior reference {first_short_sha}.",
            "require_verdict": True, "on_reject": "@writer",
        },
        {
            "key": "cue_verify", "dependencies": ("@writer",),
            "instruction": f"Verify the current delivery; the earlier run referenced {first_sha}.",
            "acceptance": f"Confirm the checked-out delivery and note {first_short_sha} as history.",
        },
    ])
    task_id = task["id"]
    task_description = (
        f"Earlier handoff recorded full SHA {first_sha} and abbreviated SHA {first_short_sha}."
    )
    stack.db.update_task(task_id, description=task_description)
    test_id = f"node:{task_id}:independent_test"
    cue_id = f"node:{task_id}:cue_verify"

    first_delivery = _finish_graph_writer(stack, task_id, "writer", first_sha)
    first_test = stack.engine.claim_requirement_graph_node(
        task_id, test_id, "osaka-a1-01",
    )
    assert first_test["upstream_artifacts"] == [first_delivery]
    stack.engine.finish_requirement_graph_node(
        task_id, test_id, first_test["attempt_id"], first_test["fence"],
        "osaka-a1-01", f"Revise the work because the test used {first_sha}.",
        verdict="changes_requested",
        session_ref={"observed_head": first_sha},
    )

    second_delivery = _finish_graph_writer(stack, task_id, "writer", second_sha)
    assert second_delivery["commit_sha"] == second_sha
    first_attempt_ref = json.loads(stack.db.query_one(
        "SELECT session_ref_json FROM attempt_history WHERE attempt_id=?",
        (first_test["attempt_id"],),
    )["session_ref_json"])
    assert first_attempt_ref["current_delivery"] == TaskEngine._graph_current_delivery([first_delivery])
    assert first_attempt_ref["upstream_artifacts"] == [first_delivery]

    # Preserve a prior rework instruction as historical audit data. The next
    # claim must project it against the newest successful writer delivery.
    stale_feedback = f"The previous test was pinned to {first_sha}; rerun it."
    stack.db.add_event(
        task_id, "muse", "requirement_graph_node_reopened", stale_feedback,
        {
            "source": "manual_override",
            "node_id": test_id,
            "reason": stale_feedback,
            "previous_status": "pending",
            "previous_attempt_id": first_test["attempt_id"],
            "previous_fence": first_test["fence"],
            "previous_outcome": "rejected",
            "rejection_round": None,
            "max_reject_rounds": 2,
            "rejected_artifacts": [],
            "reset_reviews": [{"node_id": "review-history", "reason": stale_feedback}],
        },
    )

    refreshed = stack.engine.claim_requirement_graph_node(
        task_id, test_id, "osaka-a1-01",
    )
    assert refreshed["node_id"] == test_id
    assert refreshed["upstream_artifacts"] == [second_delivery]
    expected_current_delivery = TaskEngine._graph_current_delivery([second_delivery])
    assert refreshed["current_delivery"] == expected_current_delivery
    assert refreshed["node_input"]["instruction"] == (
        f"Rerun against the current delivery; the previous run used {first_sha}."
    )
    assert refreshed["node_input"]["acceptance"] == (
        f"Report the current delivery and retain prior reference {first_short_sha}."
    )
    feedback = refreshed["rework_feedback"]
    assert feedback["reason"] == stale_feedback
    assert feedback["reset_reviews"][0]["reason"] == stale_feedback
    refreshed_view = stack.engine.get_my_requirement_graph_node(
        task_id, test_id, refreshed["attempt_id"], refreshed["fence"], "osaka-a1-01",
    )
    assert refreshed_view["node"]["instruction"] == refreshed["node_input"]["instruction"]
    assert refreshed_view["node"]["rework_feedback"] == feedback
    assert refreshed_view["current_delivery"] == expected_current_delivery
    assert refreshed_view["attempt"]["session_ref"]["current_delivery"] == expected_current_delivery

    # A downstream Node with no prior attempt also binds only the new delivery.
    cue = stack.engine.claim_requirement_graph_node(task_id, cue_id, "osaka-a1-01")
    cue_view = stack.engine.get_my_requirement_graph_node(
        task_id, cue_id, cue["attempt_id"], cue["fence"], "osaka-a1-01",
    )
    assert cue["upstream_artifacts"] == [second_delivery]
    assert cue["current_delivery"] == expected_current_delivery
    assert cue_view["current_delivery"] == expected_current_delivery
    assert cue_view["node"]["instruction"].endswith(first_sha + ".")
    assert cue_view["node"]["acceptance"].endswith(first_short_sha + " as history.")

    from worker.adapters.cue_webhook import build_cloudevents_payload
    from worker.prompt import build_graph_prompt
    from worker.worktree import WorktreeHandle

    cue_task = {
        **stack.db.get_task(task_id),
        "current_stage": "cue_verify",
        "permission_mode": cue["permission_mode"],
        "_graph_execution": {
            "node_id": cue["node_id"], "attempt_id": cue["attempt_id"],
            "fence": cue["fence"], "worker_id": cue["worker_id"],
            "upstream_artifacts": cue["upstream_artifacts"],
            "current_delivery": cue["current_delivery"],
            "upstream_approval_conditions": cue["upstream_approval_conditions"],
        },
    }
    final_prompt = build_graph_prompt(
        cue_task, cue_view["node"],
        WorktreeHandle(
            workdir=tmp_path / "repo", repo_path=tmp_path / "repo",
            branch_name=None, is_git=True,
        ),
        attempt_id=cue["attempt_id"], fence=cue["fence"], worker_id=cue["worker_id"],
    )
    assert f"Checkout commit {second_sha}" in final_prompt
    assert first_sha in final_prompt and first_short_sha in final_prompt
    assert final_prompt.index("CURRENT CODE INPUT") < final_prompt.index("Task context")
    assert "If any prose requires a different checkout" in final_prompt

    payload, payload_bytes = build_cloudevents_payload(
        cue_task, stage="cue_verify", claim_id=cue["attempt_id"],
        dispatch_id=f"agenttodo:{task_id}:cue_verify:{cue['attempt_id']}",
        prompt=final_prompt,
    )
    data = payload["data"]
    assert json.loads(payload_bytes) == payload
    assert data["current_delivery"] == expected_current_delivery
    assert data["upstream_artifacts"] == [second_delivery]
    assert data["description"] == task_description
    assert "current_delivery is the authoritative checkout binding" in data["instructions"]

    stored_attempt = stack.db.query_one(
        "SELECT session_ref_json,input_digest FROM attempt_history WHERE attempt_id=?",
        (refreshed["attempt_id"],),
    )
    stored = json.loads(stored_attempt["session_ref_json"])
    assert stored["upstream_artifacts"] == [second_delivery]
    assert stored["current_delivery"] == expected_current_delivery
    assert stored["node_input"]["instruction"] == refreshed["node_input"]["instruction"]
    assert stored["rework_feedback"] == feedback
    assert stored_attempt["input_digest"] == refreshed["input_digest"]
    graph = stack.engine.get_requirement_graph_state(task_id)["graph"]
    manifest_sha = graph["requirements"][0]["manifest_sha256"]
    expected_digest = TaskEngine._graph_node_input_digest(
        manifest_sha, refreshed_view["node"], feedback, [second_delivery],
        refreshed_view["upstream_approval_conditions"],
        current_delivery=expected_current_delivery,
    )
    assert stored_attempt["input_digest"] == expected_digest

    # Historical events and current attempt prose both stay exact.
    event = stack.db.query_one(
        "SELECT content FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened' ORDER BY id DESC LIMIT 1",
        (task_id,),
    )
    assert event["content"] == stale_feedback


def test_delegated_graph_approval_audit_unlocks_downstream_with_frozen_condition(stack):
    current_sha = "b" * 40
    previous_sha = "a" * 40
    task, _ = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write"},
        {"key": "approval", "kind": "approval", "execution_mode": "interactive",
         "required_gate": True, "workspace_policy": "none", "dependencies": ("@writer",)},
        {"key": "develop", "dependencies": ("@approval",)},
    ])
    task_id = task["id"]
    delivery = _finish_graph_writer(stack, task_id, "writer", current_sha)
    approval_id = f"node:{task_id}:approval"
    develop_id = f"node:{task_id}:develop"
    quote = "ah 页面还没改版，我没有地方审批，你替我批准吧"
    note = f"六视图统一加本地今天，通知不例外；旧评审记录 {previous_sha}（{previous_sha[:12]}）仅作历史。"
    approval_context = stack.engine.get_requirement_graph_state(task_id)["approval_contexts"][approval_id]
    authorization = {
        "authorized_by": "Ning",
        "authorization_quote": quote,
        "authorization_at": now_iso(),
        "authorization_id": "T-714-auth-approved-once",
        "expected_context_digest": approval_context["context_digest"],
    }

    for incomplete_authorization in (
        {},
        {"authorized_by": "Ning"},
        {"authorized_by": "Ning", "authorization_quote": quote},
    ):
        with pytest.raises(EngineError) as missing:
            stack.engine.decide_requirement_graph_approval(
                task_id, approval_id, approved=True, note=note, actor="muse",
                **incomplete_authorization,
            )
        assert missing.value.code == "invalid_arguments"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (approval_id,),
    )["status"] == "in_review"

    decision = stack.engine.decide_requirement_graph_approval(
        task_id, approval_id, approved=True, note=note, actor="muse", **authorization,
    )
    assert decision["verdict"] == "approved"
    with pytest.raises(EngineError) as duplicate:
        stack.engine.decide_requirement_graph_approval(
            task_id, approval_id, approved=True, note=note, actor="muse", **authorization,
        )
    assert duplicate.value.code == "state_conflict"

    event = stack.db.query_one(
        "SELECT actor,event_type,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_approval_delegated_accepted'",
        (task_id,),
    )
    payload = json.loads(event["payload_json"])
    assert event["actor"] == "muse"
    assert payload["delegated"] is True
    assert payload["authorized_by"] == "Ning"
    assert payload["authorization_quote"] == quote
    assert payload["authorization_at"] == authorization["authorization_at"]
    assert payload["authorization_id"] == authorization["authorization_id"]
    assert payload["context_digest"] == approval_context["context_digest"]
    assert payload["note"] == note
    assert payload["operator"] == "muse"

    approval_attempt = stack.db.query_one(
        "SELECT owner_kind,owner_id,executor,finished_at,session_ref_json FROM attempt_history "
        "WHERE attempt_id=?", (decision["attempt_id"],),
    )
    approval_session = json.loads(approval_attempt["session_ref_json"])
    assert (approval_attempt["owner_kind"], approval_attempt["owner_id"],
            approval_attempt["executor"]) == ("orchestrator", "muse", "muse")
    assert approval_session["delegated"] is True
    assert approval_session["authorized_by"] == "Ning"
    assert approval_session["authorization_quote"] == quote
    assert approval_session["authorization_at"] == authorization["authorization_at"]
    assert approval_session["authorization_id"] == authorization["authorization_id"]
    assert approval_session["authorization_context_digest"] == approval_context["context_digest"]
    current_delivery = TaskEngine._graph_current_delivery([delivery])
    assert approval_session["current_delivery"] == current_delivery
    assert "human_principal_source" not in approval_session

    claim = stack.engine.claim_requirement_graph_node(task_id, develop_id, "osaka-a1-01")
    expected_condition = {
        "node_id": approval_id,
        "node_key": "approval",
        "attempt_id": decision["attempt_id"],
        "note": note,
        "decided_at": approval_attempt["finished_at"],
        "delegated": True,
        "authorized_by": "Ning",
        "authorization_at": authorization["authorization_at"],
    }
    condition = claim["upstream_approval_conditions"][0]
    assert condition == expected_condition
    view = stack.engine.get_my_requirement_graph_node(
        task_id, develop_id, claim["attempt_id"], claim["fence"],
    )
    assert view["upstream_approval_conditions"] == [condition]
    assert condition["note"] == note
    assert claim["current_delivery"] == current_delivery
    assert view["current_delivery"] == current_delivery
    requirement = stack.db.query_one(
        "SELECT manifest_sha256 FROM requirements WHERE task_id=? AND depth=0", (task_id,),
    )
    node = next(item for item in stack.engine.get_requirement_graph_state(task_id)["graph"]["nodes"]
                if item["node_id"] == develop_id)
    assert claim["input_digest"] == TaskEngine._graph_node_input_digest(
        requirement["manifest_sha256"], node, upstream_artifacts=[delivery],
        upstream_approval_conditions=[condition], current_delivery=current_delivery,
    )
    assert claim["input_digest"] != TaskEngine._graph_node_input_digest(
        requirement["manifest_sha256"], node,
    )


def test_delegated_graph_approval_rejection_uses_bounded_on_reject_path(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "design", "workspace_policy": "none"},
        {"key": "approval", "kind": "approval", "execution_mode": "interactive",
         "required_gate": True, "require_verdict": True, "on_reject": "@design",
         "max_reject_rounds": 2, "workspace_policy": "none", "dependencies": ("@design",)},
    ])
    task_id = task["id"]
    design_id = f"node:{task_id}:design"
    node_id = f"node:{task_id}:approval"
    design = stack.engine.claim_requirement_graph_node(task_id, design_id, "osaka-a1-01")
    attachment = stack.engine.upload_requirement_graph_node_evidence(
        task_id, design_id, design["attempt_id"], design["fence"], "osaka-a1-01",
        AttachmentUpload(filename="design.html", content_base64=base64.b64encode(b"design").decode()),
    )
    stack.engine.finish_requirement_graph_node(
        task_id, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "Initial design.",
    )
    context = stack.engine.get_requirement_graph_state(task_id)["approval_contexts"][node_id]
    authorization_at = now_iso()
    result = stack.engine.decide_requirement_graph_approval(
        task_id, node_id, approved=False, actor="muse", note="缺少通知视图验收",
        authorized_by="Ning", authorization_quote="请按条件修改",
        authorization_at=authorization_at, authorization_id="T-714-auth-cross-node-reject",
        expected_context_digest=context["context_digest"],
    )
    assert result["verdict"] == "changes_requested"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (design_id,),
    )["status"] == "pending"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,),
    )["status"] == "pending"
    attempt = stack.db.query_one(
        "SELECT outcome,verdict FROM attempt_history WHERE attempt_id=?", (result["attempt_id"],),
    )
    assert (attempt["outcome"], attempt["verdict"]) == ("rejected", "changes_requested")
    event = stack.db.query_one(
        "SELECT payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_approval_rejected'",
        (task_id,),
    )
    payload = json.loads(event["payload_json"])
    assert payload["rejection_round"] == 1
    assert payload["max_reject_rounds"] == 2
    assert payload["on_reject"] == design_id
    assert payload["delegated"] is True
    assert payload["authorization_id"] == "T-714-auth-cross-node-reject"
    assert payload["context_digest"] == context["context_digest"]

    rework = stack.engine.claim_requirement_graph_node(task_id, design_id, "osaka-a1-01")
    feedback = stack.engine.get_my_requirement_graph_node(
        task_id, design_id, rework["attempt_id"], rework["fence"], "osaka-a1-01",
    )["node"]["rework_feedback"]
    assert feedback["review_node_id"] == node_id
    assert feedback["reason"] == "缺少通知视图验收"
    assert feedback["previous_attempt_id"] == design["attempt_id"]
    assert feedback["previous_fence"] == design["fence"]
    assert feedback["rejected_artifacts"] == [{
        "id": attachment["id"], "sha256": attachment["sha256"], "name": "design.html",
        "node_id": design_id, "attempt_id": design["attempt_id"],
    }]


def test_delegated_graph_authorization_is_bound_to_one_approval_visit(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "design", "workspace_policy": "none"},
        {"key": "approval", "kind": "approval", "execution_mode": "interactive",
         "required_gate": True, "require_verdict": True, "on_reject": "@design",
         "max_reject_rounds": 2, "workspace_policy": "none", "dependencies": ("@design",)},
    ])
    task_id = task["id"]
    design_id, approval_id = f"node:{task_id}:design", f"node:{task_id}:approval"
    first_design = stack.engine.claim_requirement_graph_node(task_id, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        task_id, design_id, first_design["attempt_id"], first_design["fence"],
        "osaka-a1-01", "First design.",
    )
    first_context = stack.engine.get_requirement_graph_state(task_id)["approval_contexts"][approval_id]
    first_authorization = {
        "authorized_by": "Ning", "authorization_quote": "Please request this revision.",
        "authorization_at": now_iso(), "authorization_id": "T-714-auth-visit-one",
        "expected_context_digest": first_context["context_digest"],
    }
    stack.engine.decide_requirement_graph_approval(
        task_id, approval_id, approved=False, actor="muse", note="Revise the design.",
        **first_authorization,
    )
    event_count = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task_id,),
    )["n"]

    second_design = stack.engine.claim_requirement_graph_node(task_id, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        task_id, design_id, second_design["attempt_id"], second_design["fence"],
        "osaka-a1-01", "Revised design.",
    )
    second_context = stack.engine.get_requirement_graph_state(task_id)["approval_contexts"][approval_id]
    assert second_context["context_digest"] != first_context["context_digest"]
    before_replay_count = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task_id,),
    )["n"]
    before_attempt_count = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM attempt_history WHERE task_id=?", (task_id,),
    )["n"]
    second_authorization = {
        "authorized_by": "Ning", "authorization_quote": "Approve the revised design.",
        "authorization_at": now_iso(), "authorization_id": "T-714-auth-visit-two",
        "expected_context_digest": second_context["context_digest"],
    }

    for invalid_authorization in (
        {**second_authorization, "authorized_by": "Wally"},
        {**second_authorization, "authorization_at": "2999-01-01T00:00:00+00:00"},
    ):
        with pytest.raises(EngineError) as invalid:
            stack.engine.decide_requirement_graph_approval(
                task_id, approval_id, approved=True, actor="muse", note="Approve the design.",
                **invalid_authorization,
            )
        assert invalid.value.code == "invalid_arguments"
        assert stack.db.query_one(
            "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task_id,),
        )["n"] == before_replay_count
        assert stack.db.query_one(
            "SELECT COUNT(*) AS n FROM attempt_history WHERE task_id=?", (task_id,),
        )["n"] == before_attempt_count
        assert stack.db.query_one(
            "SELECT status FROM nodes WHERE node_id=?", (approval_id,),
        )["status"] == "in_review"

    with pytest.raises(EngineError) as replay:
        stack.engine.decide_requirement_graph_approval(
            task_id, approval_id, approved=True, actor="muse", note="Approve old authorization.",
            **first_authorization,
        )
    assert replay.value.code == "authorization_replayed"
    assert stack.db.query_one("SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task_id,))["n"] == before_replay_count
    assert stack.db.query_one("SELECT COUNT(*) AS n FROM attempt_history WHERE task_id=?", (task_id,))["n"] == before_attempt_count
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (approval_id,),
    )["status"] == "in_review"

    with pytest.raises(EngineError) as stale:
        stack.engine.decide_requirement_graph_approval(
            task_id, approval_id, approved=True, actor="muse", note="Approve the revised design.",
            authorized_by="Ning", authorization_quote="Approve the revised design.",
            authorization_at=now_iso(), authorization_id="T-714-auth-stale-context",
            expected_context_digest=first_context["context_digest"],
        )
    assert stale.value.code == "approval_context_stale"
    assert stack.db.query_one("SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (task_id,))["n"] == before_replay_count
    assert stack.db.query_one("SELECT COUNT(*) AS n FROM attempt_history WHERE task_id=?", (task_id,))["n"] == before_attempt_count

    approved = stack.engine.decide_requirement_graph_approval(
        task_id, approval_id, approved=True, actor="muse", note="Approve the revised design.",
        **second_authorization,
    )
    assert approved["verdict"] == "approved"


def test_delegated_graph_approval_rejects_non_approval_node(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "work", "workspace_policy": "none"},
        {"key": "approval", "kind": "approval", "execution_mode": "interactive",
         "required_gate": True, "workspace_policy": "none", "dependencies": ("@work",)},
    ])
    task_id = task["id"]
    node_id = f"node:{task_id}:work"
    approval_id = f"node:{task_id}:approval"
    authorization = {
        "authorized_by": "Ning", "authorization_quote": "please approve",
        "authorization_at": "2026-12-23T21:36:00+08:00",
        "authorization_id": "T-714-auth-invalid-target",
        "expected_context_digest": "a" * 64,
    }
    with pytest.raises(EngineError) as not_ready:
        stack.engine.decide_requirement_graph_approval(
            task_id, approval_id, approved=True, actor="muse", note="approve", **authorization,
        )
    assert not_ready.value.code == "state_conflict"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (approval_id,),
    )["status"] == "pending"
    with pytest.raises(EngineError) as rejected:
        stack.engine.decide_requirement_graph_approval(
            task_id, node_id, approved=True, actor="muse", note="approve", **authorization,
        )
    assert rejected.value.code == "forbidden"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_id,),
    )["status"] in {"pending", "ready"}


@pytest.mark.parametrize(("sha", "missing_branch"), [(None, False), ("bad", False), ("a" * 40, True)])
def test_graph_missing_delivery_cannot_be_hidden_by_another_writer(stack, sha, missing_branch):
    task, _ = _root_graph(stack, nodes=[
        {"key": "one", "permission_mode": "workspace-write"},
        {"key": "two", "permission_mode": "workspace-write", "dependencies": ("@one",)},
        {"key": "test", "dependencies": ("@two",)},
    ])
    tid = task["id"]
    _finish_graph_writer(stack, tid, "one", "b" * 40)
    _finish_graph_writer(stack, tid, "two", sha, missing_branch=missing_branch)
    assert stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    ) is None
    blocked = stack.db.get_task(tid)
    assert blocked["status"] == "blocked" and blocked["needs_human"]
    assert "delivery SHA for two" in blocked["blocking_question"]
    assert not stack.db.query_one("SELECT 1 FROM attempt_history WHERE node_id=?", (f"node:{tid}:test",))


def test_graph_approval_blocks_missing_delivery_through_non_code_relay(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "dev", "permission_mode": "workspace-write"},
        {"key": "report", "dependencies": ("@dev",), "code_input": "none", "workspace_policy": "none"},
        {"key": "human", "dependencies": ("@report",), "kind": "approval",
         "execution_mode": "interactive", "required_gate": True},
        {"key": "deploy", "dependencies": ("@human",), "code_input": "inherit"},
    ])
    tid = task["id"]
    _finish_graph_writer(stack, tid, "dev", None)
    report = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:report", "osaka-a1-01")
    assert report["upstream_artifacts"] == []
    stack.engine.finish_requirement_graph_node(
        tid, report["node_id"], report["attempt_id"], report["fence"], "osaka-a1-01", "report",
    )
    result = stack.engine.decide_requirement_graph_approval(tid, f"node:{tid}:human", approved=True)
    assert result["verdict"] == "blocked" and result["reason"] == "missing_code_input"
    assert result["task_status"] == "blocked"
    assert stack.engine.list_ready_requirement_nodes(tid) == []
    assert not stack.db.query_one(
        "SELECT 1 FROM attempt_history WHERE node_id IN (?,?)", (f"node:{tid}:human", f"node:{tid}:deploy"),
    )


def test_graph_multiple_code_inputs_require_integration(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "one", "permission_mode": "workspace-write"},
        {"key": "two", "permission_mode": "workspace-write"},
        {"key": "test", "dependencies": ("@one", "@two")},
    ])
    tid = task["id"]
    _finish_graph_writer(stack, tid, "one", "a" * 40)
    _finish_graph_writer(stack, tid, "two", "b" * 40)
    with pytest.raises(EngineError, match="different commits") as error:
        stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:test", "osaka-a1-01")
    assert error.value.code == "ambiguous_code_input"
    assert stack.db.get_task(tid)["status"] == "blocked"


def test_graph_approval_cannot_reuse_tests_after_writer_rework(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "dev", "permission_mode": "workspace-write"},
        {"key": "test", "dependencies": ("@dev",)},
        {"key": "human", "dependencies": ("@test",), "kind": "approval",
         "execution_mode": "interactive", "require_verdict": True, "on_reject": "@dev"},
        {"key": "deploy", "dependencies": ("@human",), "permission_mode": "workspace-write"},
    ])
    tid = task["id"]
    first = _finish_graph_writer(stack, tid, "dev", "a" * 40)
    test = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:test", "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, test["node_id"], test["attempt_id"], test["fence"], "osaka-a1-01", "tests passed",
        session_ref={"observed_head": first["commit_sha"]},
    )
    human = f"node:{tid}:human"
    decision = stack.engine.decide_requirement_graph_approval(tid, human, approved=False, note="fix it")
    assert decision["verdict"] == "changes_requested"
    second = _finish_graph_writer(stack, tid, "dev", "b" * 40)
    assert second["fence"] > first["fence"]
    decision = stack.engine.decide_requirement_graph_approval(tid, human, approved=True)
    assert decision["verdict"] == "blocked" and decision["reason"] == "stale_code_input"
    assert stack.engine.list_ready_requirement_nodes(tid) == []


@pytest.mark.parametrize("observed", [None, "b" * 40])
def test_graph_blocks_unverified_checkout_and_replays_the_same_result(stack, observed):
    task, _ = _root_graph(stack, nodes=[
        {"key": "dev", "permission_mode": "workspace-write"},
        {"key": "test", "dependencies": ("@dev",)},
    ])
    tid = task["id"]
    _finish_graph_writer(stack, tid, "dev", "a" * 40)
    test = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:test", "osaka-a1-01")

    def report():
        return stack.engine.report_requirement_graph_node_result(
            tid, test["node_id"], test["attempt_id"], test["fence"], "osaka-a1-01",
            exit_code=0, summary="claimed success", session_ref={"observed_head": observed},
        )

    assert report()["completion_reason"] == "invalid_code_checkout"
    assert report()["idempotent_replay"] is True
    assert stack.db.get_task(tid)["status"] == "blocked"
    assert "verify checkout HEAD" in stack.db.get_task(tid)["blocking_question"]


def test_pre_upgrade_graph_infers_writer_across_non_code_nodes_without_rewriting_attempts(stack):
    from server.requirement_graph_schema import initialize_requirement_graph_schema

    task, _ = _root_graph(stack, nodes=[
        {"key": "dev", "permission_mode": "workspace-write"},
        {"key": "notes", "dependencies": ("@dev",), "code_input": "none"},
        {"key": "deploy", "dependencies": ("@notes",), "permission_mode": "workspace-write"},
    ])
    tid = task["id"]
    delivery = _finish_graph_writer(stack, tid, "dev", "f" * 40)
    notes = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:notes", "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, notes["node_id"], notes["attempt_id"], notes["fence"], "osaka-a1-01", "notes only",
    )
    with stack.db.transaction() as conn:
        before = conn.execute("SELECT * FROM attempt_history ORDER BY node_id").fetchall()
        conn.execute("ALTER TABLE nodes DROP COLUMN workspace_policy")
        conn.execute("ALTER TABLE nodes DROP COLUMN code_input_json")
        conn.execute("ALTER TABLE nodes DROP COLUMN code_output")
        initialize_requirement_graph_schema(conn)
        initialize_requirement_graph_schema(conn)
        assert conn.execute("SELECT * FROM attempt_history ORDER BY node_id").fetchall() == before
        assert {row["code_output"] for row in conn.execute("SELECT code_output FROM nodes")} == {"auto"}
    deploy = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:deploy", "osaka-a1-01")
    assert deploy["upstream_artifacts"] == [delivery]


def test_graph_code_input_cannot_name_an_unrelated_writer(stack):
    with pytest.raises(EngineError, match="must name an upstream code producer"):
        _root_graph(stack, nodes=[
            {"key": "dev", "permission_mode": "workspace-write"},
            {"key": "other", "permission_mode": "workspace-write"},
            {"key": "test", "dependencies": ("@dev",), "code_input": {"from_node": "other"}},
        ])


def _t704_specs():
    """The old parallel reports, design, developer, test, and deployment shape."""
    write = {
        "permission_mode": "workspace-write", "required_permissions": [*_PERMISSIONS, "code.write"],
        "required_capabilities": _CAPABILITIES,
    }
    return [
        {**write, "node_key": "inventory"},
        {**write, "node_key": "acceptance_criteria"},
        {**write, "node_key": "design", "depends_on": ["inventory", "acceptance_criteria"],
         "code_input": "task_base"},
        {**write, "node_key": "develop", "depends_on": ["design"], "code_input": "task_base",
         "require_code_delivery": True},
        {**write, "node_key": "independent_test", "depends_on": ["develop"]},
        {**write, "node_key": "deploy", "depends_on": ["independent_test"], "code_input": "inherit"},
    ]


def _draft_code_input_graph(stack, specs):
    task = _new_task(stack)
    root = f"req:{task['id']}"
    _insert_requirement(
        stack.db, task["id"], root, status="draft",
        manifest_fields={"source": "direct_v2_test", "plan": task["plan"],
                         "stage_routes": task["stage_routes"]},
    )
    nodes, edges = stack.engine._compile_requirement_node_specs(task["id"], root, specs)
    with stack.db.transaction() as conn:
        for node in nodes:
            stack.engine._insert_graph_node_locked(conn, node)
        stack.engine._insert_graph_dependencies_locked(conn, edges)
    return task, root


@pytest.mark.parametrize("action", ["edit", "seal"])
def test_t704_code_input_shape_is_rejected_before_execution(stack, action):
    task, root = _draft_code_input_graph(stack, _t704_specs())
    before = stack.engine.get_requirement_graph_state(task["id"])
    with pytest.raises(EngineError) as error:
        if action == "seal":
            stack.engine.seal_requirement_graph(task["id"], 0)
        else:
            stack.engine.edit_requirement_graph_draft(task["id"], 0, _t704_specs())
    assert error.value.code == "invalid_code_input"
    conflicts = error.value.context["code_input_preflight"]["conflicts"]
    by_key = {item["node_key"]: item for item in conflicts}
    assert {"design", "develop", "deploy"} <= set(by_key)
    assert {item["node_key"] for item in by_key["design"]["writer_ancestors"]} == {
        "inventory", "acceptance_criteria",
    }
    assert "design" in by_key["design"]["reason"] and "inventory" in by_key["design"]["reason"]
    assert "independent_test" in by_key["deploy"]["reason"]
    assert stack.engine.get_requirement_graph_state(task["id"]) == before
    assert not stack.db.query_one("SELECT 1 FROM requirement_graph_runtime WHERE task_id=?", (task["id"],))


@pytest.mark.parametrize("source", ["auto", "inherit", {"from_node": "writer"}, "task_base"])
def test_code_input_preflight_names_writer_through_non_code_relays(stack, source):
    specs = [
        {"node_key": "writer", "permission_mode": "workspace-write",
         "required_permissions": [*_PERMISSIONS, "code.write"]},
        {"node_key": "report", "depends_on": ["writer"], "workspace_policy": "none", "code_input": "none"},
        {"node_key": "consumer", "depends_on": ["report"], "code_input": source},
    ]
    task, _ = _draft_code_input_graph(stack, specs)
    with pytest.raises(EngineError, match="consumer.*writer") as error:
        stack.engine.seal_requirement_graph(task["id"], 0)
    assert error.value.code == "invalid_code_input"


def _blocked_t704_graph(stack, monkeypatch):
    specs = []
    for spec in _t704_specs():
        specs.append({
            "key": spec["node_key"], "permission_mode": spec["permission_mode"],
            "dependencies": tuple("@" + item for item in spec.get("depends_on", [])),
            "code_input": spec.get("code_input", "auto"),
            "require_code_delivery": spec.get("require_code_delivery", False),
        })
    task, root = _root_graph(stack, nodes=specs)
    # Old workers published even clean report checkouts. These have no registered
    # delivery; the repair must independently verify the no-op remote branches.
    for key in ("inventory", "acceptance_criteria"):
        node_id = f"node:{task['id']}:{key}"
        claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
        stack.engine.upload_requirement_graph_node_evidence(
            task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01",
            AttachmentUpload(filename=f"{key}.md", media_type="text/markdown",
                             content_base64=base64.b64encode(f"{key} report".encode()).decode()),
        )
        stack.engine.finish_requirement_graph_node(
            task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01",
            f"{key} report complete; no repository changes.",
            session_ref={"published_branch": graph_attempt_branch(task["id"], node_id, claim["attempt_id"]),
                         "commit_sha": "a" * 40, "changed_files": []},
        )
    with pytest.raises(EngineError) as error:
        stack.engine.claim_requirement_graph_node(task["id"], f"node:{task['id']}:design", "osaka-a1-01")
    assert error.value.code == "invalid_code_input"
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))
    return task, root


def _t704_code_input_updates():
    return [
        {"node_key": "design", "code_input": "task_base", "code_output": "none"},
        {"node_key": "develop", "code_input": "task_base", "require_code_delivery": True},
        {"node_key": "independent_test", "code_input": {"from_node": "develop"}, "code_output": "none"},
        {"node_key": "deploy", "code_input": "inherit"},
    ]


def test_code_input_preflight_accepts_explicit_non_code_writers_and_requires_inherit_source(stack):
    specs = _t704_specs()
    for spec in specs:
        if spec["node_key"] in {"inventory", "acceptance_criteria", "design", "independent_test"}:
            spec["code_output"] = "none"
        if spec["node_key"] == "independent_test":
            spec["code_input"] = {"from_node": "develop"}
    task, _ = _draft_code_input_graph(stack, specs)
    sealed = stack.engine.seal_requirement_graph(task["id"], 0)
    assert sealed["active"] is True
    assert stack.engine.preflight_requirement_graph_code_inputs(task["id"])["ok"] is True
    empty_task, _ = _draft_code_input_graph(stack, [{"node_key": "consumer", "code_input": "inherit"}])
    with pytest.raises(EngineError, match="consumer.*requires an upstream code producer"):
        stack.engine.seal_requirement_graph(empty_task["id"], 0)


def test_t704_repair_preserves_history_and_resolves_the_entire_code_pipeline(stack, monkeypatch):
    task, _ = _blocked_t704_graph(stack, monkeypatch)
    tid = task["id"]
    before = stack.engine.get_requirement_graph_state(tid)
    attachments = stack.engine.list_attachments(tid)
    assert before["graph"]["deliverables"] == []
    assert before["root_status"] == "needs_review" and before["task_status"] == "blocked"

    repaired = stack.engine.repair_requirement_graph_code_inputs(
        tid, before["revision"], _t704_code_input_updates(),
        reason="Reports and design/test previews are non-code; develop is the first code producer.",
        non_code_succeeded_node_keys=["inventory", "acceptance_criteria"],
    )
    assert repaired["task_status"] == "running" and repaired["revision"] == before["revision"] + 1
    assert repaired["runtime_code_inputs"] == [{"node_key": "design", "ok": True, "upstream_artifacts": []}]
    preflight = repaired["code_input_preflight"]
    assert preflight["ok"] is True
    ancestors = {item["node_key"]: [n["node_key"] for n in item["writer_ancestors"]]
                 for item in preflight["nodes"]}
    assert ancestors["design"] == ancestors["develop"] == []
    assert ancestors["independent_test"] == ancestors["deploy"] == ["develop"]
    assert stack.engine.preflight_requirement_graph_code_inputs(tid) == preflight

    after = stack.engine.get_requirement_graph_state(tid)
    for key in ("attempt_history", "result_summaries", "artifacts", "deliverables"):
        assert after["graph"][key] == before["graph"][key]
    assert stack.engine.list_attachments(tid) == attachments
    for attempt in before["graph"]["attempt_history"]:
        old_result = next(item for item in before["graph"]["result_summaries"]
                          if item["source_attempt_id"] == attempt["attempt_id"])
        replay = stack.engine.finish_requirement_graph_node(
            tid, attempt["node_id"], attempt["attempt_id"], attempt["ordinal"], "osaka-a1-01",
            old_result["summary"], session_ref=attempt["session_ref"]["execution_session_ref"],
        )
        assert replay["idempotent_replay"] is True and replay["node_status"] == "succeeded"
    assert {node["node_key"] for node in stack.engine.list_ready_requirement_nodes(tid)} == {"design"}
    for attachment in attachments:
        data = stack.engine.get_attachment(tid, attachment["id"])
        assert base64.b64decode(data["content_base64"]) == f"{attachment['node_key']} report".encode()

    design = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:design", "osaka-a1-01")
    assert design["upstream_artifacts"] == []
    stack.engine.finish_requirement_graph_node(
        tid, design["node_id"], design["attempt_id"], design["fence"], "osaka-a1-01", "Design preview complete.",
        session_ref={"no_code_changes_verified": True},
    )
    delivery = _finish_graph_writer(stack, tid, "develop", "b" * 40)
    test = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:independent_test", "osaka-a1-01")
    assert test["upstream_artifacts"] == [delivery]
    stack.engine.finish_requirement_graph_node(
        tid, test["node_id"], test["attempt_id"], test["fence"], "osaka-a1-01", "Independent tests passed.",
        session_ref={"observed_head": delivery["commit_sha"], "no_code_changes_verified": True},
    )
    deploy = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:deploy", "osaka-a1-01")
    assert deploy["upstream_artifacts"] == [delivery]
    final = stack.engine.get_requirement_graph_state(tid)
    for key in ("inventory", "acceptance_criteria"):
        old = [attempt for attempt in before["graph"]["attempt_history"] if attempt["node_id"] == f"node:{tid}:{key}"]
        current = [attempt for attempt in final["graph"]["attempt_history"] if attempt["node_id"] == f"node:{tid}:{key}"]
        assert current == old and len(current) == 1
    event = stack.db.query_one(
        "SELECT actor,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_code_input_repaired'", (tid,),
    )
    payload = json.loads(event["payload_json"])
    assert event["actor"] == "muse"
    assert len(payload["no_code_publications"]) == 2
    assert payload["node_changes"]["inventory"]["after"]["code_output"] == "none"


@pytest.mark.parametrize("invalid", ["stale_revision", "partial_fix", "real_code", "remote_moved", "remote_unavailable"])
def test_code_input_repair_fails_atomically_for_unsafe_or_incomplete_changes(stack, monkeypatch, invalid):
    task, _ = _blocked_t704_graph(stack, monkeypatch)
    tid = task["id"]
    before = stack.engine.get_requirement_graph_state(tid)
    question = stack.db.get_task(tid)["blocking_question"]
    revision = before["revision"]
    updates = _t704_code_input_updates()
    if invalid == "stale_revision":
        revision += 1
    elif invalid == "partial_fix":
        updates = updates[:1]
    elif invalid == "real_code":
        monkeypatch.setattr(stack.engine.github, "compare_branches",
                            lambda repo, base, head: BranchComparison(True, "c" * 40, "a" * 40))
    elif invalid == "remote_moved":
        monkeypatch.setattr(stack.engine.github, "compare_branches",
                            lambda repo, base, head: BranchComparison(False, "c" * 40, "c" * 40))
    else:
        def unavailable(*args):
            raise GitHubError("remote evidence unavailable")
        monkeypatch.setattr(stack.engine.github, "compare_branches", unavailable)
    with pytest.raises(EngineError):
        stack.engine.repair_requirement_graph_code_inputs(
            tid, revision, updates, reason="Report-only intent verified.",
            non_code_succeeded_node_keys=["inventory", "acceptance_criteria"],
        )
    assert stack.engine.get_requirement_graph_state(tid) == before
    assert stack.db.get_task(tid)["blocking_question"] == question
    assert not stack.db.query_one(
        "SELECT 1 FROM task_events WHERE task_id=? AND event_type='requirement_graph_code_input_repaired'", (tid,),
    )


def test_task_base_repair_cannot_discard_a_registered_code_delivery(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write", "require_code_delivery": True},
        {"key": "consumer", "dependencies": ("@writer",), "code_input": "task_base"},
    ])
    tid = task["id"]
    _finish_graph_writer(stack, tid, "writer", "b" * 40)
    with pytest.raises(EngineError) as blocked:
        stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:consumer", "osaka-a1-01")
    assert blocked.value.code == "invalid_code_input" and "writer" in str(blocked.value)
    before = stack.engine.get_requirement_graph_state(tid)
    with pytest.raises(EngineError, match="consumer.*writer"):
        stack.engine.repair_requirement_graph_code_inputs(
            tid, before["revision"], [{"node_key": "consumer", "code_input": "task_base"}],
            reason="Attempt to keep task base.",
        )
    with pytest.raises(EngineError, match="writer"):
        stack.engine.repair_requirement_graph_code_inputs(
            tid, before["revision"], [{"node_key": "consumer", "code_input": "task_base"}],
            reason="Attempt to hide a true delivery.", non_code_succeeded_node_keys=["writer"],
        )
    assert stack.engine.get_requirement_graph_state(tid) == before


def test_missing_delivery_stays_blocked_when_repair_cannot_supply_it(stack):
    task, root = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write", "require_code_delivery": True},
        {"key": "consumer", "dependencies": ("@writer",), "code_input": "inherit"},
    ])
    tid = task["id"]
    # Seed a pre-upgrade completed writer that never stored publication proof.
    claim = stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:writer", "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, claim["node_id"], claim["attempt_id"], claim["fence"], "osaka-a1-01", "Old writer result.",
    )
    with stack.db.transaction() as conn:
        conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (claim["node_id"],))
        conn.execute("UPDATE requirements SET status='running' WHERE requirement_id=?", (root,))
        stack.engine._refresh_requirement_graph_locked(conn, tid, root)
    with pytest.raises(EngineError) as blocked:
        stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:consumer", "osaka-a1-01")
    assert blocked.value.code == "missing_code_input"
    before = stack.engine.get_requirement_graph_state(tid)
    result = stack.engine.repair_requirement_graph_code_inputs(
        tid, before["revision"], [{"node_key": "consumer", "code_input": "inherit"}],
        reason="Revalidate a missing-delivery hold.",
    )
    assert result["task_status"] == "blocked"
    assert result["runtime_code_inputs"][0]["reason"] == "missing_code_input"
    assert stack.engine.get_requirement_graph_state(tid)["graph"]["deliverables"] == []
    assert stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"]) is None
    assert "registered delivery for writer" in stack.db.get_task(tid)["blocking_question"]
    assert not stack.db.query_one("SELECT 1 FROM attempt_history WHERE node_id=?", (f"node:{tid}:consumer",))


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


@pytest.mark.parametrize("hold", ["clarification", "blocked_verdict", "rejected_limit"])
def test_request_rework_resets_held_verdict_descendant_and_preserves_history(stack, hold, tmp_path):
    from worker.prompt import build_graph_prompt
    from worker.worktree import WorktreeHandle

    specs = [
        {"key": "design"},
        {"key": "review", "dependencies": ("@design",), "require_verdict": True,
         "on_reject": "@design", "max_reject_rounds": 1},
    ]
    if hold == "clarification":
        specs.extend([
            {"key": "human", "dependencies": ("@review",), "kind": "approval",
             "execution_mode": "interactive", "require_verdict": True},
            {"key": "deploy", "dependencies": ("@human",), "permission_mode": "workspace-write"},
        ])
    task, root = _root_graph(stack, nodes=specs)
    tid = task["id"]
    design_id, review_id = (f"node:{tid}:{key}" for key in ("design", "review"))
    # T-704 shape: one rejection, a rerun which did not fix it, then a held review.
    target_attachments = []
    for round_no in (1, 2):
        design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
        attachment = stack.engine.upload_requirement_graph_node_evidence(
            tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01",
            AttachmentUpload(filename=f"design-{round_no}.html", content_base64="b2xkIGRlc2lnbg=="),
        )
        if round_no == 2:
            target_attachments.append(attachment)
        stack.engine.finish_requirement_graph_node(
            tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "design delivered",
        )
        review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
        if round_no == 2 and hold == "clarification":
            stack.engine.request_requirement_graph_clarification(
                tid, review_id, review["attempt_id"], review["fence"], "same problems twice; stop",
            )
        else:
            stack.engine.finish_requirement_graph_node(
                tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
                "same problems twice; stop", verdict=(
                    "blocked" if round_no == 2 and hold == "blocked_verdict" else "changes_requested"
                ),
            )

    def history(table):
        return [dict(row) for row in stack.db.query_all(f"SELECT * FROM {table} WHERE task_id=?", (tid,))]

    before = {table: history(table) for table in ("attempt_history", "result_summaries", "artifacts")}
    with pytest.raises(EngineError) as forbidden:
        stack.engine.request_rework(tid, "fix the three counterexamples", actor="executor", node_id=design_id)
    assert forbidden.value.code == "forbidden"
    result = stack.engine.request_rework(tid, "fix the three counterexamples", actor="muse", node_id=design_id)
    assert result["status"] == "running"
    assert result["blocking_question"] is None
    assert result["graph_rework"]["reset_review_node_ids"] == [review_id]
    assert stack.db.query_one("SELECT status FROM requirements WHERE requirement_id=?", (root,))["status"] == "running"
    for node_id in (design_id, review_id):
        assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (node_id,))["status"] == "pending"
    assert {table: history(table) for table in before} == before
    audit = json.loads(stack.db.query_one(
        "SELECT payload_json FROM task_events WHERE task_id=? AND event_type='requirement_graph_node_reopened' "
        "ORDER BY id DESC LIMIT 1", (tid,),
    )["payload_json"])
    assert audit["reset_reviews"] == [{
        "node_id": review_id, "previous_status": "blocked" if hold == "rejected_limit" else "in_review",
        "previous_attempt_id": review["attempt_id"], "previous_fence": review["fence"],
        "previous_outcome": "rejected" if hold == "rejected_limit" else "blocked",
        "reason": (
            "Node " + review_id + " is blocked: same problems twice; stop"
            if hold == "blocked_verdict" else "same problems twice; stop"
        ),
        "verdict": "changes_requested" if hold == "rejected_limit" else (
            "blocked" if hold == "blocked_verdict" else None
        ),
        "rejection_round": 2 if hold == "rejected_limit" else None,
        "max_reject_rounds": 1 if hold == "rejected_limit" else None,
    }]
    with pytest.raises(EngineError) as stale:
        stack.engine.renew_requirement_graph_lease(tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01")
    assert stale.value.code == "stale_attempt"
    resumed = stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
    assert resumed["node_id"] == design_id and resumed["fence"] > design["fence"]
    assert resumed["node"]["rework_feedback"]["reason"] == "fix the three counterexamples"
    assert resumed["node"]["rework_feedback"]["source"] == "manual_override"
    assert resumed["node"]["rework_feedback"]["rejection_round"] is None
    assert resumed["node"]["rework_feedback"]["max_reject_rounds"] == 2
    assert resumed["node"]["rework_feedback"]["rejected_artifacts"] == [{
        "id": target_attachments[0]["id"], "sha256": target_attachments[0]["sha256"],
        "name": "design-2.html", "node_id": design_id, "attempt_id": design["attempt_id"],
    }]
    assert resumed["node"]["rework_feedback"]["reset_reviews"] == audit["reset_reviews"]
    prompt = build_graph_prompt(
        resumed["task"], resumed["node"],
        WorktreeHandle(workdir=tmp_path, repo_path=None, is_git=False, branch_name=None),
        attempt_id=resumed["attempt_id"], fence=resumed["fence"], worker_id="osaka-a1-01",
    )
    assert target_attachments[0]["id"] in prompt and target_attachments[0]["sha256"] in prompt
    assert "Reset review history (manual override; automatic rejection limits remain unchanged)" in prompt
    assert review["attempt_id"] in prompt
    if hold == "rejected_limit":
        assert "automatic rejection round 2 of 1" in prompt
    stack.engine.finish_requirement_graph_node(
        tid, design_id, resumed["attempt_id"], resumed["fence"], "osaka-a1-01", "fixed design",
    )
    fresh_review = stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
    assert fresh_review["node_id"] == review_id and fresh_review["fence"] > review["fence"]
    stack.engine.finish_requirement_graph_node(
        tid, review_id, fresh_review["attempt_id"], fresh_review["fence"], "osaka-a1-01", "verified fixes", verdict="approved",
    )
    if hold == "clarification":
        human_id = f"node:{tid}:human"
        assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (human_id,))["status"] == "in_review"
        assert stack.engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"]) is None
        assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (f"node:{tid}:deploy",))["status"] == "pending"


_T704_DEVELOP = "node:cb48eac050e441c0bb02dae9797424fc"
_T704_REVIEW = "node:53c2890bb7ce4dcda2da897c73763f0a"
_T704_TARGET = {"task_id": "T-704", "failed_node_id": _T704_DEVELOP, "downstream_node_id": _T704_REVIEW}


def _prepare_failed_graph_rework_fixture(
    stack, *, reject_target="develop", reviewer_code_output="none",
    reviewer_capabilities=("codex", "macos", "local-dev"), publication_proof=False,
    reviewer_permission_mode="workspace-write", reviewer_session_permissions=None,
    reviewer_session_ref_extra=None, t704=False, no_review=False,
    develop_failed_retries=0,
    reviewer_failed_retries=(),
):
    if t704:
        with stack.db.transaction() as conn:
            conn.execute("INSERT INTO sequences(name,value) VALUES('task',703)")
        reviewer_capabilities = ("server-ops",)
        reviewer_session_permissions = [*_PERMISSIONS, "code.write", "project.view", "code.push"]
    upstream = ["inventory", "acceptance_criteria", "design", "dot_design_review"] if t704 else []
    task, root = _root_graph(stack, max_retries=0, nodes=[
        *[{"key": key} for key in upstream],
        {"key": "prior", "dependencies": tuple(f"@{key}" for key in upstream)},
        {"key": "develop", "id": _T704_DEVELOP if t704 else None,
         "dependencies": ("@prior",), "permission_mode": "workspace-write"},
        {
            "key": "independent_test", "id": _T704_REVIEW if t704 else None,
            "workspace_policy": "isolated_checkout" if t704 else "auto",
            "permissions": reviewer_session_permissions[:-1] if t704 else None,
            "dependencies": ("@develop",),
            "require_verdict": True,
            "on_reject": f"@{reject_target}",
            "permission_mode": reviewer_permission_mode,
            "code_input": {"from_node": "develop"},
            "code_output": reviewer_code_output,
            "capabilities": list(reviewer_capabilities),
            "session_permissions": reviewer_session_permissions,
            "max_reject_rounds": 2,
        },
        {
            "key": "cue_verify", "dependencies": ("@independent_test",),
            "permission_mode": "readonly", "code_input": "auto",
            "code_output": "none",
        },
        {
            "key": "ning_release_decision",
            "dependencies": ("@cue_verify",),
            "kind": "approval",
            "execution_mode": "interactive",
            "require_verdict": True,
            "required_gate": True,
            "workspace_policy": "none", "code_input": "none",
        },
        {
            "key": "deploy", "dependencies": ("@ning_release_decision",),
            "permission_mode": "workspace-write", "code_input": "auto",
        },
    ])
    tid = task["id"]
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="mac-local", name="Mac Codex",
        capabilities=["codex", "macos", "local-dev"], max_concurrency=2,
    ))
    node_ids = {row["node_key"]: row["node_id"] for row in stack.db.query_all(
        "SELECT node_key,node_id FROM nodes WHERE task_id=?", (tid,),
    )}
    review_worker_id = "osaka-a1-01" if "server-ops" in reviewer_capabilities else "mac-local"

    def claim(node_key, worker_id=None):
        worker_id = worker_id or (
            review_worker_id if node_key == "independent_test" else "osaka-a1-01"
        )
        return stack.engine.claim_requirement_graph_node(
            tid, node_ids[node_key], worker_id, executor="codex",
        )

    def complete(node_key, result="completed"):
        active = claim(node_key)
        stack.engine.finish_requirement_graph_node(
            tid, node_ids[node_key], active["attempt_id"], active["fence"],
            "osaka-a1-01", result,
        )
        return active

    for key in upstream:
        complete(key)
    complete("prior")
    if no_review:
        failed = claim("develop")
        stack.engine.finish_requirement_graph_node(
            tid, node_ids["develop"], failed["attempt_id"], failed["fence"],
            "osaka-a1-01", "stream disconnected", outcome="failed",
        )
        return {"tid": tid, "node_ids": node_ids}
    development_delivery = _finish_graph_writer(stack, tid, "develop", "d" * 40, node_id=node_ids["develop"])
    review_attempts = []
    attachment = None
    if reviewer_failed_retries:
        stack.db.update_task(tid, max_retries=len(reviewer_failed_retries) + 1)
        for retry_outcome in reviewer_failed_retries:
            failed_review = claim("independent_test", review_worker_id)
            if retry_outcome == "lease_expired":
                expiry = datetime.fromisoformat(failed_review["lease_expires_at"])
                assert stack.engine.reclaim_expired_requirement_graph_leases(
                    as_of=expiry + timedelta(seconds=1),
                ) == 1
            else:
                stack.engine.finish_requirement_graph_node(
                    tid, node_ids["independent_test"], failed_review["attempt_id"],
                    failed_review["fence"], review_worker_id, "provider upstream_error",
                    outcome="failed",
                )
    for round_no in (1, 2):
        review = claim("independent_test", review_worker_id)
        review_attempts.append(review)
        if round_no == 2:
            attachment = stack.engine.upload_requirement_graph_node_evidence(
                tid, node_ids["independent_test"], review["attempt_id"],
                review["fence"], review_worker_id,
                AttachmentUpload(
                    filename="independent-test-report.md",
                    content_base64=base64.b64encode(b"changes requested").decode("ascii"),
                ),
            )
        reviewer_session_ref = {
            "observed_head": development_delivery["commit_sha"],
            "no_code_changes_verified": True,
        }
        if reviewer_session_ref_extra:
            reviewer_session_ref.update(reviewer_session_ref_extra)
        if publication_proof and round_no == 1:
            reviewer_session_ref.update({
                "published_branch": "agent/forged-review-publication",
                "commit_sha": "e" * 40,
            })
        stack.engine.finish_requirement_graph_node(
            tid, node_ids["independent_test"], review["attempt_id"], review["fence"],
            review_worker_id, f"rejection round {round_no}", verdict="changes_requested",
            session_ref=reviewer_session_ref,
        )
        if round_no == 1 and reject_target == "develop":
            development_delivery = _finish_graph_writer(stack, tid, "develop", "d" * 40, node_id=node_ids["develop"])
        elif reject_target == "prior":
            complete("prior", "prior node remains approved")

    if reject_target == "prior":
        # The second rejection reopens the selected Node's already-succeeded
        # dependency.  Re-establish the dependency, then fail develop.
        with stack.db.transaction() as conn:
            conn.execute(
                "UPDATE nodes SET status='pending' WHERE task_id=? AND node_id=?",
                (tid, node_ids["develop"]),
            )
    if develop_failed_retries:
        stack.db.update_task(tid, max_retries=develop_failed_retries)
        for _ in range(develop_failed_retries):
            retry = claim("develop")
            stack.engine.finish_requirement_graph_node(
                tid, node_ids["develop"], retry["attempt_id"], retry["fence"],
                "osaka-a1-01", "provider upstream_error", outcome="failed",
            )
    failed_develop = claim("develop")
    stack.engine.finish_requirement_graph_node(
        tid, node_ids["develop"], failed_develop["attempt_id"], failed_develop["fence"],
        "osaka-a1-01", "stream disconnected", outcome="failed",
    )
    assert stack.db.get_task(tid)["status"] == "failed"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (root,),
    )["status"] == "failed"

    if reject_target == "prior":
        # This synthetic ancestor case cancels the review during rollup.
        with stack.db.transaction() as conn:
            conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?",
                         (node_ids["independent_test"],))
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (node_ids["independent_test"],),
    )["status"] == "blocked"
    assert not stack.db.query_one(
        "SELECT 1 FROM attempt_history WHERE task_id=? AND node_id IN (?,?,?)",
        (tid, node_ids["cue_verify"], node_ids["deploy"], node_ids["ning_release_decision"]),
    )

    def task_records(table):
        return [dict(row) for row in stack.db.query_all(
            f"SELECT * FROM {table} WHERE task_id=? ORDER BY rowid", (tid,),
        )]

    history_before = {
        table: task_records(table)
        for table in ("attempt_history", "result_summaries", "artifacts")
    }
    assert attachment is not None and attachment["id"] in json.dumps(history_before["artifacts"])
    return {
        "task": task, "root": root, "tid": tid, "node_ids": node_ids,
        "review_attempts": review_attempts, "attachment": attachment,
        "history_before": history_before, "task_records": task_records,
        "development_delivery": development_delivery,
    }


def _recovery_args(engine):
    context = engine.get_delegated_one_time_graph_recovery_context(**_T704_TARGET)
    return {
        **_T704_TARGET, "authorized_by": "Ning", "authorization_quote": "B，一次性例外救 T-704",
        "authorization_at": "2026-12-25T12:34:19+08:00",
        "authorization_id": "T-704-independent-test-20261225T123419+0800",
        "reason": "接受无法证明无宿主副作用的残余风险",
        "expected_context_digest": context["context_digest"],
    }


def _prepare_rejection_limit_fixture(
    stack, *, third_publication_proof=False, failed_retry_publication=False, expired_retry=False,
):
    fixture = _prepare_failed_graph_rework_fixture(
        stack, t704=True, develop_failed_retries=6,
    )
    tid, ids = fixture["tid"], fixture["node_ids"]
    stack.engine.delegated_one_time_graph_recovery(**_recovery_args(stack.engine))
    with patch("server.engine.uuid4", side_effect=[UUID("022b8b189ebb4525961624bb99da616d"), uuid4()]):
        delivery = _finish_graph_writer(
            stack, tid, "develop", "25b75127f643bbc859575ab211a05baff327098e", node_id=ids["develop"],
        )
    review_id = ids["independent_test"]
    # Exhaust the two automatic retries, then explicitly reopen the failed review.
    stack.db.update_task(tid, max_retries=2)
    for ordinal in (3, 4, 5):
        failed = stack.engine.claim_requirement_graph_node(
            tid, review_id, "osaka-a1-01", executor="codex",
        )
        assert failed["fence"] == ordinal
        if expired_retry and ordinal == 3:
            expiry = datetime.fromisoformat(failed["lease_expires_at"])
            assert stack.engine.reclaim_expired_requirement_graph_leases(
                as_of=expiry + timedelta(seconds=1),
            ) == 1
            continue
        stack.engine.finish_requirement_graph_node(
            tid, review_id, failed["attempt_id"], failed["fence"], "osaka-a1-01",
            '{"error":{"message":"Upstream request failed","type":"upstream_error"}}',
            outcome="failed",
            session_ref={"commit_sha": "f" * 40} if failed_retry_publication and ordinal == 3 else {},
        )
    assert stack.db.get_task(tid)["status"] == "failed"
    stack.engine.request_rework(
        tid, "independent_test 上一轮不是 verdict 打回：重跑 independent_test",
        actor="muse", node_id=review_id,
    )
    with patch("server.engine.uuid4", return_value=UUID("3e5eea8a13604124b046b7e7e20e0cad")):
        review = stack.engine.claim_requirement_graph_node(
            tid, review_id, "osaka-a1-01", executor="codex",
        )
    fixture["review_attempts"].append(review)
    attachment = stack.engine.upload_requirement_graph_node_evidence(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        AttachmentUpload(filename="round-3.txt", content_base64="cm91bmQgMw=="),
    )
    review_ref = {"observed_head": delivery["commit_sha"], "no_code_changes_verified": True}
    if third_publication_proof:
        review_ref["published_branch"] = "agent/forged-review-publication"
        review_ref["commit_sha"] = "f" * 40
    stack.engine.finish_requirement_graph_node(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        "rejection round 3", verdict="changes_requested",
        session_ref=review_ref,
    )
    assert stack.db.get_task(tid)["status"] == "blocked"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (fixture["root"],),
    )["status"] == "needs_review"
    assert {row["node_key"]: row["status"] for row in fixture["task_records"]("nodes")} == {
        key: "blocked" if key in {"independent_test", "cue_verify", "ning_release_decision", "deploy"}
        else "succeeded" for key in ids
    }
    assert attachment["id"] in json.dumps(fixture["task_records"]("artifacts"))
    _map_t704_production_event_ids(stack)
    return fixture


def _map_t704_production_event_ids(stack):
    # Keep the engine's actual actors, content and payloads. Only event IDs
    # differ between the isolated database and the frozen production history.
    with stack.db.transaction() as conn:
        rows = conn.execute(
            "SELECT id FROM task_events WHERE task_id='T-704' AND ("
            "event_type='requirement_graph_one_time_recovery' OR ("
            "json_extract(payload_json,'$.node_id')=? AND event_type IN ("
            "'requirement_graph_node_claimed','requirement_graph_node_rejected',"
            "'requirement_graph_node_finished','requirement_graph_lease_expired',"
            "'requirement_graph_node_reopened'))) ORDER BY id",
            (_T704_REVIEW,),
        ).fetchall()
        event_ids = [
            80340, 80436, 80606, 80720, 81473,  # first two rejections and B recovery
            81634, 81690, 81691, 81692, 81693, 81695,  # three claim / finish pairs
            81698, 81700, 81791,  # manual reopen, final claim and third rejection
        ]
        for row, event_id in zip(rows, event_ids, strict=True):
            conn.execute("UPDATE task_events SET id=? WHERE id=?", (event_id, row["id"]))


def test_generic_rework_still_rejects_t704_at_rejection_limit(stack):
    _prepare_rejection_limit_fixture(stack)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded"):
        stack.engine.request_rework("T-704", "retry", actor="muse", node_id=_T704_DEVELOP)
    assert list(stack.db._conn.iterdump()) == before


def _rejection_limit_args(engine, **overrides):
    context = engine.get_delegated_one_time_graph_recovery_context(
        "T-704", _T704_DEVELOP, _T704_REVIEW,
    )
    args = {
        "task_id": "T-704", "develop_node_id": _T704_DEVELOP,
        "downstream_node_id": _T704_REVIEW, "authorized_by": "Ning",
        "authorization_quote": "A，再给 develop 一轮返工",
        "authorization_at": "2026-12-25T16:30:00+08:00",
        "authorization_id": "T-704-develop-round3-20261225T1630+0800",
        "expected_context_digest": context["context_digest"],
        "feedback": "按批准稿坐标表修正标题与今天筛选器的位置，再提交完整浏览器矩阵。",
    }
    return {**args, **overrides}


_ROUND4_EVENTS = (82707, 82796, 82805, 82818, 82819, 82847, 82850, 82852, 82913)
_ROUND4_HEAD = "0390d38798c4fc403d2bd0a9cdcf455352d8d173"


def _round4_args(engine):
    return _rejection_limit_args(
        engine, authorization_quote="再返工一轮",
        authorization_at="2026-12-26T02:23:00+08:00",
        authorization_id="T-704-develop-round4-20261226T0223+0800",
        feedback="按第四轮独立测试反馈修正移动端 toolbar 与首内容纵向偏移。",
    )


def _prepare_round4_rejection_limit_fixture(stack, *, require_delivery=False):
    fixture = _prepare_rejection_limit_fixture(stack)
    engine, tid, worker = stack.engine, fixture["tid"], "osaka-a1-01"
    prior = engine.delegated_rejection_limit_rework(**_rejection_limit_args(engine))
    assert prior["rejection_round"] == 3
    if require_delivery:
        with stack.db.transaction() as conn:
            conn.execute("UPDATE nodes SET require_code_delivery=1 WHERE node_id=?", (_T704_DEVELOP,))

    # Use the production UUIDs when claiming, preserving every engine-generated
    # history link, delivery snapshot, outcome, actor and event payload.
    with patch("server.engine.uuid4", side_effect=[UUID("e264b5b32c5448b0b358130c383d843a"), uuid4()]):
        delivery = _finish_graph_writer(stack, tid, "develop", _ROUND4_HEAD, node_id=_T704_DEVELOP)
    assert delivery["fence"] == 11

    def claim(ordinal, attempt_id):
        with patch("server.engine.uuid4", return_value=UUID(attempt_id)):
            review = engine.claim_requirement_graph_node(tid, _T704_REVIEW, worker, executor="codex")
        assert review["fence"] == ordinal and review["upstream_artifacts"] == [delivery]
        fixture["review_attempts"].append(review)
        return review["attempt_id"]

    clarified = claim(7, "1861ab000bbe494d801a575e79cad261")
    engine.request_clarification(
        tid, "Checkout differs from the old feedback. Which commit should be tested?",
        node_id=_T704_REVIEW, attempt_id=clarified, fence=7,
    )
    engine.answer_clarification(tid, f"Test the current delivery {_ROUND4_HEAD}.", actor="muse")
    failed = claim(8, "fe0c4f3b66744deba47cc64f6bdc0eb3")
    result = engine.finish_requirement_graph_node(
        tid, _T704_REVIEW, failed, 8, worker, "Progress only, no verdict.", outcome="failed",
    )
    assert result["node_status"] == "failed"
    engine.request_rework(tid, "Retry the failed test without a verdict.", actor="muse", node_id=_T704_REVIEW)
    rejected = claim(9, "6ef03ee4d33d46d9902c37413edfc06e")
    engine.finish_requirement_graph_node(
        tid, _T704_REVIEW, rejected, 9, worker, "Mobile toolbar exceeds approved height.",
        verdict="changes_requested",
        session_ref={"observed_head": _ROUND4_HEAD, "no_code_changes_verified": True},
    )
    assert stack.db.get_task(tid)["status"] == "blocked"
    with stack.db.transaction() as conn:
        rows = conn.execute(
            "SELECT id FROM task_events WHERE task_id=? AND id>81791 AND ("
            "event_type IN ('requirement_graph_rejection_limit_rework','clarification_answered') OR ("
            "json_extract(payload_json,'$.node_id')=? AND event_type IN ("
            "'requirement_graph_node_claimed','requirement_graph_clarification_requested',"
            "'requirement_graph_node_finished','requirement_graph_node_reopened',"
            "'requirement_graph_node_rejected'))) ORDER BY id", (tid, _T704_REVIEW),
        ).fetchall()
        for row, event_id in zip(rows, _ROUND4_EVENTS, strict=True):
            conn.execute("UPDATE task_events SET id=? WHERE id=?", (event_id, row["id"]))
    fixture["delivery"] = delivery
    return fixture, (clarified, failed)


def _timeout_retry_args(engine):
    return _rejection_limit_args(
        engine, authorization_quote="授权重试",
        authorization_at="2026-12-26T18:19:00+08:00",
        authorization_id="T-704-develop-round4-retry-20261226T1819+0800",
        feedback=f"从 {_ROUND4_HEAD} 继续修复移动端工具栏和首内容位置。",
    )


def _prepare_timeout_retry_fixture(stack, *, require_delivery=False):
    fixture, _ = _prepare_round4_rejection_limit_fixture(stack, require_delivery=require_delivery)
    engine, tid, worker = stack.engine, fixture["tid"], "osaka-a1-01"
    fixture["prior_use"] = engine.delegated_rejection_limit_rework(**_round4_args(engine))
    with patch("server.engine.uuid4", return_value=UUID("4c697ef2bab14ff0a2028bac3091b2b2")):
        claim = engine.claim_requirement_graph_node(tid, _T704_DEVELOP, worker, executor="codex")
    assert claim["fence"] == 12
    engine.request_clarification(
        tid, "Confirm the baseline.", node_id=_T704_DEVELOP, attempt_id=claim["attempt_id"], fence=12,
    )
    engine.answer_clarification(tid, f"Use {_ROUND4_HEAD}.", actor="muse")
    retry = engine.claim_requirement_graph_node(tid, _T704_DEVELOP, worker, executor="codex")
    assert retry["fence"] == 13
    fixture["timeout"] = retry
    engine.finish_requirement_graph_node(
        tid, _T704_DEVELOP, retry["attempt_id"], retry["fence"], worker,
        "graph Node timed out after 3600s", outcome="failed",
    )
    assert stack.db.get_task(tid)["status"] == "failed"
    with stack.db.transaction() as conn:
        rows = conn.execute(
            "SELECT id FROM task_events WHERE task_id=? AND id>82913 AND event_type IN ("
            "'requirement_graph_node_reopened','requirement_graph_rejection_limit_rework',"
            "'requirement_graph_node_claimed','requirement_graph_clarification_requested',"
            "'clarification_answered','requirement_graph_node_finished') ORDER BY id", (tid,),
        ).fetchall()
        for row, event_id in zip(rows, (83302, 83304, 83307, 83324, 83329, 83330, 83547), strict=True):
            conn.execute("UPDATE task_events SET id=? WHERE id=?", (event_id, row["id"]))
    return fixture


@pytest.mark.parametrize("require_delivery", [False, True])
def test_t704_rejection_limit_timeout_retry_preserves_delivery_and_gate(stack, require_delivery):
    fixture = _prepare_timeout_retry_fixture(stack, require_delivery=require_delivery)
    args = _timeout_retry_args(stack.engine)
    records = fixture["task_records"]
    history = {table: records(table) for table in (
        "attempt_history", "result_summaries", "deliverables", "artifacts",
    )}
    audit = stack.engine.delegated_rejection_limit_rework(**args)
    assert all(records(table) == rows for table, rows in history.items())
    assert audit["delivery"] == fixture["delivery"]
    assert audit["rejection_round"] == 4
    assert audit["timeout_attempt_id"] == fixture["timeout"]["attempt_id"]
    assert audit["timeout_fence"] == 13
    assert audit["timeout_binding"]["finish_event_id"] == 83547
    assert audit["prior_authorization_id"] == fixture["prior_use"]["authorization_id"]
    assert audit["host_side_effects_verified_absent"] is False
    for key in ("risk_acceptance", "residual_risk_attempt_ids", "review_attempt_id"):
        assert audit[key] == fixture["prior_use"][key]
    assert audit["old_status"] == {
        "task": "failed", "root": "failed", "develop": "failed", "independent_test": "blocked",
    }
    assert audit["new_status"] == fixture["prior_use"]["new_status"]
    assert all(audit[key] == value for key, value in args.items())
    event = stack.db.query_one(
        "SELECT payload_json FROM task_events WHERE event_type='requirement_graph_rejection_limit_rework' "
        "ORDER BY id DESC LIMIT 1",
    )
    assert json.loads(event["payload_json"]) == audit
    for replay in (args, _timeout_retry_args(stack.engine), _round4_args(stack.engine)):
        _assert_rework_denied(stack, replay, "authorization_replayed")
    _assert_resumed_graph_stops_at_release_gate(stack, fixture, "osaka-a1-01", feedback=args["feedback"])


def test_t704_rejection_limit_timeout_retry_requires_exact_authority(stack):
    _prepare_timeout_retry_fixture(stack)
    args = _timeout_retry_args(stack.engine)
    for field, value in (
        ("task_id", "T-747"), ("develop_node_id", _T704_REVIEW), ("downstream_node_id", _T704_DEVELOP),
        ("actor", "executor"), ("authorized_by", "ning"), ("authorization_quote", "不授权重试"),
        ("authorization_quote", "再返工一轮"), ("authorization_at", "2026-12-26T18:20:00+08:00"),
        ("authorization_id", "different-id"), ("feedback", "   "), ("expected_context_digest", "0" * 64),
    ):
        _assert_rework_denied(stack, {**args, field: value})
    _assert_rework_denied(stack, _round4_args(stack.engine), "authorization_replayed")
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="downstream Node"):
        stack.engine.request_rework("T-704", "retry", actor="muse", node_id=_T704_DEVELOP)
    with pytest.raises(EngineError):
        stack.engine.delegated_one_time_graph_recovery(**_recovery_args(stack.engine))
    assert list(stack.db._conn.iterdump()) == before
    stack.db.update_task("T-704", needs_human=True)
    _assert_rework_denied(stack, args, "context_mismatch")


def test_t704_rejection_limit_timeout_retry_cannot_start_round(stack):
    _prepare_round4_rejection_limit_fixture(stack)
    _assert_rework_denied(stack, _timeout_retry_args(stack.engine), "forbidden")


@pytest.mark.parametrize("event_id", [83302, 83304, 83307, 83324, 83329, 83330, 83547])
def test_t704_rejection_limit_timeout_retry_requires_complete_chain(stack, event_id):
    _prepare_timeout_retry_fixture(stack)
    with stack.db.transaction() as conn:
        assert conn.execute("DELETE FROM task_events WHERE id=?", (event_id,)).rowcount == 1
    _assert_rework_denied(stack, _timeout_retry_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("event_id,field,value", [
    (83302, "previous_attempt_id", "other"), (83302, "reset_reviews", []),
    (83304, "authorization_id", "other"),
    (83304, "delivery", {}), (83304, "host_side_effects_verified_absent", True),
    (83304, "risk_acceptance", None), (83304, "residual_risk_attempt_ids", []),
    (83307, "worker_id", "other"), (83324, "fence", 13), (83329, "node_ids", [_T704_REVIEW]),
    (83330, "attempt_id", "other"), (83330, "fence", 13.0), (83330, "executor", "other"),
    (83547, "node_id", _T704_REVIEW), (83547, "attempt_id", "other"), (83547, "fence", 12),
    (83547, "outcome", "completed"), (83547, "verdict", "approved"),
])
def test_t704_rejection_limit_timeout_retry_rejects_event_drift(stack, event_id, field, value):
    _prepare_timeout_retry_fixture(stack)
    with stack.db.transaction() as conn:
        assert conn.execute(
            "UPDATE task_events SET payload_json=json_set(payload_json,?,json(?)) WHERE id=?",
            ("$." + field, canonical_json(value), event_id),
        ).rowcount == 1
    _assert_rework_denied(stack, _timeout_retry_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("statement", [
    "DELETE FROM graph_rework_authorization_uses WHERE authorization_id LIKE '%round4-%'",
    "UPDATE task_events SET content='provider error' WHERE id=83547",
    "UPDATE task_events SET actor='muse' WHERE id=83547",
    "UPDATE nodes SET status='succeeded' WHERE node_key='develop'",
    "UPDATE nodes SET instruction='changed' WHERE node_key='develop'",
    "UPDATE nodes SET code_input_json=json_quote('task_base') WHERE node_key='independent_test'",
    "UPDATE nodes SET status='running' WHERE node_key='independent_test'",
    "UPDATE nodes SET status='succeeded' WHERE node_key='cue_verify'",
    "UPDATE nodes SET status='succeeded' WHERE node_key='ning_release_decision'",
    "UPDATE nodes SET status='running' WHERE node_key='deploy'",
    "UPDATE nodes SET code_output='auto' WHERE node_key='independent_test'",
])
def test_t704_rejection_limit_timeout_retry_changed_state_is_atomic(stack, statement):
    _prepare_timeout_retry_fixture(stack)
    with stack.db.transaction() as conn:
        assert conn.execute(statement).rowcount == 1
    _assert_rework_denied(stack, _timeout_retry_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("ordinal,path,value", [
    (11, "execution_session_ref.commit_sha", "a" * 40),
    (11, "execution_session_ref.published_branch", "wrong"),
    (12, "execution_session_ref.published_branch", "new"),
    (13, "execution_session_ref.commit_sha", "a" * 40),
    (13, "execution_session_ref.push_checkpoint", {}), (13, "worker_id", "other"),
    (13, "fence", 12), (13, "rework_feedback.reason", "different"),
    (13, "execution_session_ref", "invalid"), (13, "upstream_artifacts", [{"commit_sha": "a" * 40}]),
])
def test_t704_rejection_limit_timeout_retry_bad_writer(stack, ordinal, path, value):
    _prepare_timeout_retry_fixture(stack)
    _corrupt_attempt_ref(stack, _T704_DEVELOP, ordinal, path, value)
    _assert_rework_denied(stack, _timeout_retry_args(stack.engine), "state_conflict")


_SPLIT_ATTEMPT = "ceab7850cac74100b579d10e62788d4f"
_SPLIT_HEAD = "aa88bf0a9a5da208675c285be237bb575fb637fd"


def _split_args(engine):
    return _rejection_limit_args(
        engine, authorization_quote="先重开，之后补上节点自行决定子dag的能力",
        authorization_at="2026-12-27T13:27:44+08:00",
        authorization_id="T-704-develop-split-20261227T1327+0800",
        feedback=engine.get_t704_rejection_limit_context().get("required_feedback", "retry"),
    )


def _prepare_split_fixture(stack, *, attempt_id=_SPLIT_ATTEMPT):
    fixture = _prepare_timeout_retry_fixture(stack, require_delivery=True)
    engine, tid, worker = stack.engine, fixture["tid"], "osaka-a1-01"
    fixture["retry_use"] = engine.delegated_rejection_limit_rework(**_timeout_retry_args(engine))
    with patch("server.engine.uuid4", return_value=UUID(attempt_id)):
        claim = engine.claim_requirement_graph_node(tid, _T704_DEVELOP, worker, executor="codex")
    assert claim["fence"] == 14
    engine.report_requirement_graph_progress(
        tid, _T704_DEVELOP, attempt_id, 14, worker, f"检查点已普通推送并读回 {_SPLIT_HEAD}。Chromium 24 格通过。",
    )
    fixture["evidence"] = engine.upload_requirement_graph_node_evidence(
        tid, _T704_DEVELOP, attempt_id, 14, worker,
        AttachmentUpload(filename="N6-header.json", content_base64="e30="),
    )
    engine.finish_requirement_graph_node(
        tid, _T704_DEVELOP, attempt_id, 14, worker, "graph Node timed out after 3600s", outcome="failed",
    )
    assert stack.db.get_task(tid)["status"] == "failed"
    with stack.db.transaction() as conn:
        rows = conn.execute(
            "SELECT id FROM task_events WHERE task_id=? AND id>83547 AND event_type IN ("
            "'requirement_graph_node_reopened','requirement_graph_rejection_limit_rework',"
            "'requirement_graph_node_claimed','progress','requirement_graph_node_finished') ORDER BY id", (tid,),
        ).fetchall()
        for row, event_id in zip(rows, (83819, 83821, 83822, 83952, 84011), strict=True):
            conn.execute("UPDATE task_events SET id=? WHERE id=?", (event_id, row["id"]))
    return fixture


def test_t704_split_retry_preserves_delivery_evidence_and_gate(stack):
    fixture = _prepare_split_fixture(stack)
    args = _split_args(stack.engine)
    records = fixture["task_records"]
    history = {table: records(table) for table in (
        "attempt_history", "result_summaries", "deliverables", "artifacts",
    )}
    audit = stack.engine.delegated_rejection_limit_rework(**args)
    assert all(records(table) == rows for table, rows in history.items())
    assert audit["delivery"] == fixture["delivery"]
    assert audit["delivery"]["commit_sha"] == _ROUND4_HEAD
    assert audit["timeout_attempt_id"] == _SPLIT_ATTEMPT
    assert audit["timeout_fence"] == 14
    assert audit["timeout_binding"]["finish_event_id"] == 84011
    assert audit["timeout_binding"]["checkpoint_sha"] == _SPLIT_HEAD
    assert audit["prior_authorization_id"] == fixture["retry_use"]["authorization_id"]
    assert audit["host_side_effects_verified_absent"] is False
    for key in ("risk_acceptance", "residual_risk_attempt_ids", "review_attempt_id",
                "rejection_round", "old_status", "new_status"):
        assert audit[key] == fixture["retry_use"][key]
    assert all(audit[key] == value for key, value in args.items())
    event = stack.db.query_one(
        "SELECT payload_json FROM task_events WHERE event_type='requirement_graph_rejection_limit_rework' "
        "ORDER BY id DESC LIMIT 1",
    )
    assert json.loads(event["payload_json"]) == audit
    for replay in (args, _split_args(stack.engine), _timeout_retry_args(stack.engine)):
        _assert_rework_denied(stack, replay, "authorization_replayed")
    _assert_resumed_graph_stops_at_release_gate(stack, fixture, "osaka-a1-01", feedback=args["feedback"])


def test_t704_split_retry_requires_exact_authority_and_scope(stack):
    _prepare_split_fixture(stack)
    args = _split_args(stack.engine)
    assert all(term in args["feedback"] for term in (
        _SPLIT_HEAD, _ROUND4_HEAD, graph_attempt_branch("T-704", _T704_DEVELOP, _SPLIT_ATTEMPT),
        "ff-only", "只动 toolbar", "定向测试", "复用", "先交核心结论", "禁止全量 pytest 或全矩阵",
    ))
    for field, value in (
        ("actor", "executor"), ("authorized_by", "Wally"), ("authorization_quote", "先重开"),
        ("authorization_at", "2026-12-27T13:27:00+08:00"), ("authorization_id", "different-id"),
        ("feedback", args["feedback"] + "再做全量测试"), ("feedback", "只转正其他检查点"),
        ("expected_context_digest", "0" * 64), ("develop_node_id", _T704_REVIEW),
    ):
        _assert_rework_denied(stack, {**args, field: value})
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="downstream Node"):
        stack.engine.request_rework("T-704", "retry", actor="muse", node_id=_T704_DEVELOP)
    with pytest.raises(EngineError):
        stack.engine.delegated_one_time_graph_recovery(**_recovery_args(stack.engine))
    assert list(stack.db._conn.iterdump()) == before
    stack.db.update_task("T-704", needs_human=True)
    _assert_rework_denied(stack, args, "context_mismatch")


def test_t704_split_retry_cannot_replace_first_timeout_grant(stack):
    _prepare_timeout_retry_fixture(stack)
    assert "required_feedback" not in stack.engine.get_t704_rejection_limit_context()
    _assert_rework_denied(stack, _split_args(stack.engine), "forbidden")


def test_t704_split_retry_cannot_follow_another_attempt(stack):
    _prepare_split_fixture(stack, attempt_id=uuid4().hex)
    assert "required_feedback" not in stack.engine.get_t704_rejection_limit_context()
    _assert_rework_denied(stack, _split_args(stack.engine), "forbidden")


@pytest.mark.parametrize("statement", [
    "DELETE FROM graph_rework_authorization_uses WHERE authorization_id LIKE '%round4-retry-%'",
    "DELETE FROM task_events WHERE id=83304",
    "DELETE FROM task_events WHERE id=83547",
    "UPDATE task_events SET actor='executor' WHERE id=83819",
    "UPDATE task_events SET content='other' WHERE id=83821",
    "UPDATE task_events SET actor='worker:other' WHERE id=83822",
    "UPDATE task_events SET content='different checkpoint' WHERE id=83952",
    "UPDATE task_events SET content='provider error' WHERE id=84011",
    "UPDATE nodes SET status='succeeded' WHERE node_key='ning_release_decision'",
])
def test_t704_split_retry_incomplete_history_is_atomic(stack, statement):
    _prepare_split_fixture(stack)
    with stack.db.transaction() as conn:
        assert conn.execute(statement).rowcount == 1
    _assert_rework_denied(stack, _split_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("event_id,field,value", [
    (83819, "previous_attempt_id", "other"), (83819, "previous_outcome", "completed"),
    (83821, "prior_authorization_id", "other"), (83821, "timeout_binding", {}),
    (83821, "timeout_attempt_id", "other"), (83821, "timeout_fence", 13.0),
    (83821, "risk_acceptance", None), (83821, "host_side_effects_verified_absent", True),
    (83822, "attempt_id", "other"), (83822, "fence", 13), (83822, "worker_id", "other"),
    (83952, "attempt_id", "other"), (83952, "execution_owner", "legacy"),
    (84011, "fence", 14.0), (84011, "outcome", "completed"), (84011, "verdict", "approved"),
    (84011, "evidence_artifact_ids", []),
])
def test_t704_split_retry_rejects_event_drift(stack, event_id, field, value):
    _prepare_split_fixture(stack)
    with stack.db.transaction() as conn:
        assert conn.execute(
            "UPDATE task_events SET payload_json=json_set(payload_json,?,json(?)) WHERE id=?",
            ("$." + field, canonical_json(value), event_id),
        ).rowcount == 1
    _assert_rework_denied(stack, _split_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("path,value", [
    ("execution_session_ref.commit_sha", _SPLIT_HEAD), ("execution_session_ref.push_checkpoint", {}),
    ("rework_feedback.reason", "other"), ("worker_id", "other"), ("fence", 13),
])
def test_t704_split_retry_rejects_changed_writer(stack, path, value):
    _prepare_split_fixture(stack)
    _corrupt_attempt_ref(stack, _T704_DEVELOP, 14, path, value)
    _assert_rework_denied(stack, _split_args(stack.engine), "state_conflict")


def test_t704_rejection_limit_authorization_reopens_once_and_preserves_gate(stack):
    fixture = _prepare_rejection_limit_fixture(stack)
    for event_id in (80436, 80720, 81791):
        event = stack.db.query_one("SELECT payload_json FROM task_events WHERE id=?", (event_id,))
        assert "fence" not in json.loads(event["payload_json"])
    review_history = [row for row in fixture["task_records"]("attempt_history")
                      if row["node_id"] == fixture["node_ids"]["independent_test"]]
    assert [row["ordinal"] for row in review_history] == [1, 2, 3, 4, 5, 6]
    assert [row["outcome"] for row in review_history] == [
        "rejected", "rejected", "failed", "failed", "failed", "rejected",
    ]
    assert len([row for row in fixture["task_records"]("attempt_history")
                if row["node_id"] == fixture["node_ids"]["develop"]]) == 10
    args = _rejection_limit_args(stack.engine)
    assert stack.db.query_one(
        "SELECT ordinal,outcome FROM attempt_history WHERE node_id=? ORDER BY ordinal DESC LIMIT 1",
        (fixture["node_ids"]["independent_test"],),
    )["outcome"] == "rejected"
    before_history = [dict(row) for row in fixture["task_records"]("attempt_history")]
    audit = stack.engine.delegated_rejection_limit_rework(**args)
    assert audit["authorization_id"] == args["authorization_id"]
    assert audit["authorization_quote"] == args["authorization_quote"]
    assert audit["authorization_at"] == args["authorization_at"]
    assert audit["rejection_round"] == 3 and audit["max_reject_rounds"] == 2
    assert audit["review_attempt_id"] == fixture["review_attempts"][-1]["attempt_id"]
    assert audit["host_side_effects_verified_absent"] is False
    assert audit["residual_risk_attempt_ids"] == sorted(
        row["attempt_id"] for row in review_history if row["ordinal"] in {3, 4, 5}
    )
    event = stack.db.query_one(
        "SELECT actor,payload_json FROM task_events WHERE task_id='T-704' "
        "AND event_type='requirement_graph_rejection_limit_rework'",
    )
    assert event["actor"] == "muse" and json.loads(event["payload_json"]) == audit
    after_history = [dict(row) for row in fixture["task_records"]("attempt_history")]
    assert after_history == before_history
    nodes = {row["node_key"]: row for row in fixture["task_records"]("nodes")}
    assert nodes["develop"]["status"] == "pending"
    assert nodes["independent_test"]["status"] == "pending"
    assert nodes["cue_verify"]["status"] == "pending"
    assert nodes["ning_release_decision"]["status"] == "pending"
    assert nodes["deploy"]["status"] == "pending"
    assert stack.db.get_task("T-704")["status"] == "running"
    after = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="already consumed"):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == after
    _assert_resumed_graph_stops_at_release_gate(stack, fixture, "osaka-a1-01")


def test_t704_rejection_limit_accepts_fresh_round4_authorization_and_audits_bounded_risk(stack):
    fixture, risk_ids = _prepare_round4_rejection_limit_fixture(stack)
    args = _round4_args(stack.engine)
    history = fixture["task_records"]("attempt_history")
    rejection = stack.db.query_one("SELECT payload_json FROM task_events WHERE id=82913")
    assert "fence" not in json.loads(rejection["payload_json"])
    audit = stack.engine.delegated_rejection_limit_rework(**args)
    assert history == fixture["task_records"]("attempt_history")
    assert audit["review_attempt_id"] == "6ef03ee4d33d46d9902c37413edfc06e"
    assert audit["delivery"] == fixture["delivery"]
    assert audit["expected_context_digest"] == args["expected_context_digest"]
    assert audit["feedback"] == args["feedback"]
    assert audit["risk_acceptance"] == {
        "authorized_by": "Ning", "authorization_at": "2026-12-26T11:56:00+08:00",
        "authorization_quote": "选②，接受仅上述两次指定事件绑定的无 proof 残余风险",
        "source_task_id": "T-742", "source_event_id": 82932,
        "clarification_event_id": 82805, "failed_finish_event_id": 82847,
    }
    assert audit["authorization_id"] == args["authorization_id"]
    assert audit["authorization_quote"] == "再返工一轮"
    assert audit["authorization_at"] == "2026-12-26T02:23:00+08:00"
    assert audit["rejection_round"] == 4
    assert audit["host_side_effects_verified_absent"] is False
    assert audit["residual_risk_attempt_ids"] == sorted([
        *(row["attempt_id"] for row in fixture["task_records"]("attempt_history")
          if row["node_id"] == fixture["node_ids"]["independent_test"] and row["ordinal"] in {3, 4, 5}),
        *risk_ids,
    ])
    event = stack.db.query_one(
        "SELECT payload_json FROM task_events WHERE task_id='T-704' "
        "AND event_type='requirement_graph_rejection_limit_rework' ORDER BY id DESC LIMIT 1",
    )
    assert json.loads(event["payload_json"]) == audit
    assert stack.db.query_one(
        "SELECT task_id FROM graph_rework_authorization_uses WHERE authorization_id=?",
        (args["authorization_id"],),
    )["task_id"] == "T-704"
    for replay in (args, _round4_args(stack.engine), _rejection_limit_args(stack.engine)):
        _assert_rework_denied(stack, replay, "authorization_replayed")
    _assert_resumed_graph_stops_at_release_gate(stack, fixture, "osaka-a1-01")


@pytest.mark.parametrize(("field", "value"), [
    ("actor", "executor"), ("authorized_by", "ning"), ("authorized_by", " Ning "),
    ("authorization_at", "2026-12-26T02:24:00+08:00"),
    ("authorization_at", "2026-12-25T18:23:00+00:00"),
    ("authorization_quote", "不要再返工一轮"), ("feedback", "  "),
    ("authorization_quote", "different words"),
    ("authorization_id", "different-unique-id"),
    ("expected_context_digest", "0" * 64),
])
def test_t704_rejection_limit_round4_wrong_authorization_is_atomic(stack, field, value):
    _prepare_round4_rejection_limit_fixture(stack)
    args = _round4_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_rejection_limit_rework(**{**args, field: value})
    assert list(stack.db._conn.iterdump()) == before


def _assert_rework_denied(stack, args, code=None):
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError) as denied:
        stack.engine.delegated_rejection_limit_rework(**args)
    if code:
        assert denied.value.code == code
    assert list(stack.db._conn.iterdump()) == before


def test_t704_rejection_limit_round4_grant_cannot_authorize_round3(stack):
    _prepare_rejection_limit_fixture(stack)
    _assert_rework_denied(stack, _round4_args(stack.engine), "forbidden")


def test_t704_rejection_limit_round4_legacy_ledger_upgrade(stack):
    _prepare_round4_rejection_limit_fixture(stack)
    # Recreate the pre-upgrade schema and row from the actual round 3 use.
    with stack.db.transaction() as conn:
        conn.execute("INSERT INTO graph_rework_authorizations SELECT * FROM graph_rework_authorization_uses")
        conn.execute("DROP TABLE graph_rework_authorization_uses")
    upgraded = Database(stack.db.path)
    upgraded.close()
    legacy = stack.db.query_one("SELECT * FROM graph_rework_authorizations")
    assert legacy["authorization_id"] == _rejection_limit_args(stack.engine)["authorization_id"]
    _assert_rework_denied(stack, _rejection_limit_args(stack.engine), "authorization_replayed")
    with stack.db.transaction() as conn:
        conn.execute("UPDATE task_events SET payload_json=json_set(payload_json,'$.fence',9) WHERE id=82913")
    audit = stack.engine.delegated_rejection_limit_rework(**_round4_args(stack.engine))
    assert audit["rejection_round"] == 4
    assert stack.db.query_one("SELECT * FROM graph_rework_authorizations") == legacy
    use = stack.db.query_one("SELECT authorization_id FROM graph_rework_authorization_uses")
    assert use["authorization_id"] == audit["authorization_id"]


@pytest.mark.parametrize("event_id", _ROUND4_EVENTS)
def test_t704_rejection_limit_round4_missing_event_is_atomic(stack, event_id):
    _prepare_round4_rejection_limit_fixture(stack)
    with stack.db.transaction() as conn:
        assert conn.execute("DELETE FROM task_events WHERE id=?", (event_id,)).rowcount == 1
    _assert_rework_denied(stack, _round4_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("event_id,field,value", [
    (82707, "authorized_by", "wrong"), (82707, "authorization_at", "wrong"),
    (82707, "authorization_id", "unrelated"), (82707, "authorization_quote", "forged"),
    (82707, "host_side_effects_verified_absent", True), (82707, "expected_context_digest", None),
    (82707, "feedback", "unrelated"), (82707, "develop_node_id", _T704_REVIEW),
    (82707, "review_attempt_id", "wrong"), (82707, "rejection_round", 4),
    (82707, "residual_risk_attempt_ids", []), (82707, "delivery", {}),
    (82796, "actor", "executor"), (82796, "worker_id", "other"), (82796, "fence", 8),
    (82796, "attempt_id", "other"), (82805, "worker_id", "other"), (82805, "fence", 7.0),
    (82805, "node_id", _T704_DEVELOP), (82805, "attempt_id", "other"),
    (82818, "node_ids", [_T704_DEVELOP]), (82818, "actor", "executor"),
    (82819, "worker_id", "other"), (82819, "attempt_id", "other"),
    (82847, "outcome", "blocked"), (82847, "verdict", "approved"), (82847, "fence", 7),
    (82847, "attempt_id", "different"), (82850, "previous_attempt_id", "other"),
    (82850, "previous_outcome", "completed"), (82850, "previous_fence", 9),
    (82852, "fence", 9.0), (82852, "attempt_id", "other"), (82913, "attempt_id", "other"),
    (82913, "rejection_round", 3), (82913, "max_reject_rounds", 4),
    (82913, "on_reject", _T704_REVIEW), (82913, "verdict", "approved"),
    (82913, "fence", None), (82913, "fence", 8), (82913, "fence", 9.0),
    (82913, "fence", "9"), (82913, "fence", True),
])
def test_t704_rejection_limit_round4_bad_event_is_atomic(stack, event_id, field, value):
    _prepare_round4_rejection_limit_fixture(stack)
    with stack.db.transaction() as conn:
        if field == "actor":
            conn.execute("UPDATE task_events SET actor=? WHERE id=?", (value, event_id))
        else:
            row = conn.execute("SELECT payload_json FROM task_events WHERE id=?", (event_id,)).fetchone()
            payload = {**json.loads(row[0]), field: value}
            conn.execute("UPDATE task_events SET payload_json=? WHERE id=?", (canonical_json(payload), event_id))
    _assert_rework_denied(stack, _round4_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("ordinal,path,value", [
    (6, "execution_session_ref.no_code_changes_verified", None),
    (6, "execution_session_ref.observed_head", "b" * 40),
    (7, "published_branch", "agent/other"), (7, "worker_id", "wrong"),
    (7, "upstream_artifacts", []), (8, "upstream_artifacts", []),
    (8, "execution_session_ref.push_checkpoint", {}), (8, "execution_session_ref.host_operation", True),
    (9, "execution_session_ref.observed_head", "a" * 40),
    (9, "execution_session_ref.no_code_changes_verified", False),
    (9, "execution_session_ref", "invalid"),
])
def test_t704_rejection_limit_round4_bad_session_is_atomic(stack, ordinal, path, value):
    _prepare_round4_rejection_limit_fixture(stack)
    _corrupt_attempt_ref(stack, _T704_REVIEW, ordinal, path, value)
    _assert_rework_denied(stack, _round4_args(stack.engine), "state_conflict")


def _corrupt_attempt_ref(stack, node_id, ordinal, path, value):
    with stack.db.transaction() as conn:
        # Seed a corrupt historical snapshot only in this disposable SQLite
        # fixture. Restore the immutability trigger before exercising recovery.
        trigger = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='attempt_history_no_update'"
        ).fetchone()[0]
        conn.execute("DROP TRIGGER attempt_history_no_update")
        assert conn.execute(
            "UPDATE attempt_history SET session_ref_json=json_set(session_ref_json,?,json(?)) "
            "WHERE node_id=? AND ordinal=?", ("$." + path, canonical_json(value), node_id, ordinal),
        ).rowcount == 1
        conn.execute(trigger)


@pytest.mark.parametrize("node", ["cue_verify", "ning_release_decision", "deploy"])
@pytest.mark.parametrize("status", ["running", "succeeded"])
def test_t704_rejection_limit_round4_tail_already_started(stack, node, status):
    fixture, _ = _prepare_round4_rejection_limit_fixture(stack)
    with stack.db.transaction() as conn:
        conn.execute("UPDATE nodes SET status=? WHERE node_id=?", (status, fixture["node_ids"][node]))
    _assert_rework_denied(stack, _round4_args(stack.engine), "state_conflict")


@pytest.mark.parametrize("change", ["missing_ledger", "consumed", "extra_attempt", "stale_digest"])
def test_t704_rejection_limit_round4_corrupt_or_stale_history(stack, change):
    _prepare_round4_rejection_limit_fixture(stack)
    args = _round4_args(stack.engine)
    with stack.db.transaction() as conn:
        if change == "missing_ledger":
            conn.execute("DELETE FROM graph_rework_authorization_uses")
        elif change == "consumed":
            conn.execute("INSERT INTO graph_rework_authorization_uses VALUES (?,'T-704',?)",
                         (args["authorization_id"], now_iso()))
        elif change == "extra_attempt":
            row = dict(conn.execute("SELECT * FROM attempt_history WHERE node_id=? AND ordinal=9",
                                    (_T704_REVIEW,)).fetchone())
            session = json.loads(row["session_ref_json"])
            session.pop("execution_session_ref")
            row.update(previous_attempt_id=row["attempt_id"], attempt_id=uuid4().hex, ordinal=10,
                       outcome="failed", verdict=None, session_ref_json=canonical_json(session))
            conn.execute(f"INSERT INTO attempt_history({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
                         tuple(row.values()))
        else:
            conn.execute("UPDATE tasks SET status_revision=status_revision+1 WHERE id='T-704'")
    if change != "stale_digest":
        args = _round4_args(stack.engine)
    _assert_rework_denied(stack, args, {
        "consumed": "authorization_replayed", "stale_digest": "context_mismatch",
    }.get(change, "state_conflict"))


def test_t704_rejection_limit_round4_missing_ninth_attempt_raises_engine_error(stack):
    _prepare_round4_rejection_limit_fixture(stack)
    with stack.db.transaction() as conn:
        graph = stack.engine._load_requirement_graph(conn, "T-704")
        reviews = [a for a in graph.attempt_history if a.node_id == _T704_REVIEW and a.ordinal < 9]
        before = list(conn.iterdump())
        with pytest.raises(EngineError, match="incomplete"):
            stack.engine._t704_additional_rejections_locked(
                conn, _T704_REVIEW, reviews, [a for a in reviews if a.outcome == "rejected"], frozenset(),
            )
        assert list(conn.iterdump()) == before


def test_t704_rejection_limit_next_round_requires_separate_registration(stack, monkeypatch):
    from server.rework_authorizations import REWORK_GRANTS, RejectionBinding, ReworkGrant

    fixture, _ = _prepare_round4_rejection_limit_fixture(stack)
    engine, tid = stack.engine, fixture["tid"]
    fourth = engine.delegated_rejection_limit_rework(**_round4_args(engine))
    delivery = _finish_graph_writer(stack, tid, "develop", "a" * 40, node_id=_T704_DEVELOP)
    review = engine.claim_requirement_graph_node(tid, _T704_REVIEW, "osaka-a1-01", executor="codex")
    engine.finish_requirement_graph_node(
        tid, _T704_REVIEW, review["attempt_id"], review["fence"], "osaka-a1-01",
        "Synthetic fifth rejection.", verdict="changes_requested",
        session_ref={"observed_head": delivery["commit_sha"], "no_code_changes_verified": True},
    )
    args = _rejection_limit_args(
        engine, authorization_quote="Synthetic test only", authorization_id="test-grant",
        authorization_at="2030-01-01T00:00:00+08:00",
    )
    _assert_rework_denied(stack, args, "forbidden")

    def event_id(kind, node_id=None):
        return stack.db.query_one(
            "SELECT MAX(id) AS id FROM task_events WHERE task_id=? AND event_type=? "
            "AND (? IS NULL OR json_extract(payload_json,'$.node_id')=?)", (tid, kind, node_id, node_id),
        )["id"]

    binding = RejectionBinding(
        prior_use_event_id=event_id("requirement_graph_rejection_limit_rework"),
        claim_event_id=event_id("requirement_graph_node_claimed", _T704_REVIEW),
        rejection_event_id=event_id("requirement_graph_node_rejected", _T704_REVIEW),
        review_attempt_id=review["attempt_id"], review_fence=review["fence"],
        writer_attempt_id=delivery["attempt_id"], writer_fence=delivery["fence"], commit_sha=delivery["commit_sha"],
    )
    grant = ReworkGrant("test-grant", "Ning", "Synthetic test only", "2030-01-01T00:00:00+08:00", binding)
    monkeypatch.setattr("server.engine.REWORK_GRANTS", {
        **REWORK_GRANTS, (tid, _T704_DEVELOP, _T704_REVIEW, 5): grant,
    })
    with stack.db.transaction() as conn:
        conn.execute("UPDATE task_events SET payload_json=json_remove(payload_json,'$.risk_acceptance') "
                     "WHERE id=?", (binding.prior_use_event_id,))
    _assert_rework_denied(stack, args, "state_conflict")
    with stack.db.transaction() as conn:
        conn.execute("UPDATE task_events SET payload_json=? WHERE id=?",
                     (canonical_json(fourth), binding.prior_use_event_id))
    audit = engine.delegated_rejection_limit_rework(**args)
    assert audit["rejection_round"] == 5
    assert audit["residual_risk_attempt_ids"] == fourth["residual_risk_attempt_ids"]
    assert audit["host_side_effects_verified_absent"] is False
    _assert_rework_denied(stack, args, "authorization_replayed")


@pytest.mark.parametrize("retry", ["none", "timeout", "split"])
def test_t704_rejection_limit_round4_audit_failure_rolls_back(stack, monkeypatch, retry):
    if retry == "split":
        _prepare_split_fixture(stack)
        args = _split_args(stack.engine)
    elif retry == "timeout":
        _prepare_timeout_retry_fixture(stack)
        args = _timeout_retry_args(stack.engine)
    else:
        _prepare_round4_rejection_limit_fixture(stack)
        args = _round4_args(stack.engine)
    original = stack.db.add_event

    def fail_audit(task_id, actor, event_type, *args, **kwargs):
        if event_type == "requirement_graph_rejection_limit_rework":
            raise EngineError("audit unavailable", code="audit_failed")
        return original(task_id, actor, event_type, *args, **kwargs)

    monkeypatch.setattr(stack.db, "add_event", fail_audit)
    _assert_rework_denied(stack, args, "audit_failed")
    monkeypatch.setattr(stack.db, "add_event", original)
    assert stack.engine.delegated_rejection_limit_rework(**args)["authorization_id"] == args["authorization_id"]


def test_t704_rejection_limit_rejects_previous_authorization_replay(stack):
    _prepare_rejection_limit_fixture(stack)
    args = _rejection_limit_args(stack.engine)
    stack.db.add_event("T-704", "muse", "requirement_graph_rejection_limit_rework", "old auth",
                       {"authorization_id": args["authorization_id"]})
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="already consumed"):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.parametrize("retry", ["none", "timeout", "split"])
def test_t704_rejection_limit_round4_concurrent_consumers_commit_once(stack, retry):
    if retry == "split":
        _prepare_split_fixture(stack)
        args = _split_args(stack.engine)
    elif retry == "timeout":
        _prepare_timeout_retry_fixture(stack)
        args = _timeout_retry_args(stack.engine)
    else:
        _prepare_round4_rejection_limit_fixture(stack)
        args = _round4_args(stack.engine)

    start = Barrier(2)
    other_db = Database(stack.db.path)
    other_engine = TaskEngine(other_db, stack.settings, NotificationDispatcher(
        other_db, stack.settings, ConsoleEmailProvider(),
    ))

    def consume(engine):
        start.wait(timeout=10)
        try:
            return engine.delegated_rejection_limit_rework(**args)
        except EngineError as exc:
            return exc.code

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(consume, [stack.engine, other_engine]))
    finally:
        other_db.close()
    assert sum(isinstance(result, dict) for result in outcomes) == 1
    assert outcomes.count("authorization_replayed") == 1
    assert stack.db.query_one(
        "SELECT COUNT(*) AS count FROM task_events WHERE event_type='requirement_graph_rejection_limit_rework' "
        "AND json_extract(payload_json,'$.authorization_id')=?", (args["authorization_id"],),
    )["count"] == 1
    assert stack.db.query_one(
        "SELECT COUNT(*) AS count FROM graph_rework_authorization_uses WHERE authorization_id=?",
        (args["authorization_id"],),
    )["count"] == 1


def test_t704_rejection_limit_rejects_publication_on_failed_retry(stack):
    _prepare_rejection_limit_fixture(stack, failed_retry_publication=True)
    args = _rejection_limit_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="unexpected rejection limit or delivery state"):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


def test_t704_rejection_limit_rejects_unapproved_retry_outcome(stack):
    _prepare_rejection_limit_fixture(stack, expired_retry=True)
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE node_id=? AND ordinal=3", (_T704_REVIEW,),
    )["outcome"] == "lease_expired"
    args = _rejection_limit_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="unexpected T-704 attempt or publication history"):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.parametrize("event_id,field,value", [
    (80340, "fence", 2),
    (80340, "fence", True),
    (80606, "attempt_id", "different-attempt"),
    (81700, "fence", 3),
    (81700, "attempt_id", "different-attempt"),
    (80436, "fence", 2),
    (80720, "fence", None),
    (81791, "fence", 3),
    (81791, "attempt_id", "different-attempt"),
    (81791, "rejection_round", 2),
    (80720, "max_reject_rounds", 3),
    (80436, "on_reject", _T704_REVIEW),
    (81634, "fence", 4),
    (81690, "attempt_id", "different-attempt"),
    (81692, "fence", 5),
    (81690, "content", '{"error":{"message":"Timed out","type":"timeout"}}'),
    (81698, "previous_fence", 4),
    (81698, "previous_attempt_id", "different-attempt"),
    (81698, "content", "unrelated rework"),
    (81473, "authorization_id", "different-authorization"),
])
def test_t704_rejection_limit_rejects_mismatched_history_without_consuming(
    stack, event_id, field, value,
):
    _prepare_rejection_limit_fixture(stack)
    with stack.db.transaction() as conn:
        if field == "content":
            conn.execute("UPDATE task_events SET content=? WHERE id=?", (value, event_id))
        else:
            event = conn.execute("SELECT payload_json FROM task_events WHERE id=?", (event_id,)).fetchone()
            payload = json.loads(event["payload_json"])
            payload[field] = value
            conn.execute("UPDATE task_events SET payload_json=? WHERE id=?",
                         (canonical_json(payload), event_id))
    args = _rejection_limit_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="unexpected T-704 attempt or publication history"):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.parametrize("retry_outcome", ["failed", "lease_expired"])
def test_generic_workspace_write_rework_keeps_proof_required_for_old_retries(stack, retry_outcome):
    fixture = _prepare_failed_graph_rework_fixture(
        stack, reviewer_permission_mode="workspace-write", reviewer_failed_retries=(retry_outcome,),
        develop_failed_retries=2,
    )
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="already started or succeeded"):
        stack.engine.request_rework(fixture["tid"], "generic retry", actor="muse",
                                    node_id=fixture["node_ids"]["develop"])
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.parametrize(("field", "wrong"), [
    ("task_id", "T-705"), ("develop_node_id", "node:T-704:prior"),
    ("downstream_node_id", "node:T-704:ning_release_decision"),
    ("authorized_by", "Wally"), ("authorization_quote", "A，再给 develop 一轮"),
    ("authorization_at", "2026-12-25T16:31:00+08:00"),
    ("authorization_quote", " "), ("authorization_at", "2026-12-25T16:31:00"),
    ("authorization_id", "different-action"),
    ("expected_context_digest", "0" * 64), ("feedback", " "),
])
def test_t704_rejection_limit_wrong_authorization_has_zero_mutation(stack, field, wrong):
    _prepare_rejection_limit_fixture(stack)
    args = _rejection_limit_args(stack.engine, **{field: wrong})
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.parametrize(("statement", "which"), [
    ("UPDATE tasks SET status='running' WHERE id='T-704'", None),
    ("UPDATE nodes SET status='succeeded' WHERE node_id=?", "independent_test"),
    ("UPDATE nodes SET status='running' WHERE node_id=?", "independent_test"),
    ("UPDATE nodes SET code_output='auto' WHERE node_id=?", "independent_test"),
    ("UPDATE nodes SET status='succeeded' WHERE node_id=?", "ning_release_decision"),
    ("UPDATE nodes SET status='running' WHERE node_id=?", "cue_verify"),
    ("UPDATE nodes SET status='succeeded' WHERE node_id=?", "deploy"),
])
def test_t704_rejection_limit_changed_state_fails_closed(stack, statement, which):
    fixture = _prepare_rejection_limit_fixture(stack)
    ids = fixture["node_ids"]
    parameters = () if which is None else (ids[which],)
    with stack.db.transaction() as conn:
        conn.execute(statement, parameters)
    args = _rejection_limit_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


def test_t704_rejection_limit_publication_proof_fails_closed(stack):
    _prepare_rejection_limit_fixture(stack, third_publication_proof=True)
    args = _rejection_limit_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_rejection_limit_rework(**args)
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", ["none", "timeout", "split"])
async def test_t704_rejection_limit_muse_only_tools_and_replay(stack, retry):
    from server.mcp_muse import create_muse_mcp

    if retry == "split":
        _prepare_split_fixture(stack)
        args = _split_args(stack.engine)
    elif retry == "timeout":
        _prepare_timeout_retry_fixture(stack)
        args = _timeout_retry_args(stack.engine)
    else:
        _prepare_rejection_limit_fixture(stack)
        args = _rejection_limit_args(stack.engine)
    muse = create_muse_mcp(stack.engine, stack.db)
    _, context = await muse.call_tool("get_t704_rejection_limit_context", {})
    assert context["context_digest"] == args["expected_context_digest"]
    if retry == "split":
        assert context["required_feedback"] == args["feedback"]
    else:
        assert "required_feedback" not in context
    tool_args = {
        key: value for key, value in args.items()
        if key not in {"task_id", "develop_node_id", "downstream_node_id"}
    }
    _, audit = await muse.call_tool("delegated_t704_rejection_limit_rework", tool_args)
    assert audit["authorization_id"] == args["authorization_id"]
    after = list(stack.db._conn.iterdump())
    replay = await muse.call_tool("delegated_t704_rejection_limit_rework", tool_args)
    assert replay.isError and replay.structuredContent["error"]["code"] == "authorization_replayed"
    assert list(stack.db._conn.iterdump()) == after


def test_one_time_recovery_preserves_history_and_gates(stack):
    fixture = _prepare_failed_graph_rework_fixture(stack, t704=True)
    args = _recovery_args(stack.engine)
    ids = fixture["node_ids"]
    for row in fixture["history_before"]["attempt_history"]:
        if row["node_id"] == _T704_REVIEW:
            assert "code.push" in json.loads(row["permissions_snapshot_json"])
            assert "server-ops" in json.loads(row["capabilities_snapshot_json"])
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="downstream Node"):
        stack.engine.request_rework("T-704", "retry", actor="muse", node_id=_T704_DEVELOP)
    assert list(stack.db._conn.iterdump()) == before
    audit = stack.engine.delegated_one_time_graph_recovery(**args)
    assert audit == {
        **args, "operator": "muse", "residual_risk_accepted": True,
        "old_status": {"task": "failed", "root": "failed", "failed_node": "failed",
                       "downstream_node": "blocked"},
        "new_status": {"task": "running", "root": "running", "failed_node": "pending",
                       "downstream_node": "pending"},
        "pending_dependency_node_ids": [ids["cue_verify"], ids["ning_release_decision"], ids["deploy"]],
    }
    event = stack.db.query_one(
        "SELECT actor,payload_json FROM task_events WHERE task_id='T-704' "
        "AND event_type='requirement_graph_one_time_recovery'",
    )
    assert event["actor"] == "muse" and json.loads(event["payload_json"]) == audit
    history = fixture["history_before"]
    assert {table: fixture["task_records"](table) for table in history} == history
    assert stack.db.get_task("T-704")["status"] == "running"
    assert {node["node_key"]: node["status"] for node in fixture["task_records"]("nodes")} == {
        key: "pending" if key in {"develop", "independent_test", "cue_verify",
                                  "ning_release_decision", "deploy"} else "succeeded"
        for key in ids
    }
    after = list(stack.db._conn.iterdump())
    for replay in (args, _recovery_args(stack.engine)):
        with pytest.raises(EngineError, match="already consumed"):
            stack.engine.delegated_one_time_graph_recovery(**replay)
    assert list(stack.db._conn.iterdump()) == after
    _assert_resumed_graph_stops_at_release_gate(stack, fixture, "osaka-a1-01")


@pytest.mark.asyncio
async def test_one_time_recovery_muse_requires_every_field_and_rejects_replay(stack):
    from server.mcp_muse import create_muse_mcp

    _prepare_failed_graph_rework_fixture(stack, t704=True)
    muse = create_muse_mcp(stack.engine, stack.db)
    read = "get_delegated_one_time_graph_recovery_context"
    write = "delegated_one_time_graph_recovery"
    args = _recovery_args(stack.engine)
    _, context = await muse.call_tool(read, _T704_TARGET)
    assert context["context_digest"] == args["expected_context_digest"]
    before = list(stack.db._conn.iterdump())
    for missing in args:
        denied = await muse.call_tool(write, {k: v for k, v in args.items() if k != missing})
        assert denied.isError and denied.structuredContent["error"]["code"] == "invalid_arguments"
    assert list(stack.db._conn.iterdump()) == before
    _, result = await muse.call_tool(write, args)
    assert result["authorization_id"] == args["authorization_id"]
    after = list(stack.db._conn.iterdump())
    replay = await muse.call_tool(write, args)
    assert replay.isError and replay.structuredContent["error"]["code"] == "authorization_replayed"
    assert list(stack.db._conn.iterdump()) == after


@pytest.mark.parametrize(("field", "wrong"), [
    ("task_id", "T-705"), ("downstream_node_id", "node:T-704:ning_release_decision"),
    ("failed_node_id", "node:T-704:prior"), ("authorized_by", "muse"), ("actor", "admin"),
    ("authorization_quote", "B,一次性例外救 T-704"), ("authorization_at", "2026-12-25T12:34:20+08:00"),
    ("authorization_id", ""), ("authorization_id", "different-id"),
    ("reason", "不接受无法证明无宿主副作用的残余风险"), ("expected_context_digest", "0" * 64),
])
def test_one_time_recovery_wrong_binding_changes_nothing(stack, field, wrong):
    _prepare_failed_graph_rework_fixture(stack, t704=True)
    args = _recovery_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_one_time_graph_recovery(**{**args, field: wrong})
    assert list(stack.db._conn.iterdump()) == before


@pytest.mark.parametrize("change", [
    "UPDATE tasks SET status='running'",
    "UPDATE requirements SET status='running'",
    "UPDATE nodes SET status='succeeded' WHERE node_key='develop'",
    "UPDATE nodes SET status='succeeded' WHERE node_key='independent_test'",
    "UPDATE nodes SET status='running' WHERE node_key='independent_test'",
    "UPDATE nodes SET status='pending' WHERE node_key='independent_test'",
    "UPDATE nodes SET code_output='auto' WHERE node_key='independent_test'",
    "UPDATE nodes SET require_verdict=0,on_reject=NULL WHERE node_key='independent_test'",
    "UPDATE nodes SET on_reject='needs_human' WHERE node_key='independent_test'",
    "UPDATE nodes SET kind='approval',execution_mode='interactive',workspace_policy='none',"
    "code_input_json=json_quote('none') WHERE node_key='independent_test'",
    "UPDATE nodes SET kind='agent',required_gate=0 WHERE node_key='ning_release_decision'",
    "DELETE FROM node_dependencies WHERE node_id='node:T-704:deploy'",
    "UPDATE nodes SET status='succeeded' WHERE node_key='cue_verify'",
], ids=["task", "root", "develop", "succeeded", "running", "pending", "code-output",
        "verdict", "reject-target", "approval", "missing-gate", "deploy-edge", "cue"])
def test_one_time_recovery_rejects_changed_graph_even_with_fresh_digest(stack, change):
    _prepare_failed_graph_rework_fixture(stack, t704=True)
    with stack.db.transaction() as conn:
        conn.execute(change)
    args = _recovery_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_one_time_graph_recovery(**args)
    assert list(stack.db._conn.iterdump()) == before


def _insert_review_history(stack, review_id, *, first_change=None):
    # Seed legacy snapshots directly. Finished attempts are immutable in SQLite.
    node = stack.db.query_one("SELECT * FROM nodes WHERE node_id=?", (review_id,))
    with stack.db.transaction() as conn:
        for ordinal in (1, 2):
            execution = {"no_code_changes_verified": True, "observed_head": "a" * 40}
            session = {"worker_id": "osaka-a1-01", "permission_mode": node["permission_mode"],
                       "code_output": "none", "execution_session_ref": execution}
            permissions = json.loads(node["session_permissions_max_json"])
            capabilities = ["codex", "linux", "server-ops"] if review_id == _T704_REVIEW else [
                "codex", "macos", "local-dev",
            ]
            fields = {"outcome": "rejected", "verdict": "changes_requested", "executor": "codex"}
            if ordinal == 1:
                if first_change == "over-ceiling":
                    permissions.append("task.review")
                elif first_change == "missing-grant":
                    permissions.clear()
                elif first_change == "missing-capability":
                    capabilities.clear()
                elif first_change == "published":
                    execution["published_branch"] = "agent/reviewer"
                elif first_change == "commit":
                    session["commit_sha"] = "b" * 40
                elif first_change == "nested-publication":
                    execution["upstream_artifacts"] = [{"pushed": True}]
                elif first_change == "execution-output":
                    execution["code_output"] = "auto"
                elif first_change == "missing-proof":
                    del execution["no_code_changes_verified"]
                elif first_change in ("running", "completed"):
                    fields["outcome"] = first_change
                elif first_change == "verdict":
                    fields["verdict"] = None
                elif first_change == "dot":
                    fields["executor"] = "dot"
            conn.execute(
                "INSERT INTO attempt_history(attempt_id,task_id,requirement_id,node_id,ordinal,"
                "owner_kind,executor,outcome,verdict,permissions_snapshot_json,capabilities_snapshot_json,"
                "session_ref_json,previous_attempt_id,created_at) VALUES (?,?,?,?,?,'agent',?,?,?,?,?,?,?,?)",
                (f"review-{ordinal}", node["task_id"], node["requirement_id"], review_id, ordinal,
                 fields["executor"], fields["outcome"], fields["verdict"], canonical_json(permissions),
                 canonical_json(capabilities), canonical_json(session), "review-1" if ordinal == 2 else None,
                 now_iso()),
            )


@pytest.mark.parametrize("change", [
    None, "over-ceiling", "missing-grant", "missing-capability", "published", "commit",
    "nested-publication", "execution-output", "missing-proof", "running", "completed", "verdict", "dot",
])
def test_one_time_recovery_checks_earlier_attempt_atomically(stack, change):
    _prepare_failed_graph_rework_fixture(stack, t704=True, no_review=True)
    _insert_review_history(stack, _T704_REVIEW, first_change=change)
    args = _recovery_args(stack.engine)
    if change is None:
        assert stack.engine.delegated_one_time_graph_recovery(**args)["residual_risk_accepted"]
        return
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError):
        stack.engine.delegated_one_time_graph_recovery(**args)
    assert list(stack.db._conn.iterdump()) == before


def test_one_time_recovery_requires_review_attempt_history(stack):
    _prepare_failed_graph_rework_fixture(stack, t704=True, no_review=True)
    args = _recovery_args(stack.engine)
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="history"):
        stack.engine.delegated_one_time_graph_recovery(**args)
    assert list(stack.db._conn.iterdump()) == before


def test_one_time_recovery_concurrent_consumers_commit_once(stack):
    _prepare_failed_graph_rework_fixture(stack, t704=True)
    args = _recovery_args(stack.engine)

    def recover():
        try:
            stack.engine.delegated_one_time_graph_recovery(**args)
        except EngineError as exc:
            return exc.code
        return "success"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [pool.submit(recover) for _ in range(2)]
    assert sorted(f.result() for f in results) == ["authorization_replayed", "success"]
    assert stack.db.query_one("SELECT COUNT(*) AS n FROM graph_recovery_authorizations")["n"] == 1
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE event_type='requirement_graph_one_time_recovery'",
    )["n"] == 1


def test_one_time_recovery_stale_context_and_audit_failure_do_not_consume(stack, monkeypatch):
    _prepare_failed_graph_rework_fixture(stack, t704=True)
    stale = _recovery_args(stack.engine)
    stack.engine.reroute_requirement_graph_node(
        "T-704", _T704_DEVELOP, "gpt-6.3-astra", "Change model before recovery.", actor="muse",
    )
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="context changed"):
        stack.engine.delegated_one_time_graph_recovery(**stale)
    assert list(stack.db._conn.iterdump()) == before
    args = _recovery_args(stack.engine)
    add_event = stack.db.add_event

    def fail_audit(task_id, actor, event_type, *args, **kwargs):
        if event_type == "requirement_graph_one_time_recovery":
            raise sqlite3.OperationalError("audit write failed")
        return add_event(task_id, actor, event_type, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(stack.db, "add_event", fail_audit)
        with pytest.raises(sqlite3.OperationalError, match="audit write failed"):
            stack.engine.delegated_one_time_graph_recovery(**args)
    assert list(stack.db._conn.iterdump()) == before
    assert stack.engine.delegated_one_time_graph_recovery(**args)["residual_risk_accepted"]


@pytest.mark.parametrize("mode", ["readonly", "workspace-write"])
def test_failed_graph_rework_does_not_exceed_ceiling_even_for_safe_grants(stack, mode):
    fixture = _prepare_failed_graph_rework_fixture(stack, reviewer_permission_mode=mode, no_review=True)
    _insert_review_history(stack, fixture["node_ids"]["independent_test"], first_change="over-ceiling")
    before = list(stack.db._conn.iterdump())
    with pytest.raises(EngineError, match="downstream Node"):
        stack.engine.request_rework(fixture["tid"], "retry", node_id=fixture["node_ids"]["develop"])
    assert list(stack.db._conn.iterdump()) == before


def test_failed_graph_rework_unknown_permission_mode_fails_closed(stack):
    fixture = _prepare_failed_graph_rework_fixture(stack)
    review = next(node for node in stack.engine._graph_nodes(stack.db._conn, fixture["tid"])
                  if node["node_key"] == "independent_test")
    assert not stack.engine._graph_verdict_reopen_permissions_are_safe_locked(
        stack.db._conn, fixture["tid"], {**review, "permission_mode": "unknown"},
        allow_workspace_write=True,
    )


@pytest.mark.parametrize("reject_target", ["develop", "prior"])
def test_failed_graph_rework_resets_workspace_write_verdict_and_blocked_tail(
    stack, reject_target,
):
    fixture = _prepare_failed_graph_rework_fixture(stack, reject_target=reject_target)
    task = fixture["task"]
    tid = fixture["tid"]
    root = fixture["root"]
    node_ids = fixture["node_ids"]
    review_attempts = fixture["review_attempts"]
    history_before = fixture["history_before"]
    task_records = fixture["task_records"]
    reopened = stack.engine.request_rework(
        tid, "Retry develop after the failed second-round attempt.",
        actor="muse", node_id=node_ids["develop"],
    )

    assert reopened["status"] == "running"
    assert reopened["graph_rework"]["root_status"] == "running"
    assert reopened["graph_rework"]["task_status"] == "running"
    assert reopened["graph_rework"]["reset_review_node_ids"] == [node_ids["independent_test"]]
    assert reopened["graph_rework"]["reset_blocked_descendant_node_ids"] == [
        node_ids["cue_verify"], node_ids["ning_release_decision"], node_ids["deploy"],
    ]
    for key in ("develop", "independent_test", "cue_verify", "deploy", "ning_release_decision"):
        assert stack.db.query_one(
            "SELECT status FROM nodes WHERE task_id=? AND node_id=?", (tid, node_ids[key]),
        )["status"] == "pending"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE task_id=? AND node_id=?", (tid, node_ids["prior"]),
    )["status"] == "succeeded"
    assert {table: task_records(table) for table in history_before} == history_before

    audit_row = stack.db.query_one(
        "SELECT actor,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened' ORDER BY id DESC LIMIT 1",
        (tid,),
    )
    audit = json.loads(audit_row["payload_json"])
    assert audit_row["actor"] == "muse"
    assert audit["reset_reviews"][0]["node_id"] == node_ids["independent_test"]
    assert audit["reset_reviews"][0]["previous_attempt_id"] == review_attempts[-1]["attempt_id"]
    assert audit["reset_reviews"][0]["previous_fence"] == review_attempts[-1]["fence"]
    assert audit["reset_reviews"][0]["previous_outcome"] == "rejected"
    assert audit["reset_reviews"][0]["verdict"] == "changes_requested"
    assert audit["reset_reviews"][0]["rejection_round"] == 2
    assert audit["reset_blocked_descendant_node_ids"] == [
        node_ids["cue_verify"], node_ids["ning_release_decision"], node_ids["deploy"],
    ]

    _assert_resumed_graph_stops_at_release_gate(stack, fixture, "mac-local")


def _assert_resumed_graph_stops_at_release_gate(stack, fixture, reviewer, *, feedback=None):
    tid, node_ids = fixture["tid"], fixture["node_ids"]
    review_attempts = fixture["review_attempts"]
    resumed = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert resumed["node_id"] == node_ids["develop"]
    if feedback:
        assert resumed["fence"] == (15 if "retry_use" in fixture else 14)
        rework = resumed["node"]["rework_feedback"]
        assert rework["reason"] == feedback
        if "retry_use" in fixture:
            assert rework["previous_attempt_id"] == _SPLIT_ATTEMPT
            assert rework["rejected_artifacts"][0]["id"] == fixture["evidence"]["id"]
    resumed_delivery = {
        "published_branch": graph_attempt_branch(tid, resumed["node_id"], resumed["attempt_id"]),
        "commit_sha": _SPLIT_HEAD if "retry_use" in fixture else "d" * 40,
    }
    stack.engine.finish_requirement_graph_node(
        tid, resumed["node_id"], resumed["attempt_id"], resumed["fence"],
        "osaka-a1-01", "retried develop successfully", session_ref=resumed_delivery,
    )
    stack.engine.refresh_requirement_graph(tid)
    resumed_review = stack.engine.claim_requirement_graph_node(
        tid, node_ids["independent_test"], reviewer, executor="codex",
    )
    assert resumed_review["node_id"] == node_ids["independent_test"]
    assert resumed_review["upstream_artifacts"][0]["commit_sha"] == resumed_delivery["commit_sha"]
    assert resumed_review["fence"] > review_attempts[-1]["fence"]
    stack.engine.finish_requirement_graph_node(
        tid, resumed_review["node_id"], resumed_review["attempt_id"], resumed_review["fence"],
        resumed_review["worker_id"], "independent test approved", verdict="approved",
        session_ref={"observed_head": resumed_delivery["commit_sha"], "no_code_changes_verified": True},
    )
    resumed_cue = stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    )
    assert resumed_cue["node_id"] == node_ids["cue_verify"]
    stack.engine.finish_requirement_graph_node(
        tid, resumed_cue["node_id"], resumed_cue["attempt_id"], resumed_cue["fence"],
        resumed_cue["worker_id"], "Cue verification passed",
        session_ref={"observed_head": resumed_delivery["commit_sha"]},
    )
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE task_id=? AND node_id=?", (tid, node_ids["ning_release_decision"]),
    )["status"] == "in_review"
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE task_id=? AND node_id=?", (tid, node_ids["deploy"]),
    )["status"] == "pending"
    assert stack.engine.claim_next_requirement_graph_node(
        "osaka-a1-01", available_executors=["codex"],
    ) is None


def test_failed_graph_rework_allows_readonly_verdict_review(stack):
    fixture = _prepare_failed_graph_rework_fixture(
        stack,
        reviewer_permission_mode="readonly",
        reviewer_code_output="auto",
        reviewer_capabilities=("codex", "linux", "server-ops"),
    )
    tid = fixture["tid"]
    node_ids = fixture["node_ids"]

    reopened = stack.engine.request_rework(
        tid, "Retry develop after the failed readonly review path.",
        actor="muse", node_id=node_ids["develop"],
    )

    assert reopened["status"] == "running"
    assert reopened["graph_rework"]["reset_review_node_ids"] == [
        node_ids["independent_test"],
    ]
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE task_id=? AND node_id=?",
        (tid, node_ids["independent_test"]),
    )["status"] == "pending"


@pytest.mark.parametrize("source", ["sealed", "historical", "push-ceiling"])
def test_failed_graph_rework_rejects_unsafe_grants_even_with_clean_checkout(stack, source):
    fixture = _prepare_failed_graph_rework_fixture(
        stack,
        reviewer_capabilities=(("codex", "macos") if source == "push-ceiling" else ("server-ops",)),
        reviewer_session_permissions=(
            [*_PERMISSIONS, "code.write", "code.push"] if source == "push-ceiling" else None
        ),
    )
    if source == "historical":
        with stack.db.transaction() as conn:
            conn.execute("UPDATE nodes SET required_capabilities_json='[]' WHERE node_key='independent_test'")
    tid = fixture["tid"]
    node_ids = fixture["node_ids"]

    before_graph = stack.engine.get_requirement_graph_state(tid)
    before_task = stack.db.get_task(tid)
    before_events = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (tid,),
    )["n"]
    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded") as denied:
        stack.engine.request_rework(
            tid, "Retry develop after the failed Osaka review attempt.",
            actor="muse", node_id=node_ids["develop"],
        )
    assert denied.value.code == "state_conflict"
    assert stack.engine.get_requirement_graph_state(tid) == before_graph
    assert stack.db.get_task(tid) == before_task
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (tid,),
    )["n"] == before_events


@pytest.mark.parametrize("unsafe_case", ["auto_output", "server_ops", "publication_proof"])
def test_failed_graph_rework_rejects_unsafe_workspace_write_verdict_atomically(stack, unsafe_case):
    config = {
        "auto_output": {"reviewer_code_output": "auto"},
        "server_ops": {
            "reviewer_code_output": "none",
            "reviewer_capabilities": ("codex", "linux", "server-ops"),
            "reviewer_session_ref_extra": {"host_operation": "docker compose ps"},
        },
        "publication_proof": {"reviewer_code_output": "none", "publication_proof": True},
    }[unsafe_case]
    fixture = _prepare_failed_graph_rework_fixture(stack, **config)
    tid = fixture["tid"]
    node_ids = fixture["node_ids"]
    before_graph = stack.engine.get_requirement_graph_state(tid)
    before_task = stack.db.get_task(tid)
    before_events = stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (tid,),
    )["n"]

    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded") as denied:
        stack.engine.request_rework(
            tid, "unsafe reviewer must remain fail-closed", actor="muse", node_id=node_ids["develop"],
        )

    assert denied.value.code == "state_conflict"
    assert stack.engine.get_requirement_graph_state(tid) == before_graph
    assert stack.db.get_task(tid) == before_task
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=?", (tid,),
    )["n"] == before_events


def _seed_failed_graph_with_started_downstream(stack, downstream_status):
    task, root = _root_graph(stack, max_retries=0, nodes=[
        {"key": "failed"}, {"key": "downstream", "dependencies": ("@failed",)},
    ])
    tid = task["id"]
    failed_id, downstream_id = (f"node:{tid}:{key}" for key in ("failed", "downstream"))
    first = stack.engine.claim_requirement_graph_node(tid, failed_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, failed_id, first["attempt_id"], first["fence"], "osaka-a1-01", "first result",
    )
    downstream = stack.engine.claim_requirement_graph_node(tid, downstream_id, "osaka-a1-01")
    if downstream_status == "succeeded":
        stack.engine.finish_requirement_graph_node(
            tid, downstream_id, downstream["attempt_id"], downstream["fence"],
            "osaka-a1-01", "downstream result",
        )
    with stack.db.transaction() as conn:
        conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (failed_id,))
        conn.execute("UPDATE requirements SET status='running' WHERE requirement_id=?", (root,))
        conn.execute(
            "UPDATE tasks SET status='running',needs_human=0,finished_at=NULL WHERE id=?", (tid,),
        )
    failed = stack.engine.claim_requirement_graph_node(tid, failed_id, "osaka-a1-01")
    return task, root, failed_id, downstream_id, failed, downstream


def test_failed_graph_rework_rejects_succeeded_downstream_atomically(stack):
    task, root, failed_id, downstream_id, failed, downstream = _seed_failed_graph_with_started_downstream(
        stack, "succeeded",
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], failed_id, failed["attempt_id"], failed["fence"],
        "osaka-a1-01", "failed result", outcome="failed",
    )
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (downstream_id,))["status"] == "succeeded"
    before = stack.engine.get_requirement_graph_state(task["id"])
    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded") as denied:
        stack.engine.request_rework(task["id"], "retry failed", actor="muse", node_id=failed_id)
    assert denied.value.code == "state_conflict"
    assert stack.engine.get_requirement_graph_state(task["id"]) == before


def test_failed_graph_rework_rejects_running_downstream_atomically(stack, monkeypatch):
    task, root, failed_id, downstream_id, failed, downstream = _seed_failed_graph_with_started_downstream(
        stack, "running",
    )

    def preserve_running_downstream(conn, task_row, root_requirement_id):
        conn.execute(
            "UPDATE requirements SET status='failed' WHERE requirement_id=?",
            (root_requirement_id,),
        )
        stack.db.update_task(
            task_row["id"], status="failed", needs_human=True, finished_at=now_iso(),
        )
        return {"root_status": "failed", "task_status": "failed", "changed": True}

    monkeypatch.setattr(stack.engine, "_rollup_requirement_graph_locked", preserve_running_downstream)
    stack.engine.finish_requirement_graph_node(
        task["id"], failed_id, failed["attempt_id"], failed["fence"],
        "osaka-a1-01", "failed result", outcome="failed",
    )
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (downstream_id,))["status"] == "running"
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?", (downstream["attempt_id"],),
    )["outcome"] == "running"
    before = stack.engine.get_requirement_graph_state(task["id"])
    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded") as denied:
        stack.engine.request_rework(task["id"], "retry failed", actor="muse", node_id=failed_id)
    assert denied.value.code == "state_conflict"
    assert stack.engine.get_requirement_graph_state(task["id"]) == before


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


@pytest.mark.parametrize("downstream_kind", ["approval", "write_verdict"])
def test_request_rework_never_resets_approval_or_side_effect_verdict_nodes(stack, downstream_kind):
    review = {
        "key": "review", "dependencies": ("@design",), "require_verdict": True,
        "on_reject": "@design",
    }
    if downstream_kind == "approval":
        review.update(kind="approval", execution_mode="interactive")
    else:
        review["permission_mode"] = "workspace-write"
    task, _ = _root_graph(stack, nodes=[{"key": "design"}, review])
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "design ready",
    )
    if downstream_kind == "approval":
        assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (review_id,))["status"] == "in_review"
    else:
        reviewer = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
        stack.engine.finish_requirement_graph_node(
            tid, review_id, reviewer["attempt_id"], reviewer["fence"], "osaka-a1-01",
            "blocked after review", verdict="blocked",
        )

    with pytest.raises(EngineError, match="downstream Node.*already started or succeeded") as denied:
        stack.engine.request_rework(tid, "please revise design", actor="muse", node_id=design_id)
    assert denied.value.code == "state_conflict"
    assert denied.value.context["downstream_node_ids"] == [review_id]
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (review_id,))["status"] in {
        "in_review", "blocked",
    }
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened'", (tid,),
    )["n"] == 0


def test_request_rework_does_not_clear_an_unrelated_graph_human_question(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "design"},
        {"key": "review", "dependencies": ("@design",), "require_verdict": True,
         "on_reject": "@design"},
    ])
    tid = task["id"]
    design_id, review_id = f"node:{tid}:design", f"node:{tid}:review"
    design = stack.engine.claim_requirement_graph_node(tid, design_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, design_id, design["attempt_id"], design["fence"], "osaka-a1-01", "design ready",
    )
    review = stack.engine.claim_requirement_graph_node(tid, review_id, "osaka-a1-01")
    stack.engine.finish_requirement_graph_node(
        tid, review_id, review["attempt_id"], review["fence"], "osaka-a1-01",
        "needs a human decision", verdict="blocked",
    )
    stack.db.update_task(tid, blocking_question="Unrelated human question", needs_human=True)

    with pytest.raises(EngineError, match="different graph question") as denied:
        stack.engine.request_rework(tid, "revise design", actor="muse", node_id=design_id)
    assert denied.value.code == "state_conflict"
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (design_id,))["status"] == "succeeded"
    assert stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (review_id,))["status"] == "in_review"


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


@pytest.mark.parametrize("invalid", ["short_sha", "null_sha", "foreign_branch", "missing_evidence"])
def test_required_delivery_cannot_release_invalid_or_held_attempt(stack, invalid):
    task, _ = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write", "require_code_delivery": True},
        {"key": "review", "dependencies": ("@writer",), "code_input": "none"},
    ])
    tid = task["id"]
    node_id = f"node:{tid}:writer"
    if invalid == "missing_evidence":
        with stack.db.transaction() as conn:
            conn.execute("UPDATE nodes SET acceptance='Attach evidence.' WHERE node_id=?", (node_id,))
    claim = stack.engine.claim_requirement_graph_node(tid, node_id, "osaka-a1-01")
    attempt_id = claim["attempt_id"]
    ref = {"published_branch": graph_attempt_branch(tid, node_id, attempt_id), "commit_sha": "a" * 40}
    if invalid == "foreign_branch":
        ref["published_branch"] = graph_attempt_branch(tid, node_id, "other-attempt")
    elif invalid == "short_sha":
        ref["commit_sha"] = "abc1234"
    elif invalid == "null_sha":
        ref["commit_sha"] = "0" * 40
    result = stack.engine.finish_requirement_graph_node(
        tid, node_id, attempt_id, claim["fence"], "osaka-a1-01",
        "Published.\nAgentTodo acceptance: satisfied", session_ref=ref,
    )
    assert result["node_status"] == "in_review"
    if invalid == "missing_evidence":
        assert result["completion_reason"] == "evidence_missing"
    with pytest.raises(EngineError) as error:
        stack.engine.recover_requirement_graph_delivery(tid, node_id, attempt_id)
    assert error.value.code == ("state_conflict" if invalid == "missing_evidence" else "missing_code_input")
    assert stack.engine.get_requirement_graph_state(tid)["graph"]["deliverables"] == []
    assert stack.engine.list_ready_requirement_nodes(tid) == []


def test_required_code_delivery_rework_preserves_each_attempt_and_approval(stack):
    task, _ = _root_graph(stack, nodes=[
        {"key": "writer", "permission_mode": "workspace-write", "require_code_delivery": True},
        {"key": "gate", "kind": "approval", "execution_mode": "interactive", "required_gate": True,
         "dependencies": ("@writer",), "require_verdict": True, "on_reject": "@writer"},
    ])
    tid = task["id"]
    first = _finish_graph_writer(stack, tid, "writer", "a" * 40)
    gate = f"node:{tid}:gate"
    with pytest.raises(EngineError):
        stack.engine.decide_requirement_graph_approval(tid, gate, approved=True, actor="muse")
    stack.engine.decide_requirement_graph_approval(tid, gate, approved=False, note="Revise the patch")
    second = _finish_graph_writer(stack, tid, "writer", "b" * 40)
    with pytest.raises(EngineError) as stale:
        stack.engine.recover_requirement_graph_delivery(tid, first["node_id"], first["attempt_id"])
    assert stale.value.code == "stale_attempt"
    state = stack.engine.get_requirement_graph_state(tid)
    assert not state["root_acceptance"]["awaiting_human_acceptance"]
    assert sorted((d["code_delivery"] for d in state["graph"]["deliverables"]),
                  key=lambda d: d["fence"]) == [first, second]
    stack.engine.decide_requirement_graph_approval(tid, gate, approved=True)
    state = stack.engine.get_requirement_graph_state(tid)
    assert state["root_acceptance"]["awaiting_human_acceptance"]
    approval = next(a for a in state["graph"]["attempt_history"] if a["verdict"] == "approved")
    assert approval["session_ref"]["upstream_artifacts"] == [second]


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
    _register_cue_worker(stack)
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
    _insert_node(
        stack.db, task["id"], child_id, child_node_id, key="work",
        capabilities=[],
        instruction="Inspect the parent checkpoint.",
        acceptance="Confirm the checkpoint is usable.",
        legacy_stage_config={"default_executor": "cue"},
    )
    _activate(stack.engine, task, root)
    assert [item["node_id"] for item in stack.engine.list_ready_requirement_nodes(task["id"])] == [parent_id]

    parent_attempt = stack.engine.claim_requirement_graph_node(task["id"], parent_id, "osaka-a1-01")
    yielded = stack.engine.yield_requirement_graph_node_for_children(
        task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
        "osaka-a1-01", child_id, "child plan is ready",
    )
    assert yielded["ok"] is True
    assert [item["node_id"] for item in stack.engine.list_ready_requirement_nodes(task["id"])] == [child_node_id]
    child_attempt = stack.engine.claim_requirement_graph_node(task["id"], child_node_id, "mac-local")
    stack.engine.finish_requirement_graph_node(
        task["id"], child_node_id, child_attempt["attempt_id"], child_attempt["fence"],
        "mac-local", "child complete\nAgentTodo acceptance: satisfied",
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


def test_expand_plan_runs_one_writer_with_parallel_readonly_and_parent_integrates_delivery(stack):
    task, root, parent_id, parent_attempt = _expandable_writer_graph(stack)
    expanded = stack.engine.expand_requirement_graph(
        task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
        "osaka-a1-01", 0, {"goal": "parent-owned integration"},
        [
            _child_spec("write", permission_mode="workspace-write", require_code_delivery=True),
            _child_spec("review", required_permissions=["code.read", "task.claim", "task.submit"]),
        ],
        "Split implementation and independent review.", parent_commit_sha="c" * 40,
    )
    child_id = expanded["child_requirement_id"]
    assert expanded["node_status"] == "waiting_children"
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id=?",
        (parent_attempt["attempt_id"],),
    )["outcome"] == "yielded"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=? AND outcome='running'",
        (parent_id,),
    )["n"] == 0

    ready = stack.engine.list_ready_requirement_nodes(task["id"])
    assert {item["node_key"] for item in ready} == {"write", "review"}
    child_nodes = {item["node_key"]: item["node_id"] for item in ready}
    writer = stack.engine.claim_requirement_graph_node(
        task["id"], child_nodes["write"], "osaka-a1-01",
    )
    reviewer = stack.engine.claim_requirement_graph_node(
        task["id"], child_nodes["review"], "mac-local",
    )
    assert writer["current_delivery"]["commit_sha"] == reviewer["current_delivery"]["commit_sha"] == "c" * 40
    report = stack.engine.upload_requirement_graph_node_evidence(
        task["id"], child_nodes["review"], reviewer["attempt_id"], reviewer["fence"],
        "mac-local",
        AttachmentUpload(
            filename="review.md",
            content_base64=base64.b64encode(b"independent child review").decode("ascii"),
            media_type="text/markdown",
        ),
    )
    delivery_sha = "a" * 40
    writer_branch = graph_attempt_branch(task["id"], child_nodes["write"], writer["attempt_id"])
    stack.engine.finish_requirement_graph_node(
        task["id"], child_nodes["write"], writer["attempt_id"], writer["fence"],
        "osaka-a1-01", "implementation completed\nAgentTodo acceptance: satisfied",
        session_ref={"observed_head": "c" * 40, "published_branch": writer_branch, "commit_sha": delivery_sha},
    )
    stack.engine.finish_requirement_graph_node(
        task["id"], child_nodes["review"], reviewer["attempt_id"], reviewer["fence"],
        "mac-local", "independent review completed\nAgentTodo acceptance: satisfied",
        session_ref={"observed_head": "c" * 40},
    )
    assert stack.db.query_one(
        "SELECT requirement_id,node_id,attempt_id FROM artifacts WHERE artifact_id=?",
        (report["id"],),
    ) == {
        "requirement_id": child_id,
        "node_id": child_nodes["review"],
        "attempt_id": reviewer["attempt_id"],
    }
    child_statuses = {
        row["node_key"]: row["status"]
        for row in stack.db.query_all(
            "SELECT node_key,status FROM nodes WHERE requirement_id=?", (child_id,),
        )
    }
    assert child_statuses == {"write": "succeeded", "review": "succeeded"}
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
    )["status"] == "ready"

    resumed = stack.engine.claim_requirement_graph_node(
        task["id"], parent_id, "osaka-a1-01",
    )
    assert resumed["fence"] == 2
    assert resumed["current_delivery"]["commit_sha"] == delivery_sha
    assert resumed["child_requirement"]["requirement_id"] == child_id
    child_reports = {item["node_key"]: item for item in resumed["child_requirement"]["nodes"]}
    assert child_reports["review"]["artifacts"][0]["id"] == report["id"]
    assert child_reports["write"]["code_delivery"]["commit_sha"] == delivery_sha

    parent_branch = graph_attempt_branch(task["id"], parent_id, resumed["attempt_id"])
    final_sha = "b" * 40
    stack.engine.finish_requirement_graph_node(
        task["id"], parent_id, resumed["attempt_id"], resumed["fence"],
        "osaka-a1-01", "integrated child delivery",
        session_ref={
            "observed_head": delivery_sha,
            "published_branch": parent_branch,
            "commit_sha": final_sha,
        },
    )
    state = stack.engine.get_requirement_graph_state(task["id"])
    root_deliveries = [
        item for item in state["graph"]["deliverables"]
        if item["requirement_id"] == root and item["code_delivery"]
    ]
    assert len(root_deliveries) == 1
    assert root_deliveries[0]["code_delivery"]["attempt_id"] == resumed["attempt_id"]
    accepted = stack.engine.accept_requirement_graph(task["id"], "parent integrated child output", actor="admin")
    assert accepted["status"] == "done"


def test_expand_plan_rejects_invalid_child_mechanics_without_yielding_parent(stack):
    task, _root, parent_id, attempt = _expandable_writer_graph(stack)
    good_writer = _child_spec(
        "write", permission_mode="workspace-write", require_code_delivery=True,
    )
    valid_read = _child_spec("read")
    too_many = [_child_spec(f"node-{index}") for index in range(9)]
    incomplete = {**valid_read, "acceptance": " "}
    cycle = [
        _child_spec("left", depends_on=["right"]),
        _child_spec("right", depends_on=["left"]),
    ]
    multiple_writers = [
        good_writer,
        _child_spec("write-2", permission_mode="workspace-write", require_code_delivery=True),
    ]
    over_permission = _child_spec(
        "over-permission",
        required_permissions=["code.read", "task.claim", "task.submit", "project.view"],
        session_permissions_max=["code.read", "task.claim", "task.submit", "project.view"],
    )
    forbidden_release = _child_spec(
        "release", required_permissions=["code.read", "task.claim", "task.submit", "pr.merge"],
        session_permissions_max=["code.read", "task.claim", "task.submit", "pr.merge"],
    )
    unsafe_readonly_route = _child_spec(
        "codex-readonly",
        legacy_stage_config={"name": "codex-readonly", "default_executor": "codex"},
    )
    unsafe_antigravity_route = _child_spec(
        "agy-readonly",
        legacy_stage_config={"name": "agy-readonly", "default_executor": "antigravity"},
    )
    unsafe_auto_route = _child_spec(
        "auto-readonly",
        legacy_stage_config={"name": "auto-readonly", "default_executor": "auto"},
    )
    for nodes, match in (
        (too_many, "1..8 Nodes"),
        ([incomplete], "self-contained instruction and acceptance"),
        ([_child_spec("reference", instruction="见父任务")], "self-contained"),
        ([_child_spec("nested", can_expand=True)], "depth-1"),
        ([_child_spec("deploy", required_permissions=["deploy"])],
         "parent's current authorization|parent Node ceiling"),
        ([_child_spec("read", session_permissions_max=[*_PERMISSIONS, "code.write"])], "readonly"),
        ([_child_spec("bad", depends_on=["unknown"])], "unknown sibling"),
        ([valid_read, valid_read], "unique"),
        ([], "1..8"),
        (cycle, "dependency cycle"),
        (multiple_writers, "at most one workspace-write Node"),
        ([over_permission], "parent's current authorization|parent Node ceiling"),
        ([forbidden_release], "parent's current authorization|parent Node ceiling|pr.merge and deploy"),
        ([unsafe_readonly_route], "Codex cannot prove read-only isolation"),
        ([unsafe_antigravity_route], "Antigravity graph execution requires"),
        ([unsafe_auto_route], "unreachable child Node"),
    ):
        with pytest.raises(EngineError, match=match):
            stack.engine.expand_requirement_graph(
                task["id"], parent_id, attempt["attempt_id"], attempt["fence"],
                "osaka-a1-01", 0, {"goal": "invalid plan"}, nodes, parent_commit_sha="c" * 40,
            )
        assert stack.db.query_one(
            "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
        )["status"] == "running"
        assert stack.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=? AND depth=1",
            (task["id"],),
        )["n"] == 0


@pytest.mark.parametrize("require_verdict", [False, True])
def test_expand_plan_required_gate_auto_routes_still_preflight_child_candidates(
    stack, require_verdict,
):
    task, _root, parent_id, attempt = _expandable_writer_graph(stack)
    invalid_auto = _child_spec(
        "auto-required-gate",
        legacy_stage_config={"name": "auto-required-gate", "default_executor": "auto"},
        required_gate=True,
        require_verdict=require_verdict,
    )
    invalid_dot = _child_spec(
        "unauthorized-dot-gate",
        legacy_stage_config={"name": "unauthorized-dot-gate", "default_executor": "dot"},
        required_gate=True,
        require_verdict=require_verdict,
    )
    invalid_dot_writer = _child_spec(
        "dot-writer-gate",
        permission_mode="workspace-write",
        legacy_stage_config={"name": "dot-writer-gate", "default_executor": "dot"},
        required_gate=True,
        require_verdict=require_verdict,
    )

    for child in (invalid_auto, invalid_dot, invalid_dot_writer):
        with pytest.raises(EngineError, match="unreachable child Node"):
            stack.engine.expand_requirement_graph(
                task["id"], parent_id, attempt["attempt_id"], attempt["fence"],
                "osaka-a1-01", 0, {"goal": "reject an automatic gate without an executable route"},
                [child], parent_commit_sha="c" * 40,
            )
        assert stack.db.query_one(
            "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
        )["status"] == "running"
        assert stack.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=? AND depth=1",
            (task["id"],),
        )["n"] == 0


def test_expand_plan_required_gate_auto_cue_keeps_automatic_verdict_route(stack):
    task, _root, parent_id, attempt = _expandable_writer_graph(stack)
    child = _child_spec(
        "cue-verdict-gate",
        legacy_stage_config={"name": "cue-verdict-gate", "default_executor": "cue"},
        required_gate=True,
        require_verdict=True,
    )
    expanded = stack.engine.expand_requirement_graph(
        task["id"], parent_id, attempt["attempt_id"], attempt["fence"],
        "osaka-a1-01", 0, {"goal": "cue performs the automatic verdict"},
        [child], parent_commit_sha="c" * 40,
    )
    child_id = stack.engine.list_ready_requirement_nodes(task["id"])[0]["node_id"]
    assert expanded["node_status"] == "waiting_children"
    claim = stack.engine.claim_requirement_graph_node(task["id"], child_id, "mac-local")
    assert claim["executor"] == "cue"
    claimed_node = next(
        item for item in stack.engine.get_requirement_graph_state(task["id"])["graph"]["nodes"]
        if item["node_id"] == child_id
    )
    assert claimed_node["required_gate"] is True
    assert claimed_node["require_verdict"] is True


def test_expand_plan_rejects_total_node_overflow(stack):
    task, _root, parent_id, attempt = _expandable_writer_graph(stack, root_node_count=53)
    with pytest.raises(EngineError, match="at most 60 Nodes"):
        stack.engine.expand_requirement_graph(
            task["id"], parent_id, attempt["attempt_id"], attempt["fence"],
            "osaka-a1-01", 0, {"goal": "too many nodes"},
            [_child_spec(f"child-{index}") for index in range(8)],
        )
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
    )["status"] == "running"


def test_expand_plan_cannot_delegate_permissions_removed_from_live_parent_grant(stack):
    write_permissions = [*_PERMISSIONS, "code.write"]
    task, _ = _root_graph(stack, nodes=[{
        "key": "parent", "can_expand": True, "permission_mode": "workspace-write",
        "require_code_delivery": True, "permissions": write_permissions,
        "session_permissions": [*write_permissions, "project.view"],
    }])
    parent_id = f"node:{task['id']}:parent"
    parent_attempt = stack.engine.claim_requirement_graph_node(
        task["id"], parent_id, "osaka-a1-01",
    )
    parent_agent_id = parent_attempt["agent_id"]
    parent_grant = stack.db.query_one(
        "SELECT id,permissions_json FROM project_agent_grants "
        "WHERE project_id='agent-todo' AND agent_id=? AND enabled=1",
        (parent_agent_id,),
    )
    original_grant = set(json.loads(parent_grant["permissions_json"]))
    assert "project.view" in original_grant

    other_permissions = sorted({*write_permissions, "project.view"})
    timestamp = now_iso()
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO agents(id,agent_type,display_name,deployment_kind,status,permissions_json,"
            "capabilities_json,max_concurrency,user_id,workspace_id,created_at,updated_at) "
            "VALUES ('independent-codex','codex','Independent Codex','local','active',?,?,2,"
            "'ning','default',?,?)",
            (canonical_json(other_permissions), canonical_json(["codex", "linux", "server-ops"]),
             timestamp, timestamp),
        )
        conn.execute(
            "INSERT INTO agent_instances(id,agent_id,instance_name,worker_id,executor,deployment_kind,"
            "status,identity_source,max_concurrency,user_id,workspace_id,created_at,updated_at) "
            "VALUES ('instance:independent-codex','independent-codex','Independent Codex',"
            "'osaka-a2-02','codex','local','active','legacy_self_reported',2,'ning','default',?,?)",
            (timestamp, timestamp),
        )
        conn.execute(
            "INSERT INTO project_agent_grants(id,project_id,agent_id,permissions_json,enabled,user_id,"
            "workspace_id,created_at,updated_at) VALUES ('grant:agent-todo:independent-codex',"
            "'agent-todo','independent-codex',?,1,'ning','default',?,?)",
            (canonical_json(other_permissions), timestamp, timestamp),
        )
    stack.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a2-02", name="Independent Codex",
        capabilities=["codex", "linux", "server-ops"], max_concurrency=2,
    ))

    reduced_grant = sorted(original_grant - {"project.view"})
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE project_agent_grants SET permissions_json=? WHERE id=?",
            (canonical_json(reduced_grant), parent_grant["id"]),
        )
    child = _child_spec(
        "project-reader", permission_mode="workspace-write",
        required_permissions=[*_PERMISSIONS, "project.view", "code.write"],
        session_permissions_max=[*_PERMISSIONS, "project.view", "code.write"],
    )
    with pytest.raises(EngineError, match="parent's current authorization"):
        stack.engine.expand_requirement_graph(
            task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
            "osaka-a1-01", 0, {"goal": "delegate within current grant"}, [child],
            parent_commit_sha="c" * 40,
        )
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
    )["status"] == "running"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=? AND depth=1", (task["id"],),
    )["n"] == 0

    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE project_agent_grants SET permissions_json=? WHERE id=?",
            (canonical_json(sorted(original_grant)), parent_grant["id"]),
        )
    expanded = stack.engine.expand_requirement_graph(
        task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
        "osaka-a1-01", 0, {"goal": "delegate within current grant"}, [child],
        parent_commit_sha="c" * 40,
    )
    child_node, = stack.engine.list_ready_requirement_nodes(task["id"])
    claimed = stack.engine.claim_requirement_graph_node(
        task["id"], child_node["node_id"], "osaka-a2-02",
    )
    assert expanded["node_status"] == "waiting_children"
    assert claimed["agent_id"] == "independent-codex"


def test_draft_child_yield_rechecks_parent_live_permission_ceiling(stack):
    write_permissions = [*_PERMISSIONS, "code.write"]
    task, root = _root_graph(stack, nodes=[{
        "key": "parent", "can_expand": True, "permission_mode": "workspace-write",
        "require_code_delivery": True, "permissions": write_permissions,
        "session_permissions": [*write_permissions, "project.view"],
    }])
    parent_id = f"node:{task['id']}:parent"
    parent_attempt = stack.engine.claim_requirement_graph_node(
        task["id"], parent_id, "osaka-a1-01",
    )
    parent_grant = stack.db.query_one(
        "SELECT id,permissions_json FROM project_agent_grants "
        "WHERE project_id='agent-todo' AND agent_id=? AND enabled=1",
        (parent_attempt["agent_id"],),
    )
    original_grant = set(json.loads(parent_grant["permissions_json"]))
    child_id = f"child:{task['id']}"
    child_node_id = f"node:{task['id']}:child-write"
    _insert_requirement(
        stack.db, task["id"], child_id, status="draft", depth=1,
        parent_requirement_id=root, parent_node_id=parent_id,
        permission_ceiling=[*write_permissions, "project.view"],
    )
    _insert_node(
        stack.db, task["id"], child_id, child_node_id, key="child-write",
        permission_mode="workspace-write", require_code_delivery=True,
        permissions=[*_PERMISSIONS, "project.view", "code.write"],
        session_permissions=[*_PERMISSIONS, "project.view", "code.write"],
        instruction="Implement the requested project reader.",
        acceptance="Confirm the reader returns the requested project data.",
    )
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE project_agent_grants SET permissions_json=? WHERE id=?",
            (canonical_json(sorted(original_grant - {"project.view"})), parent_grant["id"]),
        )
    with pytest.raises(EngineError, match="parent's current authorization"):
        stack.engine.yield_requirement_graph_node_for_children(
            task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
            "osaka-a1-01", child_id, "delegate a previously drafted child",
        )
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
    )["status"] == "running"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (child_id,),
    )["status"] == "draft"


@pytest.mark.parametrize(("writer_keys", "message"), [
    (("write-a", "write-b"), "at most one workspace-write Node"),
    (("write-a",), "pre-drafted child writer needs a parent checkpoint"),
])
def test_draft_child_yield_rechecks_writer_contract_before_parent_wait(stack, writer_keys, message):
    write_permissions = [*_PERMISSIONS, "code.write"]
    task, root = _root_graph(stack, nodes=[{
        "key": "parent", "can_expand": True, "permission_mode": "workspace-write",
        "require_code_delivery": True, "permissions": write_permissions,
    }])
    parent_id = f"node:{task['id']}:parent"
    child_id = f"child:{task['id']}"
    _insert_requirement(
        stack.db, task["id"], child_id, status="draft", depth=1,
        parent_requirement_id=root, parent_node_id=parent_id,
        permission_ceiling=write_permissions,
    )
    for key in writer_keys:
        _insert_node(
            stack.db, task["id"], child_id, f"node:{task['id']}:{key}", key=key,
            permission_mode="workspace-write", require_code_delivery=True,
            permissions=write_permissions, session_permissions=write_permissions,
            instruction=f"Implement {key}.", acceptance=f"Verify {key}.",
        )
    _activate(stack.engine, task, root)
    parent_attempt = stack.engine.claim_requirement_graph_node(
        task["id"], parent_id, "osaka-a1-01",
    )
    with pytest.raises(EngineError, match=message):
        stack.engine.yield_requirement_graph_node_for_children(
            task["id"], parent_id, parent_attempt["attempt_id"], parent_attempt["fence"],
            "osaka-a1-01", child_id, "pre-drafted two-writer child plan",
        )
    assert stack.db.query_one(
        "SELECT status FROM nodes WHERE node_id=?", (parent_id,),
    )["status"] == "running"
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (child_id,),
    )["status"] == "draft"


def test_split_retry_policy_does_not_consume_execution_retry_budget(stack):
    _register_cue_worker(stack)
    task, _ = _root_graph(stack, max_retries=8, nodes=[{"key": "parent", "can_expand": True}])
    tid = task["id"]
    parent = f"node:{tid}:parent"
    worker = "osaka-a1-01"
    attempt = stack.engine.claim_requirement_graph_node(tid, parent, worker)
    stack.engine.expand_requirement_graph(
        tid, parent, attempt["attempt_id"], attempt["fence"], worker, 0, {},
        [_child_spec("review", require_verdict=True, on_reject="review")],
    )
    child = stack.engine.list_ready_requirement_nodes(tid)[0]["node_id"]
    for index in range(6):
        current = stack.engine.claim_requirement_graph_node(tid, child, "mac-local")
        result = stack.engine.finish_requirement_graph_node(
            tid, child, current["attempt_id"], current["fence"], "mac-local",
            "revise" if index < 3 else "execution failed",
            verdict="changes_requested" if index < 3 else None,
            outcome="completed" if index < 3 else "failed",
        )
        assert result["node_status"] == ("ready" if index < 5 else "failed")
    assert [row["outcome"] for row in stack.db.query_all(
        "SELECT outcome FROM attempt_history WHERE node_id=? ORDER BY ordinal", (child,),
    )] == ["rejected"] * 3 + ["failed"] * 3


def test_parent_can_return_child_repeatedly_with_feedback_and_fresh_fences(stack):
    _register_cue_worker(stack)
    task, _ = _root_graph(stack, max_retries=0, nodes=[{"key": "parent", "can_expand": True}])
    tid = task["id"]
    parent = f"node:{tid}:parent"
    worker = "osaka-a1-01"
    attempt = stack.engine.claim_requirement_graph_node(tid, parent, worker)
    stack.engine.expand_requirement_graph(
        tid, parent, attempt["attempt_id"], attempt["fence"], worker, 0, {},
        [_child_spec("draft"), _child_spec("check", depends_on=["draft"])],
    )
    target = stack.engine.list_ready_requirement_nodes(tid)[0]["node_id"]
    for round_no in range(4):
        for key in ("draft", "check"):
            ready, = stack.engine.list_ready_requirement_nodes(tid)
            assert ready["node_key"] == key
            current = stack.engine.claim_requirement_graph_node(tid, ready["node_id"], "mac-local")
            if round_no and key == "draft":
                assert current["rework_feedback"]["reason"] == f"revise {round_no}"
                assert current["rework_feedback"]["rejection_round"] == round_no
            stack.engine.finish_requirement_graph_node(
                tid, ready["node_id"], current["attempt_id"], current["fence"], "mac-local",
                f"{key} pass {round_no}\nAgentTodo acceptance: satisfied",
            )
        resumed = stack.engine.claim_requirement_graph_node(tid, parent, worker)
        args = (tid, parent, resumed["attempt_id"], resumed["fence"], worker)
        assert resumed["fence"] == round_no + 2
        if round_no == 3:
            assert stack.engine.finish_requirement_graph_node(*args, "accepted")["root_status"] == "awaiting_acceptance"
            break
        with pytest.raises(EngineError, match="owned by this parent"):
            stack.engine.request_child_rework(*args, parent, "wrong target")
        result = stack.engine.request_child_rework(*args, target, f"revise {round_no + 1}")
        assert result["rejection_round"] == round_no + 1
        with pytest.raises(EngineError, match="stale"):
            stack.engine.request_child_rework(*args, target, "late")


def test_graph_no_progress_warns_then_blocks_with_last_checkpoint(stack):
    settings = stack.settings.model_copy(update={
        "requirement_graph_progress_warning_seconds": 5,
        "requirement_graph_progress_block_seconds": 10,
    })
    stack.engine.settings = settings
    task, root = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    attempt = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    started = datetime.fromisoformat(attempt["lease_expires_at"]) - timedelta(seconds=90)
    warning = stack.engine.detect_stalled_requirement_graph_attempts(
        as_of=started + timedelta(seconds=6),
    )
    assert warning == {"warned": 1, "blocked": 0}
    assert stack.db.get_task(task["id"])["status"] == "running"
    assert stack.engine.detect_stalled_requirement_graph_attempts(
        as_of=started + timedelta(seconds=7),
    ) == {"warned": 0, "blocked": 0}

    stack.engine.report_requirement_graph_progress(
        task["id"], node_id, attempt["attempt_id"], attempt["fence"],
        "osaka-a1-01", "checkpoint: tests are running",
    )
    checkpoint_at = datetime.fromisoformat(now_iso())
    blocked = stack.engine.detect_stalled_requirement_graph_attempts(
        as_of=checkpoint_at + timedelta(seconds=11),
    )
    assert blocked == {"warned": 1, "blocked": 1}
    node = stack.db.query_one("SELECT status FROM nodes WHERE node_id=?", (node_id,))
    assert node["status"] == "in_review"
    result = stack.db.query_one(
        "SELECT outcome,summary FROM result_summaries WHERE source_attempt_id=?",
        (attempt["attempt_id"],),
    )
    assert result["outcome"] == "blocked"
    assert "checkpoint: tests are running" in result["summary"]
    assert stack.db.get_task(task["id"])["blocking_question"]
    assert stack.db.query_one(
        "SELECT status FROM requirements WHERE requirement_id=?", (root,),
    )["status"] == "needs_review"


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
    uploaded = stack.engine.upload_attachment(
        task["id"],
        AttachmentUpload(
            filename="acceptance-report.md",
            content_base64=base64.b64encode(b"Cited scope and findings").decode("ascii"),
            media_type="text/markdown",
        ),
        attempt_id=retry["attempt_id"],
    )
    assert uploaded["node_id"] == node_id
    assert uploaded["attempt_id"] == retry["attempt_id"]
    completed = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, retry["attempt_id"], retry["fence"], "osaka-a1-01",
        "Reviewed the documented rollout path and cited each relevant file and line.\n"
        "AgentTodo acceptance: satisfied",
    )
    assert completed["node_status"] == "succeeded"
    assert completed["root_status"] == "awaiting_acceptance"


def test_graph_acceptance_requires_fenced_structured_evidence_and_syncs_task_result(stack):
    task, _ = _root_graph(stack)
    node_id = f"node:{task['id']}:only"
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE nodes SET acceptance=? WHERE node_id=?",
            ("Provide report evidence for the findings.", node_id),
        )
    claim = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    summary = "Report includes findings and scope.\nAgentTodo acceptance: satisfied"

    held = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, claim["attempt_id"], claim["fence"], "osaka-a1-01", summary,
    )

    assert held["completion_status"] == "needs_human_guidance"
    assert held["completion_reason"] == "evidence_missing"
    assert held["node_status"] == "in_review"
    assert "Node only (blocked)" in stack.db.get_task(task["id"])["result_summary"]
    assert stack.engine.list_attachments(task["id"]) == []

    stack.engine.answer_clarification(task["id"], "Attach the report before marking the criterion satisfied.")
    retry = stack.engine.claim_requirement_graph_node(task["id"], node_id, "osaka-a1-01")
    upload = AttachmentUpload(
        filename="findings.md",
        content_base64=base64.b64encode(b"Finding A: source file and line cited.").decode("ascii"),
        media_type="text/markdown",
    )
    artifact = stack.engine.upload_requirement_graph_node_evidence(
        task["id"], node_id, retry["attempt_id"], retry["fence"], "osaka-a1-01", upload,
    )
    assert artifact["node_id"] == node_id
    assert artifact["attempt_id"] == retry["attempt_id"]
    assert artifact["uri"].endswith(f"/attachments/{artifact['id']}")

    completed = stack.engine.finish_requirement_graph_node(
        task["id"], node_id, retry["attempt_id"], retry["fence"], "osaka-a1-01", summary,
    )

    assert completed["node_status"] == "succeeded"
    assert completed["evidence_artifact_ids"] == [artifact["id"]]
    task_after = stack.db.get_task(task["id"])
    assert "Node only (completed)" in task_after["result_summary"]
    assert "AgentTodo acceptance: satisfied" in task_after["result_summary"]
    attachment = stack.engine.list_attachments(task["id"])[0]
    assert attachment["id"] == artifact["id"]
    assert attachment["node_key"] == "only"
    assert attachment["attempt_id"] == retry["attempt_id"]
    graph_artifact = stack.engine.get_requirement_graph_state(task["id"])["graph"]["artifacts"][0]
    assert graph_artifact["artifact_id"] == artifact["id"]
    assert graph_artifact["sha256"] == artifact["sha256"]
    assert graph_artifact["uri"] == artifact["uri"]

    with pytest.raises(EngineError) as stale_upload:
        stack.engine.upload_requirement_graph_node_evidence(
            task["id"], node_id, retry["attempt_id"], retry["fence"], "osaka-a1-01", upload,
        )
    assert stale_upload.value.code == "stale_attempt"
