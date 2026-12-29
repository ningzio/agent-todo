from __future__ import annotations

import base64
import hashlib

import pytest
from fastapi.testclient import TestClient

from server.auth import COOKIE_NAME
from server.db import now_iso
from server.engine import EngineError
from server.github import GitHubError
from server.main import create_app
from shared.models import PRState, TaskCreate, WorkerFinalizeRequest, WorkerHeartbeatRequest, WorkflowType
from shared.requirement_graph import Requirement, graph_attempt_branch, manifest_digest
from shared.version import VersionInfo

MCP_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}
MUSE_TOOLS = {
    "create_task", "list_tasks", "get_task_detail", "answer_clarification", "retry_review",
    "approve_proposal",
    "cancel_task",
    "list_workers", "list_attachments", "get_attachment",
    "retry_stage", "list_workflow_presets",
    "set_task_pr",
    "complete_task", "get_delegated_acceptance_context", "delegated_acceptance", "request_rework",
    "list_merge_jobs", "enqueue_merge", "retry_merge",
    "get_requirement_graph_state", "create_requirement_graph_draft",
    "reroute_requirement_graph_node", "close_external_release",
    "edit_requirement_graph_draft", "seal_requirement_graph", "recover_requirement_graph_delivery",
    "preflight_requirement_graph_code_inputs", "repair_requirement_graph_code_inputs",
    "decide_requirement_graph_approval", "get_delegated_one_time_graph_recovery_context",
    "delegated_one_time_graph_recovery",
    "get_t704_rejection_limit_context", "delegated_t704_rejection_limit_rework",
}
AGENT_TOOLS = {
    "get_my_task", "report_progress", "request_clarification",
    "submit_stage_result", "propose_followup_task", "create_subtask", "upload_attachment",
    "get_attachment",
    "get_task_detail", "get_task_event", "search_tasks",
    "get_my_requirement_graph_node", "upload_requirement_graph_node_evidence",
    "report_requirement_graph_progress", "submit_requirement_graph_node_result",
    "expand_plan", "expand_requirement_graph", "request_child_rework",
}


@pytest.fixture
def client(settings):
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


def rpc(client, path, token, method, params=None, rid=1, follow_redirects=False):
    return client.post(
        path,
        json={"jsonrpc": "2.0", "id": rid, "method": method, "params": params or {}},
        headers={**MCP_HEADERS, "Authorization": f"Bearer {token}"},
        follow_redirects=follow_redirects,
    )


def call(client, path, token, tool, args):
    r = rpc(client, path, token, "tools/call", {"name": tool, "arguments": args})
    assert r.status_code == 200, r.text
    result = r.json()["result"]
    assert not result.get("isError"), result
    sc = result.get("structuredContent")
    return sc.get("result", sc) if isinstance(sc, dict) and set(sc) == {"result"} else sc


def insert_direct_graph_draft(client, task_id, initial_nodes):
    """Prepare a direct-v2 graph for MCP contract tests without legacy migration."""
    engine = client.app.state.engine
    task = engine._get(task_id)
    requirement_id = f"requirement:{task_id}"
    manifest = {
        "source": "direct_v2_test",
        "plan": task["plan"],
        "stage_routes": task["stage_routes"],
        "editable_nodes": initial_nodes,
    }
    root = Requirement(
        requirement_id=requirement_id,
        task_id=task_id,
        depth=0,
        template_key="feature",
        template_revision=1,
        manifest=manifest,
        manifest_sha256=manifest_digest(manifest),
        status="draft",
        created_at=now_iso(),
    )
    nodes, dependencies = engine._compile_requirement_node_specs(
        task_id, requirement_id, initial_nodes,
    )
    with engine.db.transaction() as conn:
        engine._insert_graph_requirement_locked(conn, root)
        for node in nodes:
            engine._insert_graph_node_locked(conn, node)
        engine._insert_graph_dependencies_locked(conn, dependencies)


def prepare_in_review_graph(client, title: str):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(
        title=title, repo="agent-todo", stage_executor="codex",
    ))
    insert_direct_graph_draft(client, task["id"], [{
        "node_key": "research", "instruction": "Complete a small read-only report.",
    }])
    engine.seal_requirement_graph(task["id"], expected_revision=0)
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01", name="Osaka Codex",
        capabilities=["codex", "linux", "server-ops"], max_concurrency=5,
    ))
    node = engine.get_requirement_graph_state(task["id"])["graph"]["nodes"][0]
    claim = engine.claim_requirement_graph_node(
        task["id"], node["node_id"], "osaka-a1-01", executor="codex",
    )
    engine.finish_requirement_graph_node(
        task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
        "osaka-a1-01", "Read-only report complete.",
    )
    return task["id"], node["node_id"]


WORKER = {"Authorization": "Bearer work-tok"}


# ------------------------------------------------------------------- MCP


def test_mcp_post_without_trailing_slash_is_not_redirected(client):
    for path, tok in (("/mcp/muse", "muse-tok"), ("/mcp/agent", "agent-tok")):
        r = rpc(client, path, tok, "tools/list")
        assert r.status_code == 200, (path, r.status_code, r.text)
        assert r.status_code != 307


def test_mcp_requires_matching_bearer_token(client):
    for path, good, bad in (
        ("/mcp/muse", "muse-tok", "agent-tok"),
        ("/mcp/agent", "agent-tok", "muse-tok"),
    ):
        assert rpc(client, path, bad, "tools/list").status_code == 401
        assert rpc(client, path, "", "tools/list").status_code == 401
        assert rpc(client, path, good, "tools/list").status_code == 200
    r = client.post("/mcp/muse", json={}, headers=MCP_HEADERS)
    assert r.status_code == 401 and r.json() == {"error": "unauthorized"}


def test_tools_lists_are_role_separated(client):
    from server.mcp_muse import INSTRUCTIONS as MUSE_INSTRUCTIONS

    muse = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    agent = rpc(client, "/mcp/agent", "agent-tok", "tools/list").json()["result"]["tools"]
    muse_names = {t["name"] for t in muse}
    agent_names = {t["name"] for t in agent}
    assert muse_names == MUSE_TOOLS
    assert agent_names == AGENT_TOOLS
    assert "complete_task" in MUSE_INSTRUCTIONS
    assert all(action not in MUSE_INSTRUCTIONS for action in (
        "approve_gate", "reject_gate", "skip_node",
    ))
    forbidden_human_actions = {"approve_design", "approve_gate", "reject_gate", "skip_node"}
    assert not forbidden_human_actions & muse_names
    assert "approve_proposal" in muse_names and "approve_proposal" not in agent_names
    assert "complete_task" in muse_names and "complete_task" not in agent_names
    assert "decide_requirement_graph_approval" in muse_names
    assert "decide_requirement_graph_approval" not in agent_names
    assert not {"create_requirement_graph_draft", "edit_requirement_graph_draft",
                "seal_requirement_graph", "repair_requirement_graph_code_inputs",
                "preflight_requirement_graph_code_inputs"} & agent_names
    assert "expand_requirement_graph" in agent_names and "expand_requirement_graph" not in muse_names
    assert "reroute_requirement_graph_node" in muse_names
    assert "reroute_requirement_graph_node" not in agent_names

    denied_calls = [
        ("/mcp/muse", "muse-tok", name) for name in (
            "approve_design", "approve_gate", "reject_gate",
            "skip_node", "expand_plan", "expand_requirement_graph", "request_child_rework",
            "get_my_requirement_graph_node",
        )
    ] + [
        ("/mcp/agent", "agent-tok", name) for name in (
            "approve_gate", "reject_gate", "skip_node", "complete_task",
            "approve_proposal",
            "request_rework",
            "create_requirement_graph_draft", "edit_requirement_graph_draft",
            "seal_requirement_graph", "get_requirement_graph_state", "recover_requirement_graph_delivery",
            "decide_requirement_graph_approval",
            "get_delegated_one_time_graph_recovery_context", "delegated_one_time_graph_recovery",
            "get_t704_rejection_limit_context", "delegated_t704_rejection_limit_rework",
            "preflight_requirement_graph_code_inputs", "repair_requirement_graph_code_inputs",
            "reroute_requirement_graph_node",
        )
    ]
    for path, token, name in denied_calls:
        denied = rpc(client, path, token, "tools/call", {
            "name": name, "arguments": {"task_id": "T-1"},
        }).json()["result"]
        assert denied["isError"] is True, (path, name, denied)
        assert denied["structuredContent"]["error"]["code"] == "unknown_tool"


def test_sealed_graph_model_reroute_is_callable_only_on_muse(client):
    engine = client.app.state.engine
    task_id = engine.create_task(TaskCreate(
        title="Muse-only graph model reroute", repo="agent-todo",
    ))["id"]
    insert_direct_graph_draft(client, task_id, [
        {"node_key": "upstream"},
        {
            "node_key": "target",
            "depends_on": ["upstream"],
            "legacy_stage_config": {"default_executor": "codex", "model": "legacy-test-model"},
        },
    ])
    engine.seal_requirement_graph(task_id, expected_revision=0)
    node_id = next(
        node["node_id"]
        for node in engine.get_requirement_graph_state(task_id)["graph"]["nodes"]
        if node["node_key"] == "target"
    )

    routed = call(client, "/mcp/muse", "muse-tok", "reroute_requirement_graph_node", {
        "task_id": task_id,
        "node_id": node_id,
        "model": "gpt-6.3-astra",
        "reason": "Use the approved Astra model.",
    })
    target = next(node for node in routed["graph"]["nodes"] if node["node_id"] == node_id)
    assert target["status"] == "pending"
    assert target["legacy_stage_config"]["model"] == "gpt-6.3-astra"

    denied = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "reroute_requirement_graph_node",
        "arguments": {
            "task_id": task_id,
            "node_id": node_id,
            "model": "gpt-6.3-astra",
            "reason": "Worker route changes are not allowed.",
        },
    }).json()["result"]
    assert denied["isError"] is True
    assert denied["structuredContent"]["error"]["code"] == "unknown_tool"


def test_orchestrator_code_input_preflight_and_repair_use_guarded_engine_path(client):
    engine = client.app.state.engine
    tid = engine.create_task(TaskCreate(title="Code-input repair contract", repo="agent-todo"))["id"]
    insert_direct_graph_draft(client, tid, [
        {"node_key": "writer", "permission_mode": "workspace-write",
         "required_permissions": ["code.read", "code.write", "task.claim", "task.submit"]},
        {"node_key": "consumer", "depends_on": ["writer"], "code_input": "task_base"},
    ])
    report = call(client, "/mcp/muse", "muse-tok", "preflight_requirement_graph_code_inputs", {"task_id": tid})
    assert report["ok"] is False
    assert "consumer" in report["conflicts"][0]["reason"] and "writer" in report["conflicts"][0]["reason"]
    result = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "seal_requirement_graph", "arguments": {"task_id": tid, "expected_revision": 0},
    }).json()["result"]
    assert result["structuredContent"]["error"]["code"] == "invalid_code_input"
    assert result["structuredContent"]["error"]["code_input_preflight"] == report
    repair = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "repair_requirement_graph_code_inputs", "arguments": {
            "task_id": tid, "expected_revision": 0,
            "node_updates": [{"node_key": "consumer", "code_input": "task_base"}],
            "non_code_succeeded_node_keys": [], "reason": "Audit reason.",
        },
    }).json()["result"]
    assert repair["structuredContent"]["error"]["code"] == "graph_not_active"
    unknown = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "repair_requirement_graph_code_inputs", "arguments": {
            "task_id": tid, "expected_revision": 0, "node_updates": [],
            "reason": "No unsupported delivery override.", "commit_sha": "f" * 40,
        },
    }).json()["result"]
    assert unknown["isError"] is True and unknown["structuredContent"]["error"]["code"] == "invalid_arguments"

    # Import the pre-upgrade sealed shape, finish its report, and exercise the
    # actual orchestrator repair transaction through MCP.
    with engine.db.transaction() as conn:
        conn.execute("UPDATE requirements SET status='sealed' WHERE task_id=?", (tid,))
    task = engine._get(tid)
    engine.activate_requirement_graph(
        tid, f"requirement:{tid}", expected_status_revision=task["status_revision"],
        expected_plan_sha256=engine._graph_plan_sha256(task),
    )
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01", name="Test worker", capabilities=["codex", "linux", "server-ops"],
        max_concurrency=1,
    ))
    state = engine.get_requirement_graph_state(tid)
    ids = {node["node_key"]: node["node_id"] for node in state["graph"]["nodes"]}
    claim = engine.claim_requirement_graph_node(tid, ids["writer"], "osaka-a1-01")
    engine.finish_requirement_graph_node(
        tid, ids["writer"], claim["attempt_id"], claim["fence"], "osaka-a1-01", "Report complete.",
    )
    with pytest.raises(ValueError, match="task_base cannot replace"):
        engine.claim_requirement_graph_node(tid, ids["consumer"], "osaka-a1-01")
    repaired = call(client, "/mcp/muse", "muse-tok", "repair_requirement_graph_code_inputs", {
        "task_id": tid, "expected_revision": 0,
        "node_updates": [{"node_key": "consumer", "code_input": "task_base"}],
        "non_code_succeeded_node_keys": ["writer"], "reason": "The old writer produced only a report.",
    })
    assert repaired["task_status"] == "running" and repaired["code_input_preflight"]["ok"] is True
    assert len(engine.get_requirement_graph_state(tid)["graph"]["attempt_history"]) == 1


def test_orchestrator_mcp_and_dashboard_reopen_graph_through_same_engine(client):
    engine, db = client.app.state.engine, client.app.state.db
    task_id, node_id = prepare_in_review_graph(client, "Muse graph Node rework")
    response = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "request_rework",
        "arguments": {
            "task_id": task_id,
            "feedback": "Add the missing read-only evidence.",
        },
    })
    assert response.status_code == 200
    result = response.json()["result"]
    assert result.get("isError") is not True, result
    assert result["structuredContent"]["graph_rework"]["node_id"] == node_id
    assert result["structuredContent"]["graph_rework"]["status"] == "pending"
    assert engine.get_requirement_graph_state(task_id)["graph"]["nodes"][0]["status"] == "pending"
    event = db.query_one(
        "SELECT actor FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened' ORDER BY id DESC LIMIT 1",
        (task_id,),
    )
    assert event["actor"] == "muse"

    dashboard_task_id, dashboard_node_id = prepare_in_review_graph(
        client, "Dashboard graph Node rework",
    )
    dashboard = client.post(
        f"/api/ui/tasks/{dashboard_task_id}/rework",
        headers={"Authorization": "Bearer adm"},
        json={"feedback": "Repeat the report with sources.", "node_id": dashboard_node_id},
    )
    assert dashboard.status_code == 200, dashboard.text
    assert dashboard.json()["graph_rework"]["node_id"] == dashboard_node_id
    assert engine.get_requirement_graph_state(dashboard_task_id)["graph"]["nodes"][0]["status"] == "pending"
    event = db.query_one(
        "SELECT actor FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_node_reopened' ORDER BY id DESC LIMIT 1",
        (dashboard_task_id,),
    )
    assert event["actor"] == "admin"


def test_wally_complete_task_uses_verified_no_diff_waiver_and_is_not_on_agent_mcp(client, monkeypatch):
    from server.github import BranchComparison
    from shared.models import PushCheckpoint

    engine = client.app.state.engine
    task = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "Verified no-diff acceptance", "repo": "agent-todo",
    })
    task_id = task["id"]
    premature = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "complete_task", "arguments": {"task_id": task_id},
    }).json()["result"]
    assert premature["isError"] is True
    assert engine._get(task_id)["status"] == "queued"

    claim = engine.claim("dev", ["codex"], finalize_push_check=True)
    attempt_id = claim["session_refs"]["execute"]["claim_id"]
    engine.submit_stage_result(task_id, "No code changes were needed.", {
        "branch_name": f"agent/{task_id}", "commit_sha": "a" * 40,
    }, attempt_id=attempt_id)
    monkeypatch.setattr(
        engine.github, "compare_branches",
        lambda repo, base, branch: BranchComparison(False, "a" * 40, "a" * 40),
    )
    result = engine.finalize_from_worker(task_id, WorkerFinalizeRequest(
        worker_id="dev", stage="execute", stage_attempt_id=attempt_id,
        artifacts={"branch_name": f"agent/{task_id}", "commit_sha": "a" * 40},
        push_checkpoint=PushCheckpoint(
            branch_name=f"agent/{task_id}", local_sha="a" * 40, remote_sha="a" * 40,
        ),
    ))
    assert result["status"] == "in_review" and result["pr_state"] == "not_required"

    denied = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "complete_task", "arguments": {"task_id": task_id},
    }).json()["result"]
    assert denied["isError"] is True
    assert denied["structuredContent"]["error"]["code"] == "unknown_tool"
    assert engine._get(task_id)["status"] == "in_review"

    completed = call(client, "/mcp/muse", "muse-tok", "complete_task", {
        "task_id": task_id, "note": "Acceptance criteria verified.",
    })
    assert completed["status"] == "done"
    assert completed["pr_state"] == "not_required"


def _final_legacy_task(client, title: str, *, repo: str | None = None) -> dict:
    engine = client.app.state.engine
    task = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": title, "repo": repo,
    })
    claimed = engine.claim("delegated-worker", ["codex"], finalize_push_check=False)
    assert claimed["id"] == task["id"]
    finished = engine.submit_stage_result(task["id"], "worker result")
    assert finished["status"] == "in_review"
    return engine._get(task["id"])


def _delegated_args(**overrides):
    args = {
        "authorized_by": "Ning",
        "authorization_quote": "给 agent 开口子，不想当点按钮的机器",
        "authorization_at": "2026-12-24T02:20:00+08:00",
    }
    args.update(overrides)
    return args


def _delegated_context(client, task_id: str) -> dict:
    response = call(
        client, "/mcp/muse", "muse-tok", "get_delegated_acceptance_context",
        {"task_ids": [task_id]},
    )
    item = response["results"][0]
    assert item["ok"], item
    return item


def _delegated_item(task_id: str, digest: str, *, decision: str = "accept",
                    verification_summary: str = "Task report, PR status, and tests verified.",
                    reject_target: str | None = None,
                    delivery_prs: list[dict] | None = None) -> dict:
    return {
        "task_id": task_id,
        "decision": decision,
        "verification_summary": verification_summary,
        "expected_context_digest": digest,
        "reject_target": reject_target,
        "delivery_prs": delivery_prs or [],
    }


def _publish_legacy_delivery(client, task_id: str, commit_sha: str) -> dict:
    engine = client.app.state.engine
    task = engine._get(task_id)
    branch = f"agent/{task_id}"
    write_stages = {
        stage["name"] for stage in task["plan"]["stages"]
        if stage["default_permission"] == "workspace-write"
    }
    history = list(task["stage_history"])
    index = (next(
        index for index in range(len(history) - 1, -1, -1)
        if history[index]["stage"] in write_stages
    ) if write_stages else len(history) - 1)
    assert history[index]["outcome"] == "completed"
    history[index] = {
        **history[index],
        "artifacts": {
            **history[index].get("artifacts", {}),
            "branch_name": branch,
            "commit_sha": commit_sha,
        },
    }
    engine.db.update_task(
        task_id,
        artifacts={**task["artifacts"], "branch_name": branch,
                   "commit_sha": commit_sha, "pushed": True},
        stage_history=history,
    )
    return engine._get(task_id)


def _final_readonly_research_task(client, title: str, *, repo: str) -> dict:
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(
        title=title, repo=repo, workflow_type=WorkflowType.RESEARCH,
        stage_executor="antigravity",
    ))
    claimed = engine.claim("delegated-research-worker", ["antigravity"], finalize_push_check=False)
    assert claimed["id"] == task["id"]
    finished = engine.submit_stage_result(task["id"], "Read-only research report.")
    assert finished["status"] == "in_review"
    return engine._get(task["id"])


def _call_delegated(client, items: list[dict], **auth_overrides):
    return call(
        client, "/mcp/muse", "muse-tok", "delegated_acceptance",
        {"items": items, **_delegated_args(**auth_overrides)},
    )


def _complete_graph_writers(client, title: str, count: int = 1) -> tuple[str, list[dict]]:
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title=title, repo="agent-todo", stage_executor="codex"))
    specs = [{
        "node_key": f"writer-{index}",
        "instruction": "Publish one current graph writer commit.",
        "permission_mode": "workspace-write",
        "workspace_policy": "isolated_checkout",
        "code_input": "task_base",
        "required_permissions": ["code.write"],
        "session_permissions_max": ["code.write"],
        "require_code_delivery": True,
    } for index in range(count)]
    insert_direct_graph_draft(client, task["id"], specs)
    engine.seal_requirement_graph(task["id"], expected_revision=0)
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01", name="Osaka Codex",
        capabilities=["codex", "linux", "server-ops"], max_concurrency=5,
    ))
    graph = engine.get_requirement_graph_state(task["id"])["graph"]
    deliveries = []
    for index, node in enumerate(graph["nodes"]):
        claim = engine.claim_requirement_graph_node(
            task["id"], node["node_id"], "osaka-a1-01", executor="codex",
        )
        branch = graph_attempt_branch(task["id"], node["node_id"], claim["attempt_id"])
        commit_sha = f"{index + 1:040x}"
        engine.finish_requirement_graph_node(
            task["id"], node["node_id"], claim["attempt_id"], claim["fence"],
            "osaka-a1-01", f"writer {index} published\nAgentTodo acceptance: satisfied", session_ref={
                "published_branch": branch,
                "commit_sha": commit_sha,
            },
        )
        deliveries.append({
            "node_id": node["node_id"], "attempt_id": claim["attempt_id"],
            "fence": claim["fence"], "repo": "agent-todo",
            "branch_name": branch, "commit_sha": commit_sha,
        })
    assert engine._get(task["id"])["status"] == "in_review"
    return task["id"], deliveries


def test_delegated_acceptance_is_muse_only_audited_and_preserves_result(client):
    muse_names = {tool["name"] for tool in rpc(
        client, "/mcp/muse", "muse-tok", "tools/list",
    ).json()["result"]["tools"]}
    agent_names = {tool["name"] for tool in rpc(
        client, "/mcp/agent", "agent-tok", "tools/list",
    ).json()["result"]["tools"]}
    assert {"get_delegated_acceptance_context", "delegated_acceptance"} <= muse_names
    assert not ({"get_delegated_acceptance_context", "delegated_acceptance"} & agent_names)
    agent_call = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "delegated_acceptance", "arguments": {},
    }).json()["result"]
    assert agent_call["isError"] is True

    task = _final_legacy_task(client, "delegated root acceptance")
    engine = client.app.state.engine
    original_summary = task["result_summary"]
    missing = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "delegated_acceptance",
        "arguments": {"items": [{"task_id": task["id"], "decision": "accept"}]},
    }).json()["result"]
    assert missing["isError"] is True

    context = _delegated_context(client, task["id"])
    item = _delegated_item(task["id"], context["expected_context_digest"],
                           verification_summary="PR evidence checked; task result and test log verified.")
    accepted = _call_delegated(client, [item])
    assert accepted["results"][0]["ok"] is True
    assert accepted["task"]["status"] == "done"
    assert accepted["task"]["result_summary"] == original_summary
    event = client.app.state.db.list_events(task["id"])[-1]
    assert event["event_type"] == "completed"
    assert event["actor"] == "muse"
    assert event["content"] == item["verification_summary"]
    assert event["payload"]["delegated"] is True
    assert event["payload"]["operator"] == "muse"
    assert event["payload"]["authorized_by"] == "Ning"
    assert event["payload"]["authorization_quote"] == _delegated_args()["authorization_quote"]
    assert event["payload"]["verification_summary"] == item["verification_summary"]
    assert event["payload"]["expected_context_digest"] == item["expected_context_digest"]
    assert event["payload"]["action_id"] == accepted["results"][0]["action_id"]
    assert event["payload"]["authorization_source_id_is_derived_stable_identifier"] is True
    assert event["payload"]["authorization_source_id_is_canonical_message_id"] is False
    assert event["payload"]["authorization_source_id_proves_authenticity"] is False
    assert "Hub does not independently verify chat content" in event["payload"][
        "authorization_authenticity_trust_boundary"
    ]
    assert "different tasks or visits" in event["payload"]["replay_protection_scope"]
    assert "new request built from a reused old quote" in event["payload"][
        "replay_protection_scope"
    ]
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 1

    events_before = len(engine.db.list_events(task["id"]))
    replay_with_changed_verification = {
        **item, "verification_summary": "A changed wording cannot create a second action."
    }
    replay = call(client, "/mcp/muse", "muse-tok", "delegated_acceptance", {
        "items": [replay_with_changed_verification], **_delegated_args(),
    })
    assert replay["results"][0]["error"]["code"] == "replayed_action"
    assert engine._get(task["id"])["status"] == "done"
    assert len(engine.db.list_events(task["id"])) == events_before


def test_reject_reentry_replay_fails_and_new_authorization_can_accept(client):
    task = _final_legacy_task(client, "delegated rework visit")
    engine = client.app.state.engine
    context = _delegated_context(client, task["id"])
    rejected = _delegated_item(
        task["id"], context["expected_context_digest"], decision="reject",
        verification_summary="The current report misses the required validation evidence.",
        reject_target="root",
    )
    result = _call_delegated(client, [rejected])
    assert result["results"][0]["ok"] is True
    assert engine._get(task["id"])["status"] == "queued"
    reject_event = engine.db.list_events(task["id"])[-1]
    assert reject_event["event_type"] == "rework_requested"
    assert reject_event["payload"]["delegated"] is True
    assert reject_event["payload"]["reject_target"] == "root"

    claim = engine.claim("delegated-reworker", ["codex"], finalize_push_check=False)
    assert claim["id"] == task["id"]
    renewed = engine.submit_stage_result(task["id"], "new visit result")
    assert renewed["status"] == "in_review"
    before_events = len(engine.db.list_events(task["id"]))
    before_actions = engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"]
    replay = call(client, "/mcp/muse", "muse-tok", "delegated_acceptance", {
        "items": [rejected], **_delegated_args(),
    })
    assert replay["results"][0]["error"]["code"] == "replayed_action"
    assert engine._get(task["id"])["status"] == "in_review"
    assert len(engine.db.list_events(task["id"])) == before_events
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == before_actions

    stale_new_action = _delegated_item(
        task["id"], rejected["expected_context_digest"], decision="reject",
        verification_summary="New authorization but still the old visit digest.",
        reject_target="root",
    )
    stale_result = _call_delegated(
        client, [stale_new_action], authorization_quote="Ning authorizes a fresh review decision.",
        authorization_at="2026-12-24T20:29:00+08:00",
    )
    assert stale_result["results"][0]["error"]["code"] == "context_mismatch"
    assert engine._get(task["id"])["status"] == "in_review"
    assert len(engine.db.list_events(task["id"])) == before_events
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == before_actions

    refreshed = _delegated_context(client, task["id"])
    accepted = _delegated_item(
        task["id"], refreshed["expected_context_digest"],
        verification_summary="New visit verified with updated tests and final report.",
    )
    result = _call_delegated(
        client, [accepted],
        authorization_quote="Ning 再次授权核验本次返工后的结果。",
        authorization_at="2026-12-24T20:30:00+08:00",
    )
    assert result["results"][0]["ok"] is True
    assert engine._get(task["id"])["status"] == "done"
    assert engine.db.list_events(task["id"])[-1]["payload"]["verification_summary"] == accepted["verification_summary"]


def test_delegated_batch_uses_independent_context_and_verification(client):
    accepted_task = _final_legacy_task(client, "delegated batch success")
    stale_task = _final_legacy_task(client, "delegated batch stale evidence")
    accepted_context = _delegated_context(client, accepted_task["id"])
    stale_context = _delegated_context(client, stale_task["id"])
    accepted_item = _delegated_item(
        accepted_task["id"], accepted_context["expected_context_digest"],
        verification_summary="Task A PR is merged; evidence SHA A and tests verified.",
    )
    stale_item = _delegated_item(
        stale_task["id"], "0" * 64,
        verification_summary="Task B evidence is intentionally stale.",
    )
    batch = _call_delegated(client, [accepted_item, stale_item])
    assert batch["partial_failure"] is True
    assert [item["ok"] for item in batch["results"]] == [True, False]
    assert accepted_task["id"] in batch["succeeded"]
    assert batch["failed"][0]["error"]["code"] == "context_mismatch"
    engine = client.app.state.engine
    assert engine._get(accepted_task["id"])["status"] == "done"
    assert engine._get(stale_task["id"])["status"] == "in_review"
    assert engine.db.list_events(stale_task["id"])[-1]["event_type"] != "completed"
    assert engine.db.list_events(accepted_task["id"])[-1]["payload"]["verification_summary"] == accepted_item["verification_summary"]


def test_delegated_batch_continues_after_non_string_decision(client):
    first = _final_legacy_task(client, "delegated malformed batch first")
    malformed = _final_legacy_task(client, "delegated malformed batch middle")
    last = _final_legacy_task(client, "delegated malformed batch last")
    engine = client.app.state.engine
    first_context = _delegated_context(client, first["id"])
    malformed_context = _delegated_context(client, malformed["id"])
    last_context = _delegated_context(client, last["id"])
    first_item = _delegated_item(first["id"], first_context["expected_context_digest"])
    malformed_item = _delegated_item(
        malformed["id"], malformed_context["expected_context_digest"], decision=[],
    )
    last_item = _delegated_item(last["id"], last_context["expected_context_digest"])

    result = _call_delegated(client, [first_item, malformed_item, last_item])
    assert [item["ok"] for item in result["results"]] == [True, False, True]
    assert result["results"][1]["error"]["code"] == "invalid_arguments"
    assert engine._get(first["id"])["status"] == "done"
    assert engine._get(malformed["id"])["status"] == "in_review"
    assert engine._get(last["id"])["status"] == "done"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (malformed["id"],),
    )["n"] == 0

    replay = _call_delegated(client, [first_item])
    assert replay["results"][0]["error"]["code"] == "replayed_action"
    assert engine._get(last["id"])["status"] == "done"


def test_delegated_action_id_ignores_verification_wording(client):
    engine = client.app.state.engine
    source_id = engine._delegated_acceptance_source_id(
        authorized_by="ning", authorization_quote="Ning grants a standing delegation.",
        authorization_at="2026-12-24T12:00:00.000000Z",
    )
    first = engine._delegated_acceptance_action_id(
        authorization_source_id=source_id, task_id="T-1", decision="accept",
        expected_context_digest="1" * 64, reject_target=None,
    )
    retry = engine._delegated_acceptance_action_id(
        authorization_source_id=source_id, task_id="T-1", decision="accept",
        expected_context_digest="1" * 64, reject_target=None,
    )
    different_visit = engine._delegated_acceptance_action_id(
        authorization_source_id=source_id, task_id="T-1", decision="accept",
        expected_context_digest="2" * 64, reject_target=None,
    )
    normalized_at = engine._delegated_acceptance_timestamp("2026-12-24T12:00:00.000000Z")
    alternate_normalized_at = engine._delegated_acceptance_timestamp("2026-12-24T04:00:00-08:00")
    alternate_timezone = engine._delegated_acceptance_source_id(
        authorized_by=" NING ", authorization_quote="Ning grants a standing delegation.",
        authorization_at=alternate_normalized_at,
    )
    changed_quote = engine._delegated_acceptance_source_id(
        authorized_by="ning", authorization_quote="Ning grants a standing delegation!",
        authorization_at=normalized_at,
    )
    assert first == retry
    assert first != different_visit
    assert normalized_at == alternate_normalized_at
    assert source_id == alternate_timezone
    assert source_id != changed_quote


def test_delegated_final_transaction_rechecks_legacy_context(client, monkeypatch):
    task = _final_legacy_task(
        client, "delegated final delivery transaction check", repo="agent-todo",
    )
    task = _publish_legacy_delivery(client, task["id"], "a" * 40)
    engine = client.app.state.engine
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": False, "base_sha": "9" * 40, "head_sha": task["artifacts"]["commit_sha"],
    })()
    context = _delegated_context(client, task["id"])
    item = _delegated_item(task["id"], context["expected_context_digest"])
    original_summary = task["result_summary"]
    original_verify = engine._verify_legacy_delivery_pr_evidence

    def verify_with_context_change(snapshot: dict):
        assert not engine.db._conn.in_transaction
        proof = original_verify(snapshot)
        _publish_legacy_delivery(client, task["id"], "c" * 40)
        return proof

    monkeypatch.setattr(engine, "_verify_legacy_delivery_pr_evidence", verify_with_context_change)
    result = _call_delegated(client, [item])
    assert result["results"][0]["error"]["code"] == "context_mismatch"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine._get(task["id"])["result_summary"] == original_summary
    assert engine._get(task["id"])["artifacts"]["commit_sha"] == "c" * 40
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_graph_reject_requires_explicit_safe_target(client):
    task_id, node_id = prepare_in_review_graph(client, "delegated graph reject target")
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    before = engine.get_requirement_graph_state(task_id)["graph"]
    item = _delegated_item(
        task_id, context["expected_context_digest"], decision="reject",
        verification_summary="The final graph review found a report issue.",
    )
    missing = call(client, "/mcp/muse", "muse-tok", "delegated_acceptance", {
        "items": [item], **_delegated_args(),
    })
    assert missing["results"][0]["error"]["code"] == "invalid_arguments"
    after = engine.get_requirement_graph_state(task_id)["graph"]
    assert engine._get(task_id)["status"] == "in_review"
    assert after["nodes"][0]["status"] == before["nodes"][0]["status"] == "succeeded"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task_id,),
    )["n"] == 0


def test_delegated_graph_reject_uses_explicit_safe_node_and_audits(client):
    task_id, node_id = prepare_in_review_graph(client, "delegated graph safe reject")
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    item = _delegated_item(
        task_id, context["expected_context_digest"], decision="reject",
        verification_summary="The read-only report is missing one acceptance item.",
        reject_target=f"node:{node_id}",
    )
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is True
    assert engine._get(task_id)["status"] in {"running", "queued"}
    event = next(
        event for event in reversed(engine.db.list_events(task_id))
        if event["event_type"] == "requirement_graph_node_reopened"
    )
    assert event["event_type"] == "requirement_graph_node_reopened"
    assert event["content"] == item["verification_summary"]
    assert event["payload"]["reject_target"] == f"node:{node_id}"
    assert event["payload"]["delegated"] is True


def test_delegated_graph_writer_without_merged_pr_is_rejected(client):
    task_id, deliveries = _complete_graph_writers(client, "delegated writer without PR")
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    delivery = deliveries[0]
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": True, "base_sha": "b" * 40, "head_sha": delivery["commit_sha"],
    })()
    item = _delegated_item(
        task_id, context["expected_context_digest"],
        verification_summary="A current writer commit exists but has no merged PR.",
    )
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is False
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task_id)["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task_id,),
    )["n"] == 0


def test_delegated_graph_writer_rejects_pr_at_unrelated_old_commit(client):
    task_id, deliveries = _complete_graph_writers(client, "delegated writer old PR head")
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    delivery = deliveries[0]
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.get = lambda repo, number, head, base: type("PR", (), {
        "number": number, "url": f"https://github.com/{repo}/pull/{number}",
        "state": PRState.MERGED, "base": base, "head_sha": "f" * 40,
    })()
    item = _delegated_item(
        task_id, context["expected_context_digest"],
        verification_summary="The merged PR points to an older unrelated writer commit.",
        delivery_prs=[{
            "node_id": delivery["node_id"], "attempt_id": delivery["attempt_id"],
            "pr_number": 899,
        }],
    )
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is False
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task_id)["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task_id,),
    )["n"] == 0


def test_delegated_graph_side_effect_reopen_needs_explicit_item_authorization(client):
    task_id, node_id = prepare_in_review_graph(client, "delegated graph side effect")
    engine = client.app.state.engine
    with engine.db.transaction() as conn:
        conn.execute(
            "UPDATE nodes SET required_permissions_json=?,session_permissions_max_json=? "
            "WHERE node_id=?",
            ('["deploy"]', '["deploy"]', node_id),
        )
    context = _delegated_context(client, task_id)
    item = _delegated_item(
        task_id, context["expected_context_digest"], decision="reject",
        verification_summary="The final review found a deployment issue.",
        reject_target=f"side_effect:{node_id}",
    )
    denied = _call_delegated(client, [item])
    assert denied["results"][0]["ok"] is False
    assert denied["results"][0]["error"]["code"] == "forbidden"
    assert engine._get(task_id)["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task_id,),
    )["n"] == 0

    item["side_effect_authorized"] = True
    allowed = _call_delegated(client, [item])
    assert allowed["results"][0]["ok"] is True
    event = next(
        event for event in reversed(engine.db.list_events(task_id))
        if event["event_type"] == "requirement_graph_node_reopened"
    )
    assert event["payload"]["reject_target"] == f"side_effect:{node_id}"
    assert event["payload"]["side_effect_authorized"] is True


def test_delegated_legacy_explicit_pr_without_published_branch_is_rejected(client):
    task = _final_legacy_task(client, "delegated explicit PR without branch", repo="agent-todo")
    engine = client.app.state.engine
    engine.db.update_task(task["id"], pr_state="open", pr_number=991,
                          pr_url="https://github.com/ningzio/agent-todo/pull/991", pr_base="main")
    context = _delegated_context(client, task["id"])
    item = _delegated_item(task["id"], context["expected_context_digest"])
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is False
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_legacy_open_pr_with_branch_is_rejected(client):
    task = _final_legacy_task(client, "delegated open legacy PR", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "5" * 40)
    engine = client.app.state.engine
    engine.db.update_task(
        task["id"],
        pr_state="open", pr_number=992,
        pr_url="https://github.com/ningzio/agent-todo/pull/992", pr_base="main",
    )
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.get = lambda repo, number, head, base: type("PR", (), {
        "number": number, "url": f"https://github.com/{repo}/pull/{number}",
        "state": PRState.OPEN, "base": base, "head_sha": task["artifacts"]["commit_sha"],
    })()
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": True, "base_sha": "6" * 40, "head_sha": task["artifacts"]["commit_sha"],
    })()
    context = _delegated_context(client, task["id"])
    result = _call_delegated(client, [_delegated_item(task["id"], context["expected_context_digest"])])
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_legacy_accepts_merged_pr_at_current_commit(client):
    task = _final_legacy_task(client, "delegated current merged legacy PR", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "7" * 40)
    engine = client.app.state.engine
    engine.db.update_task(
        task["id"], pr_state=PRState.MERGED.value, pr_number=996,
        pr_url="https://github.com/ningzio/agent-todo/pull/996", pr_base="main",
    )
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.get = lambda repo, number, head, base: type("PR", (), {
        "number": number, "url": f"https://github.com/{repo}/pull/{number}",
        "state": PRState.MERGED, "base": base, "head_sha": task["artifacts"]["commit_sha"],
    })()
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["ok"] is True
    proof = engine.db.list_events(task["id"])[-1]["payload"]["legacy_delivery_proof"]
    assert proof["proof"] == "merged_pr"
    assert proof["pr_head_sha"] == task["artifacts"]["commit_sha"]


def test_delegated_code_task_without_published_branch_fails_closed(client):
    task = _final_legacy_task(client, "delegated missing legacy branch", repo="agent-todo")
    engine = client.app.state.engine
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_readonly_research_without_branch_needs_no_pr(client):
    task = _final_readonly_research_task(client, "delegated readonly report", repo="agent-todo")
    engine = client.app.state.engine
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["ok"] is True
    assert engine._get(task["id"])["status"] == "done"
    event = engine.db.list_events(task["id"])[-1]
    assert event["payload"]["legacy_delivery_proof"]["proof"] == "no_code_delivery"


def test_delegated_readonly_explicit_pr_without_delivery_is_rejected(client):
    task = _final_readonly_research_task(client, "delegated readonly stale PR", repo="agent-todo")
    engine = client.app.state.engine
    engine.db.update_task(
        task["id"], pr_state=PRState.OPEN.value, pr_number=991,
        pr_url="https://github.com/ningzio/agent-todo/pull/991", pr_base="main",
    )
    context = _delegated_context(client, task["id"])
    before_events = len(engine.db.list_events(task["id"]))
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert len(engine.db.list_events(task["id"])) == before_events
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_readonly_garbage_branch_without_push_needs_no_pr(client):
    task = _final_readonly_research_task(client, "delegated readonly stale branch", repo="agent-todo")
    engine = client.app.state.engine
    engine.db.update_task(
        task["id"], artifacts={**task["artifacts"], "branch_name": "legacy/report", "pushed": False},
    )
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["ok"] is True
    assert engine._get(task["id"])["status"] == "done"
    assert engine.db.list_events(task["id"])[-1]["payload"]["legacy_delivery_proof"]["proof"] == "no_code_delivery"


@pytest.mark.parametrize("branch", [None, "agent/not-this-task"])
def test_delegated_readonly_pushed_without_bound_delivery_is_rejected(client, branch):
    task = _final_readonly_research_task(client, "delegated readonly pushed marker", repo="agent-todo")
    engine = client.app.state.engine
    artifacts = {**task["artifacts"], "pushed": True}
    if branch is None:
        artifacts.pop("branch_name", None)
    else:
        artifacts["branch_name"] = branch
    engine.db.update_task(task["id"], artifacts=artifacts)
    context = _delegated_context(client, task["id"])
    before_events = len(engine.db.list_events(task["id"]))
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert len(engine.db.list_events(task["id"])) == before_events
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_published_readonly_report_still_requires_pr_gate(client):
    task = _final_readonly_research_task(client, "delegated published readonly report", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "8" * 40)
    engine = client.app.state.engine
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": True, "base_sha": "9" * 40, "head_sha": task["artifacts"]["commit_sha"],
    })()

    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_code_task_accepts_server_verified_current_no_diff(client):
    task = _final_legacy_task(client, "delegated current no-diff proof", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "b" * 40)
    engine = client.app.state.engine
    engine.github.repository = lambda repo: "ningzio/agent-todo"

    def compare(repo, base, head):
        assert not engine.db._conn.in_transaction
        assert base == "main"
        assert head == task["artifacts"]["branch_name"]
        return type("Comparison", (), {
            "has_diff": False, "base_sha": "b" * 40, "head_sha": task["artifacts"]["commit_sha"],
        })()

    engine.github.compare_branches = compare
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["ok"] is True
    proof = engine.db.list_events(task["id"])[-1]["payload"]["legacy_delivery_proof"]
    assert proof["proof"] == "verified_no_diff"
    assert proof["head_sha"] == task["artifacts"]["commit_sha"]


def test_delegated_legacy_merged_pr_must_match_current_commit(client):
    task = _final_legacy_task(client, "delegated stale merged legacy PR", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "c" * 40)
    engine = client.app.state.engine
    engine.db.update_task(
        task["id"], pr_state=PRState.MERGED.value, pr_number=994,
        pr_url="https://github.com/ningzio/agent-todo/pull/994", pr_base="main",
    )
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.get = lambda repo, number, head, base: type("PR", (), {
        "number": number, "url": f"https://github.com/{repo}/pull/{number}",
        "state": PRState.MERGED, "base": base, "head_sha": "a" * 40,
    })()
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": True, "base_sha": "d" * 40, "head_sha": "c" * 40,
    })()
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_legacy_rejects_remote_branch_moved_since_delivery(client):
    task = _final_legacy_task(client, "delegated moved legacy branch", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "e" * 40)
    engine = client.app.state.engine
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": False, "base_sha": "f" * 40, "head_sha": "1" * 40,
    })()
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task["id"],),
    )["n"] == 0


def test_delegated_legacy_ignores_stale_cached_merge_when_github_unavailable(client):
    task = _final_legacy_task(client, "delegated unavailable stale merged PR", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "2" * 40)
    engine = client.app.state.engine
    engine.db.update_task(
        task["id"], pr_state=PRState.MERGED.value, pr_number=995,
        pr_url="https://github.com/ningzio/agent-todo/pull/995", pr_base="main",
    )
    engine.github.repository = lambda repo: "ningzio/agent-todo"

    def unavailable(*args):
        raise GitHubError("GitHub is unavailable")

    engine.github.get = unavailable
    engine.github.compare_branches = unavailable
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task["id"])["status"] == "in_review"


def test_delegated_legacy_accepts_current_verified_merge_job_without_github(client):
    task = _final_legacy_task(client, "delegated current merge job", repo="agent-todo")
    task = _publish_legacy_delivery(client, task["id"], "3" * 40)
    engine = client.app.state.engine
    merge_commit = "4" * 40
    with engine.db.transaction() as conn:
        cursor = conn.execute(
            "INSERT INTO merge_jobs(task_id,repo,source_branch,target_branch,source_sha,review_entry_id,"
            "status,merge_commit_sha,created_at,updated_at,finished_at) "
            "VALUES (?,?,?,?,?,?,'succeeded',?,?,?,?)",
            (task["id"], "agent-todo", task["artifacts"]["branch_name"], "main",
             task["artifacts"]["commit_sha"], task["review_entry_id"], merge_commit,
             now_iso(), now_iso(), now_iso()),
        )
        job_id = cursor.lastrowid
        engine.db.update_task(
            task["id"], merge_job_id=job_id, merge_status="succeeded",
            merge_commit_sha=merge_commit,
        )
    context = _delegated_context(client, task["id"])
    result = _call_delegated(
        client, [_delegated_item(task["id"], context["expected_context_digest"])],
    )
    assert result["results"][0]["ok"] is True
    proof = engine.db.list_events(task["id"])[-1]["payload"]["legacy_delivery_proof"]
    assert proof["proof"] == "verified_merge_job"
    assert proof["source_sha"] == task["artifacts"]["commit_sha"]


def test_delegated_context_digest_binds_repository_and_target_base(client):
    task = _final_legacy_task(client, "delegated base-bound context")
    engine = client.app.state.engine
    first = _delegated_context(client, task["id"])
    engine.db.update_task(task["id"], repo="agent-todo", base_branch="release")
    second = _delegated_context(client, task["id"])
    assert second["expected_context_digest"] != first["expected_context_digest"]


def test_delegated_graph_writer_requires_current_merged_delivery_pr(client):
    task_id, deliveries = _complete_graph_writers(client, "delegated graph writer PR gate")
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    delivery = deliveries[0]
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.get = lambda repo, number, head, base: type("PR", (), {
        "number": number, "url": f"https://github.com/{repo}/pull/{number}",
        "state": PRState.MERGED, "base": base, "head_sha": delivery["commit_sha"],
    })()
    accepted = _delegated_item(
        task_id, context["expected_context_digest"],
        verification_summary="Current writer PR merged at the delivered commit; tests verified.",
        delivery_prs=[{
            "node_id": delivery["node_id"], "attempt_id": delivery["attempt_id"],
            "pr_number": 811,
        }],
    )
    result = _call_delegated(client, [accepted])
    assert result["results"][0]["ok"] is True
    event = engine.db.list_events(task_id)[-1]
    assert event["payload"]["graph_delivery_proofs"][0]["pr_number"] == 811
    assert event["payload"]["graph_delivery_proofs"][0]["commit_sha"] == delivery["commit_sha"]


def test_delegated_graph_writer_allows_verified_no_diff_for_current_commit(client):
    task_id, deliveries = _complete_graph_writers(client, "delegated writer no diff")
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    delivery = deliveries[0]
    engine.github.repository = lambda repo: "ningzio/agent-todo"
    engine.github.compare_branches = lambda repo, base, head: type("Comparison", (), {
        "has_diff": False, "base_sha": delivery["commit_sha"], "head_sha": delivery["commit_sha"],
    })()
    item = _delegated_item(
        task_id, context["expected_context_digest"],
        verification_summary="GitHub confirms the current writer commit has no diff against main.",
    )
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is True
    proof = engine.db.list_events(task_id)[-1]["payload"]["graph_delivery_proofs"][0]
    assert proof["proof"] == "verified_no_diff"
    assert proof["head_sha"] == delivery["commit_sha"]


def test_delegated_graph_batch_rejects_half_merged_writer_publications(client):
    task_id, deliveries = _complete_graph_writers(client, "delegated graph multi-writer PR gate", count=2)
    engine = client.app.state.engine
    context = _delegated_context(client, task_id)
    engine.github.repository = lambda repo: "ningzio/agent-todo"

    def get_pr(repo, number, head, base):
        delivery = deliveries[0] if number == 821 else deliveries[1]
        return type("PR", (), {
            "number": number, "url": f"https://github.com/{repo}/pull/{number}",
            "state": PRState.MERGED if number == 821 else PRState.OPEN,
            "base": base, "head_sha": delivery["commit_sha"],
        })()

    engine.github.get = get_pr
    item = _delegated_item(
        task_id, context["expected_context_digest"],
        verification_summary="First PR merged, second writer PR remains open.",
        delivery_prs=[
            {"node_id": delivery["node_id"], "attempt_id": delivery["attempt_id"],
             "pr_number": 821 + index}
            for index, delivery in enumerate(deliveries)
        ],
    )
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is False
    assert result["results"][0]["error"]["code"] == "pr_not_merged"
    assert engine._get(task_id)["status"] == "in_review"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task_id,),
    )["n"] == 0


def test_delegated_graph_deployment_leaf_without_explicit_target_has_no_effect(client):
    task_id, node_id = prepare_in_review_graph(client, "delegated deployment leaf target")
    engine = client.app.state.engine
    with engine.db.transaction() as conn:
        conn.execute(
            "UPDATE nodes SET required_permissions_json=?,session_permissions_max_json=? "
            "WHERE node_id=?",
            ('["deploy"]', '["deploy"]', node_id),
        )
    context = _delegated_context(client, task_id)
    before = engine.get_requirement_graph_state(task_id)["graph"]
    item = _delegated_item(
        task_id, context["expected_context_digest"], decision="reject",
        verification_summary="The deployment result needs a design fix.",
    )
    result = _call_delegated(client, [item])
    assert result["results"][0]["ok"] is False
    after = engine.get_requirement_graph_state(task_id)["graph"]
    assert engine._get(task_id)["status"] == "in_review"
    assert after["nodes"][0]["status"] == before["nodes"][0]["status"] == "succeeded"
    assert engine.db.query_one(
        "SELECT COUNT(*) AS n FROM delegated_acceptance_actions WHERE task_id=?", (task_id,),
    )["n"] == 0


def test_muse_can_record_only_authorized_graph_approval_decision(client):
    task = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "delegated graph gate"})
    task_id = task["id"]
    insert_direct_graph_draft(client, task_id, [
        {"node_key": "approval", "kind": "approval", "execution_mode": "interactive",
         "required_gate": True, "workspace_policy": "none"},
    ])
    sealed = call(client, "/mcp/muse", "muse-tok", "seal_requirement_graph", {
        "task_id": task_id, "expected_revision": 0,
    })
    approval = next(node for node in sealed["graph"]["nodes"] if node["node_key"] == "approval")
    assert approval["status"] == "in_review"

    missing_auth = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "decide_requirement_graph_approval",
        "arguments": {"task_id": task_id, "node_id": approval["node_id"], "decision": "approved"},
    }).json()["result"]
    assert missing_auth["isError"] is True

    decided = call(client, "/mcp/muse", "muse-tok", "decide_requirement_graph_approval", {
        "task_id": task_id,
        "node_id": approval["node_id"],
        "decision": "approved",
        "authorized_by": "Ning",
        "authorization_quote": "ah 页面还没改版，我没有地方审批，你替我批准吧",
        "authorization_at": "2026-12-23T21:36:00+08:00",
        "authorization_id": "T-714-mcp-auth-once",
        "expected_context_digest": client.app.state.engine.get_requirement_graph_state(task_id)
        ["approval_contexts"][approval["node_id"]]["context_digest"],
        "note": "六视图统一加本地今天，通知不例外",
    })
    assert decided["verdict"] == "approved"
    assert client.app.state.engine.get_requirement_graph_state(task_id)["graph"]["nodes"][0]["status"] == "succeeded"

    agent_tools = rpc(client, "/mcp/agent", "agent-tok", "tools/list").json()["result"]["tools"]
    assert "decide_requirement_graph_approval" not in {tool["name"] for tool in agent_tools}


def test_orchestrator_mcp_graph_plan_revision_and_human_gate_isolation(client):
    admin = {"Authorization": "Bearer adm"}
    task = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "graph gate"})
    task_id = task["id"]
    insert_direct_graph_draft(client, task_id, [{"node_key": "initial"}])
    draft = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state",
                 {"task_id": task_id})
    assert draft["active"] is False
    assert draft["root_status"] == "draft" and draft["revision"] == 0

    stale_seal = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "seal_requirement_graph",
        "arguments": {"task_id": task_id, "expected_revision": 7},
    }).json()["result"]
    assert stale_seal["isError"] is True
    assert stale_seal["structuredContent"]["error"]["code"] == "revision_conflict"
    assert stale_seal["structuredContent"]["error"]["current_revision"] == 0

    nodes = [{
        "node_key": "human-approval",
        "kind": "approval",
        "execution_mode": "interactive",
        "permission_mode": "readonly",
        "required_gate": True,
        "require_verdict": True,
    }]
    stale = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "edit_requirement_graph_draft",
        "arguments": {"task_id": task_id, "expected_revision": 7, "nodes": nodes},
    }).json()["result"]
    assert stale["isError"] is True
    assert stale["structuredContent"]["error"]["code"] == "revision_conflict"
    assert stale["structuredContent"]["error"]["current_revision"] == 0

    edited = call(client, "/mcp/muse", "muse-tok", "edit_requirement_graph_draft", {
        "task_id": task_id, "expected_revision": 0, "nodes": nodes,
    })
    assert edited["revision"] == 1
    assert edited["graph"]["nodes"][0]["kind"] == "approval"
    reachability = client.app.state.engine.dry_run_requirement_graph_reachability(task_id)
    assert reachability["ok"] is True
    assert reachability["nodes"][0]["availability"] == "human_gate"

    removal = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "edit_requirement_graph_draft",
        "arguments": {"task_id": task_id, "expected_revision": 1, "nodes": [{"node_key": "work"}]},
    }).json()["result"]
    assert removal["isError"] is True
    assert removal["structuredContent"]["error"]["code"] == "invalid_graph"

    sealed = call(client, "/mcp/muse", "muse-tok", "seal_requirement_graph", {
        "task_id": task_id, "expected_revision": 1,
    })
    assert sealed["active"] is True
    assert sealed["root_status"] == "needs_review"
    assert sealed["task_status"] == "in_review"
    assert sealed["graph"]["nodes"][0]["status"] == "in_review"

    node_id = sealed["graph"]["nodes"][0]["node_id"]
    untrusted_headers = ({}, WORKER, {"Authorization": "Bearer muse-tok"},
                         {"Authorization": "Bearer agent-tok"})
    for headers in untrusted_headers:
        assert client.post(
            f"/api/ui/tasks/{task_id}/nodes/{node_id}/approve", headers=headers,
        ).status_code == 401
        denied_reject = client.post(
            f"/api/ui/tasks/{task_id}/nodes/{node_id}/reject",
            headers=headers,
            json={"feedback": "not authorized"},
        )
        assert denied_reject.status_code == 401
    denied = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "approve_gate", "arguments": {"task_id": task_id},
    }).json()["result"]
    assert denied["isError"] is True
    assert denied["structuredContent"]["error"]["code"] == "unknown_tool"

    decided = client.post(
        f"/api/ui/tasks/{task_id}/nodes/{node_id}/approve", headers=admin, json={"note": "approved"},
    )
    assert decided.status_code == 200, decided.text
    awaiting = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state",
                    {"task_id": task_id})
    assert awaiting["root_status"] == "awaiting_acceptance"
    assert awaiting["task_status"] == "in_review"
    assert awaiting["root_acceptance"]["awaiting_human_acceptance"] is True
    assert awaiting["root_acceptance"]["accepted"] is False

    denied_muse_acceptance = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "complete_task", "arguments": {"task_id": task_id},
    }).json()["result"]
    assert denied_muse_acceptance["isError"] is True
    assert "Muse MCP cannot prove human approval" in denied_muse_acceptance["content"][0]["text"]
    still_awaiting = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state",
                          {"task_id": task_id})
    assert still_awaiting["root_status"] == "awaiting_acceptance"
    assert still_awaiting["task_status"] == "in_review"

    for headers in untrusted_headers:
        assert client.post(f"/api/ui/tasks/{task_id}/complete", headers=headers,
                           json={}).status_code == 401
    assert client.post(f"/api/ui/tasks/{task_id}/complete", headers=admin, json={}).status_code == 200
    accepted = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state",
                    {"task_id": task_id})
    assert accepted["root_status"] == "succeeded"
    assert accepted["task_status"] == "done"
    assert accepted["root_acceptance"]["accepted"] is True


def test_agent_mcp_expansion_checks_revision_and_permission_ceiling(client):
    task = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "expand fenced child graph", "repo": "agent-todo",
    })
    task_id = task["id"]
    parent_permissions = ["code.read", "task.claim", "task.submit"]
    insert_direct_graph_draft(client, task_id, [{
        "node_key": "expandable-parent",
        "instruction": "Decompose this requirement.",
        "acceptance": "Child work is complete.",
        "can_expand": True,
        "permission_mode": "readonly",
        "required_permissions": parent_permissions,
        "session_permissions_max": parent_permissions,
        "required_capabilities": ["server-ops"],
    }])
    edited = call(client, "/mcp/muse", "muse-tok", "edit_requirement_graph_draft", {
        "task_id": task_id,
        "expected_revision": 0,
        "nodes": [{
            "node_key": "expandable-parent",
            "instruction": "Decompose this requirement.",
            "acceptance": "Child work is complete.",
            "can_expand": True,
            "permission_mode": "readonly",
            "required_permissions": parent_permissions,
            "session_permissions_max": parent_permissions,
            "required_capabilities": ["server-ops"],
        }],
    })
    sealed = call(client, "/mcp/muse", "muse-tok", "seal_requirement_graph", {
        "task_id": task_id, "expected_revision": edited["revision"],
    })
    parent = sealed["graph"]["nodes"][0]

    heartbeat = client.post("/api/workers/heartbeat", headers=WORKER, json={
        "worker_id": "osaka-a1-01",
        "name": "Osaka Codex",
        "capabilities": ["codex", "linux", "server-ops"],
        "max_concurrency": 5,
    })
    assert heartbeat.status_code == 200, heartbeat.text
    claim_response = client.post("/api/workers/requirement-graph/claim", headers=WORKER, json={
        "worker_id": "osaka-a1-01", "available_executors": ["codex"],
    })
    assert claim_response.status_code == 200, claim_response.text
    claim = claim_response.json()["claim"]
    assert claim["task_id"] == task_id
    assert claim["node_id"] == parent["node_id"]
    attempt_view = call(client, "/mcp/agent", "agent-tok", "get_my_requirement_graph_node", {
        "task_id": task_id,
        "node_id": parent["node_id"],
        "attempt_id": claim["attempt_id"],
        "fence": claim["fence"],
        "worker_id": claim["worker_id"],
    })
    assert attempt_view["node"]["node_id"] == parent["node_id"]
    assert attempt_view["node"]["node_key"] == "expandable-parent"
    assert attempt_view["attempt"]["outcome"] == "running"
    assert "graph" not in attempt_view and "nodes" not in attempt_view
    stale_worker_read = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "get_my_requirement_graph_node",
        "arguments": {
            "task_id": task_id,
            "node_id": parent["node_id"],
            "attempt_id": claim["attempt_id"],
            "fence": claim["fence"],
            "worker_id": "wrong-worker",
        },
    }).json()["result"]
    assert stale_worker_read["isError"] is True
    assert stale_worker_read["structuredContent"]["error"]["code"] == "stale_attempt"
    refreshed_attempt = call(client, "/mcp/agent", "agent-tok", "get_my_requirement_graph_node", {
        "task_id": task_id,
        "node_id": parent["node_id"],
        "attempt_id": claim["attempt_id"],
        "fence": claim["fence"],
    })
    assert refreshed_attempt["attempt"]["attempt_id"] == claim["attempt_id"]
    assert refreshed_attempt["attempt"]["ordinal"] == claim["fence"]
    assert refreshed_attempt["attempt"]["session_ref"]["worker_id"] == claim["worker_id"]
    uploaded = call(client, "/mcp/agent", "agent-tok", "upload_requirement_graph_node_evidence", {
        "task_id": task_id,
        "node_id": parent["node_id"],
        "attempt_id": claim["attempt_id"],
        "fence": claim["fence"],
        "filename": "node-report.md",
        "content_base64": base64.b64encode(b"reviewable node report").decode("ascii"),
        "media_type": "text/markdown",
    })
    assert uploaded["node_id"] == parent["node_id"]
    assert uploaded["node_key"] == "expandable-parent"
    assert uploaded["attempt_id"] == claim["attempt_id"]
    muse_detail = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {
        "task_id": task_id,
    })
    attachment = muse_detail["attachments"][0]
    assert attachment["id"] == uploaded["id"]
    assert attachment["node_key"] == "expandable-parent"
    assert attachment["attempt_id"] == claim["attempt_id"]
    graph = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state", {
        "task_id": task_id,
    })["graph"]
    assert graph["artifacts"][0]["artifact_id"] == uploaded["id"]
    stale_read = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "get_my_requirement_graph_node",
        "arguments": {
            "task_id": task_id,
            "node_id": parent["node_id"],
            "attempt_id": claim["attempt_id"],
            "fence": claim["fence"] + 1,
            "worker_id": claim["worker_id"],
        },
    }).json()["result"]
    assert stale_read["isError"] is True
    assert stale_read["structuredContent"]["error"]["code"] == "stale_attempt"
    unauthorized_view = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "get_my_requirement_graph_node",
        "arguments": {
            "task_id": task_id,
            "node_id": "node:another-task:private",
            "attempt_id": claim["attempt_id"],
            "fence": claim["fence"],
            "worker_id": claim["worker_id"],
        },
    }).json()["result"]
    assert unauthorized_view["isError"] is True
    assert unauthorized_view["structuredContent"]["error"]["code"] == "not_found"

    child_nodes = [{
        "node_key": "child-work",
        "instruction": "Implement the change.",
        "acceptance": "The change is implemented.",
        "permission_mode": "readonly",
        "required_permissions": ["code.read"],
        "session_permissions_max": ["code.read"],
        "legacy_stage_config": {"name": "child-work", "default_executor": "cue"},
    }]
    client.app.state.engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="mac-local", name="Cue", capabilities=["cue", "macos"], max_concurrency=2,
    ))
    expansion_args = {
        "task_id": task_id,
        "node_id": parent["node_id"],
        "attempt_id": claim["attempt_id"],
        "fence": claim["fence"],
        "worker_id": claim["worker_id"],
        "expected_revision": sealed["revision"],
        "manifest": {"intent": "split bounded child work"},
        "nodes": child_nodes,
        "summary": "Expanded the parent requirement into one child Node.",
    }

    stale = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "expand_requirement_graph",
        "arguments": {**expansion_args, "expected_revision": sealed["revision"] - 1},
    }).json()["result"]
    assert stale["isError"] is True
    assert stale["structuredContent"]["error"]["code"] == "revision_conflict"
    assert stale["structuredContent"]["error"]["current_revision"] == sealed["revision"]

    readonly_write = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "expand_requirement_graph",
        "arguments": {**expansion_args, "nodes": [{
            **child_nodes[0],
            "required_permissions": ["code.read", "code.write"],
            "session_permissions_max": ["code.read", "code.write"],
        }]},
    }).json()["result"]
    assert readonly_write["isError"] is True
    assert readonly_write["structuredContent"]["error"]["code"] == "invalid_arguments"

    over_ceiling_node = {
        **child_nodes[0],
        "permission_mode": "workspace-write",
        "required_permissions": ["code.read", "code.write"],
        "session_permissions_max": ["code.read", "code.write"],
    }
    over_ceiling = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "expand_requirement_graph",
        "arguments": {**expansion_args, "nodes": [over_ceiling_node]},
    }).json()["result"]
    assert over_ceiling["isError"] is True
    assert over_ceiling["structuredContent"]["error"]["code"] == "forbidden"
    assert "permission" in over_ceiling["structuredContent"]["error"]["message"]
    unchanged = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state",
                     {"task_id": task_id})
    assert unchanged["revision"] == sealed["revision"]
    assert len(unchanged["graph"]["requirements"]) == 1
    assert unchanged["graph"]["nodes"][0]["status"] == "running"

    expanded = call(client, "/mcp/agent", "agent-tok", "expand_plan", expansion_args)
    assert expanded["ok"] is True
    assert expanded["root_revision"] == sealed["revision"] + 1
    assert expanded["node_status"] == "waiting_children"
    state = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state",
                 {"task_id": task_id})
    child_requirement = next(
        item for item in state["graph"]["requirements"] if item["depth"] == 1
    )
    assert child_requirement["status"] == "sealed"
    child = next(
        item for item in state["graph"]["nodes"] if item["requirement_id"] == child_requirement["requirement_id"]
    )
    assert child["node_key"] == "child-work"
    assert child["status"] == "ready"
    assert child["session_permissions_max"] == ["code.read"]

    engine = client.app.state.engine
    child_claim = engine.claim_requirement_graph_node(
        task_id, child["node_id"], "mac-local",
    )
    clarification = call(client, "/mcp/agent", "agent-tok", "request_clarification", {
        "task_id": task_id,
        "node_id": child["node_id"],
        "attempt_id": child_claim["attempt_id"],
        "fence": child_claim["fence"],
        "question": "Which output format should the child use?",
    })
    assert "held for clarification" in clarification
    held_state = call(client, "/mcp/muse", "muse-tok", "get_requirement_graph_state", {
        "task_id": task_id,
    })
    assert held_state["root_status"] == "needs_review"
    assert held_state["task_status"] == "in_review"
    assert next(item for item in held_state["graph"]["nodes"] if item["node_id"] == child["node_id"])["status"] == "in_review"
    resumed = engine.answer_clarification(task_id, "Use Markdown with file and line references.")
    assert resumed["status"] == "running"
    retry_claim = engine.claim_requirement_graph_node(task_id, child["node_id"], "mac-local")
    assert retry_claim["fence"] == child_claim["fence"] + 1


def test_muse_retry_review_rejects_non_dev_review_and_incomplete_dev(client):
    simple = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "simple task", "draft": True,
    })
    simple_result = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "retry_review", "arguments": {"task_id": simple["id"]},
    }).json()["result"]
    assert simple_result["isError"] is True
    assert "only supported for dev_review" in str(simple_result["content"])

    engine = client.app.state.engine
    incomplete = engine.create_task(TaskCreate(
        title="dev failed", workflow_type=WorkflowType.DEV_REVIEW, max_retries=0,
    ))
    engine.claim("codex", ["codex"])
    engine.finalize_from_worker(incomplete["id"], WorkerFinalizeRequest(
        worker_id="codex", stage="dev", exit_code=1, summary="dev failed",
    ))
    incomplete_result = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "retry_review", "arguments": {"task_id": incomplete["id"]},
    }).json()["result"]
    assert incomplete_result["isError"] is True
    assert "dev stage to be complete" in str(incomplete_result["content"])


@pytest.mark.parametrize("actor", ["muse", "admin"])
def test_retry_review_action_records_event_and_returns_review_to_queue(client, actor):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(
        title="review retry", workflow_type=WorkflowType.DEV_REVIEW, max_retries=0,
    ))
    dev = engine.claim("codex", ["codex"])
    call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
        "task_id": task["id"], "summary": "dev done",
        "attempt_id": dev["session_refs"]["dev"]["claim_id"],
    })
    engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="codex", stage="dev", exit_code=0, summary="dev done",
        session_ref={"executor": "codex", "thread_id": "dev-session"},
        artifacts={"branch_name": f"agent/{task['id']}", "commit_sha": "abc123"},
    ))
    engine.claim("mac", ["antigravity"])
    engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="mac", stage="review", exit_code=1, summary="region unavailable",
    ))

    if actor == "muse":
        result = call(client, "/mcp/muse", "muse-tok", "retry_review", {"task_id": task["id"]})
    else:
        path = f"/api/ui/tasks/{task['id']}/retry-review"
        assert client.post(path).status_code == 401
        assert client.post(path, headers=WORKER).status_code == 401
        response = client.post(path, headers={"Authorization": "Bearer adm"})
        assert response.status_code == 200, response.text
        result = response.json()
    assert result["status"] == "queued" and result["stage"] == "review"
    detail = client.get(
        f"/api/ui/tasks/{task['id']}", headers={"Authorization": "Bearer adm"}
    ).json()
    assert detail["events"][-1]["event_type"] == "stage_retried"
    assert detail["events"][-1]["actor"] == actor
    assert detail["events"][-1]["payload"]["review_round"] == 0
    # A normal Mac worker claim sees review and needs only the review executor.
    claimed = client.post("/api/workers/claim", headers=WORKER, json={
        "worker_id": "mac", "capabilities": ["antigravity"],
    }).json()["task"]
    assert claimed["id"] == task["id"] and claimed["current_stage"] == "review"


def test_stateless_initialize_then_independent_calls(client):
    r = rpc(client, "/mcp/muse", "muse-tok", "initialize", {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "t", "version": "0"},
    })
    assert r.status_code == 200
    assert r.json()["result"]["serverInfo"]["name"] == "AgentTodo-Muse"
    assert "mcp-session-id" not in {k.lower() for k in r.headers}
    # No session header is ever reused; every call stands alone.
    assert rpc(client, "/mcp/muse", "muse-tok", "tools/list", rid=2).status_code == 200


def test_execution_contract_is_visible_in_mcp_tool_descriptions(client):
    agent = rpc(client, "/mcp/agent", "agent-tok", "tools/list").json()["result"]["tools"]
    descriptions = {t["name"]: " ".join(t["description"].split()) for t in agent}
    clarification = descriptions["request_clarification"]
    for phrase in (
        "STOP working immediately", "missing info/decisions", "secret/redaction/security",
        "unauthorized destructive operations", "unexpected repo baseline conflicts",
        "Never bypass security boundaries or guess past ambiguity",
    ):
        assert phrase in clarification
    result = descriptions["submit_stage_result"]
    for phrase in (
        "stored untruncated", "reports/verification notes here", "NOT as committed",
        "writable output directory", "verdict is required", "approved", "changes_requested",
        "attachments", "persisted on the Hub",
    ):
        assert phrase in result
    muse = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    create = next(t for t in muse if t["name"] == "create_task")
    description = " ".join(create["description"].split())
    assert "depends_on" in description and "base_branch" in description
    assert "after the first is merged" in description and "parallel baseline drift" in description


def test_end_to_end_dev_review_through_mcp_and_worker_api(client):
    t = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "add login", "workflow_type": "dev_review", "repo": "app",
        "acceptance_criteria": "tests pass",
    })
    tid = t["id"]
    assert t["status"] == "queued"

    # Worker (mac) claims the dev stage.
    r = client.post("/api/workers/claim", headers=WORKER,
                    json={"worker_id": "mac", "capabilities": ["codex", "antigravity"]})
    assert r.json()["task"]["id"] == tid

    ctx = call(client, "/mcp/agent", "agent-tok", "get_my_task", {"task_id": tid})
    assert ctx["stage"] == "dev" and ctx["branch"] == f"agent/{tid}"
    assert len(ctx["execution_rules"]) == 5
    rules = " ".join(ctx["execution_rules"])
    for required in (
        "request_clarification and STOP", "secret/redaction/security", "baseline conflicts",
        "submit_stage_result.summary", "output_dir", "output_files", "attachments",
        f"agent/{tid}", "Readonly/research", "propose_followup_task", "verdict",
    ):
        assert required in rules
    call(client, "/mcp/agent", "agent-tok", "report_progress",
         {"task_id": tid, "message": "halfway"})
    stage = call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
        "task_id": tid, "summary": "implemented", "branch_name": f"agent/{tid}",
    })
    assert stage["status"] == "queued" and stage["stage"] == "review"

    # Review stage by antigravity; missing verdict is rejected.
    client.post("/api/workers/claim", headers=WORKER,
                json={"worker_id": "mac", "capabilities": ["codex", "antigravity"]})
    bad = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "submit_stage_result", "arguments": {"task_id": tid, "summary": "x"}})
    assert bad.json()["result"]["isError"] is True
    done = call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
        "task_id": tid, "summary": "looks good", "verdict": "approved"})
    assert done["status"] == "in_review"

    # Worker finalize is a no-op for the status but records the session ref.
    fin = client.post(f"/api/workers/tasks/{tid}/finalize", headers=WORKER, json={
        "worker_id": "mac", "exit_code": 0, "session_ref": {"session_id": "agy-1"}})
    assert fin.json()["task"]["status"] == "in_review"

    detail = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {"task_id": tid})
    assert detail["task"]["artifacts"]["branch_name"] == f"agent/{tid}"
    client.app.state.settings.github_repos["app"] = "example/app"
    call(client, "/mcp/muse", "muse-tok", "set_task_pr", {"task_id": tid, "pr_number": 1, "pr_state": "merged"})
    accepted = client.post(
        f"/api/ui/tasks/{tid}/complete", headers={"Authorization": "Bearer adm"}, json={},
    )
    assert accepted.status_code == 200 and accepted.json()["status"] == "done"

    # The in_review email was queued exactly once for Muse.
    outbox = client.app.state.db.list_outbox()
    assert len(outbox) == 1 and outbox[0]["recipient"] == "muse@test.dev"


@pytest.mark.parametrize("actor", ["muse", "admin"])
@pytest.mark.parametrize("include_review", [False, True])
def test_design_first_decisions_and_paths_through_real_mcp_and_rest(client, actor, include_review):
    import base64

    admin = {"Authorization": "Bearer adm"}
    task = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "Design-first integration", "workflow_type": "design_first", "include_review": include_review,
    })
    tid = task["id"]
    assert task["include_review"] == include_review

    def claim(executor):
        return client.post("/api/workers/claim", headers=WORKER, json={
            "worker_id": executor, "capabilities": [executor],
        }).json()["task"]

    for revision in (1, 2):
        assert claim("codex")["current_stage"] == "design"
        gate = call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
            "task_id": tid, "summary": f"Design revision {revision}",
            "attachments": [{"filename": f"design-{revision}.html", "media_type": "text/html",
                             "content_base64": base64.b64encode(b"<h1>Task page</h1>").decode()}],
        })
        assert gate["status"] == "in_review" and gate["stage"] == "design_review"
        assert claim("codex") is None and claim("antigravity") is None
        for path in ("approve-design", "design-rework"):
            assert client.post(f"/api/ui/tasks/{tid}/{path}", json={"feedback": "revise"}).status_code == 401
            assert client.post(f"/api/ui/tasks/{tid}/{path}", headers=WORKER, json={"feedback": "revise"}).status_code == 401
        assert client.post(f"/api/ui/tasks/{tid}/complete", headers=admin, json={}).status_code == 400
        if revision == 1:
            if actor == "muse":
                denied = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {"name": "request_design_rework",
                    "arguments": {"task_id": tid, "feedback": "Increase contrast of the primary action"}}).json()["result"]
                assert denied.get("isError") is True
                rework = client.post(f"/api/ui/tasks/{tid}/design-rework", headers=admin,
                                     json={"feedback": "Increase contrast of the primary action"}).json()
            else:
                bad = client.post(f"/api/ui/tasks/{tid}/design-rework", headers=admin, json={"feedback": " "})
                assert bad.status_code == 400
                rework = client.post(f"/api/ui/tasks/{tid}/design-rework", headers=admin,
                                     json={"feedback": "Increase contrast of the primary action"}).json()
            assert rework["status"] == "queued" and rework["stage"] == "design"

    if actor == "muse":
        denied = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {"name": "approve_design",
                      "arguments": {"task_id": tid}}).json()["result"]
        assert denied.get("isError") is True
    result = client.post(f"/api/ui/tasks/{tid}/approve-design", headers=admin).json()
    assert result["stage"] == "develop" and result["status"] == "queued"
    # The executor can retrieve the exact approved revision across worker hosts.
    ctx = call(client, "/mcp/agent", "agent-tok", "get_my_task", {"task_id": tid})
    attachment_ids = ctx["design"]["design"]["attachment_ids"]
    assert len(attachment_ids) == 1
    attachment = call(client, "/mcp/agent", "agent-tok", "get_attachment", {
        "task_id": tid, "attachment_id": attachment_ids[0],
    })
    assert attachment["name"] == "design-2.html"
    assert base64.b64decode(attachment["content_base64"]) == b"<h1>Task page</h1>"
    assert claim("codex")["current_stage"] == "develop"
    after = call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
        "task_id": tid, "summary": "Implemented approved design", "branch_name": f"agent/{tid}",
    })
    if include_review:
        assert after["stage"] == "review" and after["status"] == "queued"
        assert claim("antigravity")["current_stage"] == "review"
        after = call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
            "task_id": tid, "summary": "Approved review", "verdict": "approved",
        })
    assert after["status"] == "in_review" and after["stage"] != "design_review"
    detail = client.get(f"/api/ui/tasks/{tid}", headers=admin).json()
    decisions = [event for event in detail["events"] if event["event_type"] in {"design_approved", "design_rework_requested"}]
    assert [event["actor"] for event in decisions] == ["admin", "admin"]
    assert detail["task"]["artifacts"] == {"branch_name": f"agent/{tid}"}


def test_design_first_dashboard_creation_and_draft_review_option(client):
    admin = {"Authorization": "Bearer adm"}
    created = client.post("/api/ui/tasks", headers=admin, json={
        "title": "Draft design task", "workflow_type": "design_first", "draft": True,
    }).json()
    approved = client.post(f"/api/ui/tasks/{created['id']}/approve", headers=admin,
                           json={"include_review": True})
    assert approved.status_code == 200
    assert approved.json()["stage"] == "design" and approved.json()["include_review"] is True


def test_executor_proposal_then_muse_approves(client):
    src = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "src"})
    prop = call(client, "/mcp/agent", "agent-tok", "propose_followup_task", {
        "source_task_id": src["id"], "title": "tidy up"})
    assert prop["status"] == "draft"
    drafts = call(client, "/mcp/muse", "muse-tok", "list_tasks", {"status": "draft"})
    assert [d["id"] for d in drafts] == [prop["id"]]
    ok = client.post(f"/api/ui/tasks/{prop['id']}/approve",
                     headers={"Authorization": "Bearer adm"}, json={})
    assert ok.status_code == 200 and ok.json()["status"] == "queued"


def test_subtask_guardrail_surfaces_as_tool_error(client):
    t = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "p"})
    r = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "create_subtask", "arguments": {"parent_task_id": t["id"], "title": "x"}})
    res = r.json()["result"]
    assert res["isError"] is True and "does not allow subtasks" in str(res["content"])


# ------------------------------------------------------------ worker REST


def test_worker_api_requires_worker_token(client):
    for headers in ({}, {"Authorization": "Bearer nope"}, {"Authorization": "Bearer adm"}):
        r = client.post("/api/workers/heartbeat", headers=headers,
                        json={"worker_id": "w", "capabilities": []})
        assert r.status_code == 401
    ok = client.post("/api/workers/heartbeat", headers=WORKER,
                     json={"worker_id": "w", "capabilities": ["codex"]})
    assert ok.status_code == 200 and ok.json()["abort_task_ids"] == []


def test_worker_version_registration_updates_legacy_and_list_interfaces(settings, monkeypatch):
    hub = VersionInfo(sha="abcdef123456", package_version="0.1.0")
    monkeypatch.setattr("server.main.get_runtime_version", lambda: hub)
    app = create_app(settings)
    with TestClient(app) as client:
        # /health is public and remains a snapshot after the code on disk changes.
        monkeypatch.setattr("server.main.get_runtime_version", lambda: VersionInfo(sha="123456abcdef"))
        assert client.get("/health").json() == {"ok": True, "version": hub.model_dump()}
        reported = {"sha": "123456abcdef", "package_version": "0.1.0"}
        for worker_id, fields in (
            ("current", {"version": hub.model_dump()}),
            ("outdated", {"version": reported}),
            ("package-only", {"version": {"package_version": "0.0.1"}}),
            ("unknown", {"version": {}}),
            ("legacy", {}),
        ):
            response = client.post("/api/workers/heartbeat", headers=WORKER, json={
                "worker_id": worker_id, **fields,
            })
            assert response.status_code == 200, response.text
        overview = client.get("/api/ui/overview", headers={"Authorization": "Bearer adm"}).json()
        workers = {w["id"]: w for w in overview["workers"]}
        assert overview["hub_version"] == hub.model_dump()
        assert workers["current"]["version_mismatch"] is False
        assert workers["outdated"]["version"] == reported
        assert workers["outdated"]["version_mismatch"] is True
        assert workers["package-only"]["version_mismatch"] is True
        assert workers["legacy"]["version"] is None
        assert workers["legacy"]["version_mismatch"] is None
        assert workers["unknown"]["version_mismatch"] is None
        muse = call(client, "/mcp/muse", "muse-tok", "list_workers", {})
        assert {w["id"]: w["version"] for w in muse} == {w["id"]: w["version"] for w in overview["workers"]}

        # A subsequent heartbeat updates the persisted snapshot for this node.
        assert client.post("/api/workers/heartbeat", headers=WORKER, json={
            "worker_id": "outdated", "version": hub.model_dump(),
        }).status_code == 200
        current = next(w for w in app.state.db.list_workers() if w["id"] == "outdated")
        assert current["version"] == hub.model_dump()
        # Downgrading to an old worker cannot leave stale version information.
        assert client.post("/api/workers/heartbeat", headers=WORKER, json={
            "worker_id": "outdated",
        }).status_code == 200
        assert next(w for w in app.state.db.list_workers() if w["id"] == "outdated")["version"] is None


def test_worker_claim_returns_null_when_empty(client):
    r = client.post("/api/workers/claim", headers=WORKER,
                    json={"worker_id": "w", "capabilities": ["codex"]})
    assert r.status_code == 200 and r.json() == {"task": None}


def test_finalize_by_wrong_worker_is_400(client):
    t = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "x"})
    client.post("/api/workers/claim", headers=WORKER,
                json={"worker_id": "a", "capabilities": ["codex"]})
    r = client.post(f"/api/workers/tasks/{t['id']}/finalize", headers=WORKER,
                    json={"worker_id": "b", "exit_code": 0})
    assert r.status_code == 400


def test_worker_progress_endpoint_auth_and_muse_visibility(client):
    t = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "live"})
    tid = t["id"]

    # Requires worker bearer token
    assert client.post(
        f"/api/workers/tasks/{tid}/progress",
        json={"worker_id": "mac", "message": "hi"},
    ).status_code == 401

    client.post("/api/workers/claim", headers=WORKER,
                json={"worker_id": "mac", "capabilities": ["codex"]})

    r = client.post(
        f"/api/workers/tasks/{tid}/progress",
        headers=WORKER,
        json={"worker_id": "mac", "message": "reading database", "stage": "execute", "event_kind": "command"},
    )
    assert r.status_code == 200 and r.json()["ok"] is True

    listed = call(client, "/mcp/muse", "muse-tok", "list_tasks", {"status": "running"})
    assert listed[0]["last_progress_at"] == r.json()["last_progress_at"]
    assert listed[0]["last_progress_message"] == "reading database"

    detail = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {"task_id": tid})
    assert detail["task"]["last_progress_message"] == "reading database"
    assert any(
        e["event_type"] == "progress" and e["actor"] == "worker:mac" and e["content"] == "reading database"
        for e in detail["events"]
    )

    call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {"task_id": tid, "summary": "done"})
    late = client.post(
        f"/api/workers/tasks/{tid}/progress",
        headers=WORKER,
        json={"worker_id": "mac", "message": "too late"},
    )
    assert late.status_code == 200 and late.json()["ignored"] is True


# -------------------------------------------------------------- dashboard


def test_dashboard_requires_login_and_cookie_hides_raw_token(client):
    assert client.get("/api/ui/overview").status_code == 401
    assert client.post("/api/auth/login", json={"token": "wrong"}).status_code == 401

    r = client.post("/api/auth/login", json={"token": "adm"})
    assert r.status_code == 200
    cookie = client.cookies.get(COOKIE_NAME)
    assert cookie and cookie != "adm"
    assert "httponly" in r.headers["set-cookie"].lower()
    assert client.get("/api/ui/overview").status_code == 200
    assert client.get("/api/auth/me").status_code == 200

    client.post("/api/auth/logout")
    client.cookies.clear()
    assert client.get("/api/ui/overview").status_code == 401


def test_dashboard_accepts_admin_bearer(client):
    r = client.get("/api/ui/overview", headers={"Authorization": "Bearer adm"})
    assert r.status_code == 200
    assert client.get("/api/ui/overview", headers=WORKER).status_code == 401


def test_dashboard_assets_are_local_and_available_without_login(client):
    from server.main import WEB_DIR

    index = client.get("/")
    assert 'lang="zh-CN"' in index.text
    assert "cdn.tailwindcss.com" not in index.text
    assert index.headers["cache-control"] == "no-cache"
    assert client.get("/", headers={"If-None-Match": index.headers["etag"]}).status_code == 304
    for asset, content_type in (
        ("dashboard.css", "text/css"),
        ("dashboard.js", "javascript"),
        ("vendor/marked.umd.js", "javascript"),
    ):
        path = f"/static/{asset}"
        # Keep content fingerprints in sync when an asset changes, so existing
        # CDN/browser entries from older deployments cannot hide the update.
        fingerprint = hashlib.sha256((WEB_DIR / asset).read_bytes()).hexdigest()[:12]
        versioned_path = f"{path}?v={fingerprint}"
        assert f'"{versioned_path}"' in index.text
        response = client.get(versioned_path)
        assert response.status_code == 200
        assert content_type in response.headers["content-type"]
        assert response.headers["cache-control"] == "no-cache"
        cached = client.get(versioned_path, headers={"If-None-Match": response.headers["etag"]})
        assert cached.status_code == 304
        assert cached.headers["cache-control"] == "no-cache"
    # Static serving must not make the protected task API public.
    assert client.get("/api/ui/overview").status_code == 401


def test_dashboard_cache_revalidates_updated_html_and_script(settings, tmp_path, monkeypatch):
    from server import main

    web = tmp_path / "web"
    web.mkdir()
    monkeypatch.setattr(main, "WEB_DIR", web)
    for name in ("index.html", "dashboard.js"):
        (web / name).write_text("before")
    app = main.create_app(settings)
    with TestClient(app) as client:
        for url, name in (("/", "index.html"), ("/static/dashboard.js", "dashboard.js")):
            before = client.get(url)
            (web / name).write_text("after deployment")
            after = client.get(url, headers={"If-None-Match": before.headers["etag"]})
            assert after.status_code == 200 and after.text == "after deployment"
            assert after.headers["etag"] != before.headers["etag"]
            assert after.headers["cache-control"] == "no-cache"
    app.state.db.close()


def test_dashboard_task_actions(client):
    client.post("/api/auth/login", json={"token": "adm"})
    created = client.post("/api/ui/tasks", json={"title": "ui task", "draft": True}).json()
    tid = created["id"]
    assert created["status"] == "draft"
    assert client.get("/api/ui/overview").json()["tasks"][0]["worker_id"] is None

    assert client.post(f"/api/ui/tasks/{tid}/approve", json={}).json()["status"] == "queued"
    client.post("/api/workers/claim", headers=WORKER,
                json={"worker_id": "w", "capabilities": ["codex"]})
    assert client.get("/api/ui/overview").json()["tasks"][0]["worker_id"] == "w"
    call(client, "/mcp/agent", "agent-tok", "request_clarification",
         {"task_id": tid, "question": "which env?"})
    d = client.get(f"/api/ui/tasks/{tid}").json()
    assert d["task"]["status"] == "blocked"
    assert d["task"]["blocking_question"] == "which env?"

    assert client.post(f"/api/ui/tasks/{tid}/clarify", json={"answer": "prod"}).json()["status"] == "queued"
    client.post("/api/workers/claim", headers=WORKER,
                json={"worker_id": "w", "capabilities": ["codex"]})
    call(client, "/mcp/agent", "agent-tok", "submit_stage_result",
         {"task_id": tid, "summary": "ok"})
    # Finished stages retain their worker after the active lease is released.
    assert client.get("/api/ui/overview").json()["tasks"][0]["worker_id"] == "w"
    assert client.post(f"/api/ui/tasks/{tid}/rework", json={"feedback": "more"}).json()["status"] == "queued"
    assert client.post(f"/api/ui/tasks/{tid}/cancel", json={"reason": "x"}).json()["status"] == "cancelled"

    ov = client.get("/api/ui/overview").json()
    assert ov["tasks"][0]["id"] == tid
    assert client.get("/api/ui/outbox").json()["outbox"]


def test_dashboard_task_events_report_total_and_page_by_id_cursor(client):
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="event pagination"))
    other = engine.create_task(TaskCreate(title="unrelated events"))
    for i in range(211):
        db.add_event(task["id"], "system", "progress", f"event {i + 1}")
        if i % 5 == 0:
            db.add_event(other["id"], "system", "progress", "interleaved")

    expected_ids = [event["id"] for event in db.list_events(task["id"], 1000)]

    auth = {"Authorization": "Bearer adm"}
    first = client.get(f"/api/ui/tasks/{task['id']}", headers=auth).json()
    assert first["events_total"] == 212
    assert len(first["events"]) == 100
    assert first["has_more"] is True
    assert first["next_cursor"] == first["events"][0]["id"]

    offset_page = client.get(
        f"/api/ui/tasks/{task['id']}?events_offset=100", headers=auth
    ).json()
    # New records must not shift the exclusive ID cursor into a duplicate page.
    db.add_event(task["id"], "system", "progress", "arrived while reading")

    pages = [first]
    while pages[-1]["has_more"]:
        page = client.get(
            f"/api/ui/tasks/{task['id']}?events_before_id={pages[-1]['next_cursor']}&events_offset=900",
            headers=auth,
        ).json()
        pages.append(page)

    ids = [event["id"] for page in pages for event in page["events"]]
    assert len(ids) == 212
    assert len(set(ids)) == 212
    assert sorted(ids) == expected_ids
    assert [event["id"] for page in pages for event in reversed(page["events"])] == list(reversed(expected_ids))
    assert pages[-1]["events_total"] == 213
    assert pages[-1]["has_more"] is False
    assert pages[-1]["next_cursor"] is None

    assert [event["id"] for event in offset_page["events"]] == [event["id"] for event in pages[1]["events"]]
    latest = client.get(f"/api/ui/tasks/{task['id']}", headers=auth).json()
    assert latest["events_total"] == 213 and latest["events"][-1]["content"] == "arrived while reading"
    muse_page = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {
        "task_id": task["id"], "events_limit": 100, "events_cursor": first["next_cursor"],
    })
    assert muse_page["events"] == pages[1]["events"] and muse_page["events_total"] == 213


def test_dashboard_event_page_boundaries_and_validation(client):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title="boundaries"))
    url = f"/api/ui/tasks/{task['id']}"
    auth = {"Authorization": "Bearer adm"}
    assert client.get(url).status_code == 401
    for params in ({"events_limit": -1}, {"events_limit": 101},
                   {"events_before_id": 0}, {"events_cursor": -1}, {"events_offset": -1},
                   {"events_before_id": 2, "events_cursor": 3}):
        assert client.get(url, params=params, headers=auth).status_code == 400
    zero = client.get(url, params={"events_limit": 0}, headers=auth).json()
    assert zero["events"] == [] and zero["events_total"] == 1 and zero["has_more"] is True
    for params in ({"events_offset": 1}, {"events_before_id": 1}):
        empty = client.get(url, params=params, headers=auth).json()
        assert empty["events"] == [] and empty["events_total"] == 1
        assert empty["has_more"] is False and empty["next_cursor"] is None
    one = client.get(url, params={"events_limit": 1}, headers=auth).json()
    assert len(one["events"]) == 1 and one["has_more"] is False and one["next_cursor"] is None


def test_invalid_transition_via_dashboard_is_400(client):
    client.post("/api/auth/login", json={"token": "adm"})
    tid = client.post("/api/ui/tasks", json={"title": "x"}).json()["id"]
    r = client.post(f"/api/ui/tasks/{tid}/complete", json={})
    assert r.status_code == 400 and "in_review" in r.json()["detail"]


def test_health_and_index(client):
    health = client.get("/health").json()
    assert health["ok"] is True
    assert set(health["version"]) == {"sha", "package_version"}
    r = client.get("/")
    assert r.status_code == 200 and "AgentHub" in r.text


def test_muse_bug_ui_gate_retry_and_frozen_context(client):
    engine, db = client.app.state.engine, client.app.state.db
    presets = call(client, "/mcp/muse", "muse-tok", "list_workflow_presets", {})
    assert "bug_ui" in presets["workflows"] and "human_gate" in presets["roles"]
    created = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "small UI bug", "workflow_type": "bug_ui", "bug_ui_triage": {"trivial": True},
    })
    tid = created["id"]
    dev = engine.claim("dev", ["codex"])
    call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
        "task_id": tid, "summary": "fixed", "attempt_id": dev["session_refs"]["dev"]["claim_id"],
    })
    detail = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {"task_id": tid})
    frozen = detail["task"]["plan"]
    assert detail["task"]["stage_executor"] == "human"
    # No executor-side gate/retry control leaks through the role boundary.
    tools = rpc(client, "/mcp/agent", "agent-tok", "tools/list").json()["result"]["tools"]
    assert not {"retry_stage", "approve_gate", "reject_gate"} & {t["name"] for t in tools}
    queued = call(client, "/mcp/muse", "muse-tok", "retry_stage", {
        "task_id": tid, "executor": "codex", "routing": {"model": "qc-model", "required_capabilities": ["macos"]},
    })
    assert queued["status"] == "queued"
    qc = engine.claim("qc", ["codex", "macos"])
    context = call(client, "/mcp/agent", "agent-tok", "get_my_task", {"task_id": tid})
    assert context["plan"] == frozen
    assert context["stage_config"]["model"] == "qc-model"
    assert context["stage_history"][0]["summary"] == "fixed"
    engine.request_clarification(tid, "need human verification")
    gate = call(client, "/mcp/muse", "muse-tok", "retry_stage", {"task_id": tid, "executor": "human"})
    assert gate["human_gate"] is True
    denied = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {"name": "approve_gate",
                  "arguments": {"task_id": tid, "note": "browser check passed"}}).json()["result"]
    assert denied.get("isError") is True
    approved = client.post(f"/api/ui/tasks/{tid}/approve-gate", headers={"Authorization": "Bearer adm"},
                           json={"note": "browser check passed"}).json()
    assert approved["status"] == "in_review" and approved["human_gate"] is False
    completed = client.post(f"/api/ui/tasks/{tid}/complete",
                            headers={"Authorization": "Bearer adm"}, json={})
    assert completed.status_code == 200
    assert db.get_task(tid)["status"] == "done"


def test_admin_stage_routing_and_gate_endpoints_require_auth(client):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title="admin bug", workflow_type="bug_ui", bug_ui_triage={"trivial": True}))
    tid = task["id"]
    engine.claim("dev", ["codex"])
    engine.submit_stage_result(tid, "fixed")
    routes = [(f"/api/ui/tasks/{tid}/retry-stage", {"executor": "cue"}),
              (f"/api/ui/tasks/{tid}/approve-gate", {"note": "accepted"}),
              (f"/api/ui/tasks/{tid}/reject-gate", {"feedback": "failed"})]
    for path, body in routes:
        assert client.post(path, json=body).status_code == 401
    assert client.get("/api/ui/workflows").status_code == 401
    admin = {"Authorization": "Bearer adm"}
    assert client.get("/api/ui/workflows", headers=admin).json()["workflows"]["bug_ui"]
    rejected = client.post(f"/api/ui/tasks/{tid}/reject-gate", json={"feedback": "layout still broken"}, headers=admin)
    assert rejected.status_code == 200 and rejected.json()["stage"] == "dev"
    engine.claim("dev", ["codex"])
    engine.submit_stage_result(tid, "fixed again")
    approved = client.post(f"/api/ui/tasks/{tid}/approve-gate", json={"note": "browser passed"}, headers=admin)
    assert approved.status_code == 200 and approved.json()["human_gate"] is False
    assert client.post(f"/api/ui/tasks/{tid}/complete", json={}, headers=admin).json()["status"] == "done"


def test_cue_matrix_order_preflight(client):
    response = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "create_task", "arguments": {
            "workflow_type": "research", "executor": "cue", "title": "浏览器复验",
            "acceptance_criteria": "390×844 与 1440×900 × 浅/深四格，网络层计数为 0",
        },
    }).json()["result"]
    assert response.get("isError")
    error = response["structuredContent"]["error"]
    assert error["code"] == "agent_capability_conflict"
    assert set(error["missing_capabilities"]) == {"viewport", "theme", "network-count"}
    assert "Cue" in error["message"] and "reroute" in error["message"]
    assert client.app.state.engine.claim("mac", ["cue"]) is None


def test_cue_profile_and_legacy_reassignment(client):
    engine = client.app.state.engine
    engine.heartbeat(WorkerHeartbeatRequest(worker_id="mac-local", capabilities=["cue", "codex"]))
    workers = call(client, "/mcp/muse", "muse-tok", "list_workers", {})
    worker = next(w for w in workers if w["id"] == "mac-local")
    cue = next(a for a in client.app.state.db.agent_registry.snapshot()["agents"] if a["id"] == "cue")
    assert worker["agent_capabilities"]["cue"] == cue["agent_capabilities"] == {
        "viewport": False, "theme": False, "network-count": False, "attachment-max": 12288,
    }
    tid = engine.create_task(TaskCreate(
        title="Four-cell matrix", workflow_type="research", stage_executor="cue", draft=True,
    ))["id"]
    with pytest.raises(EngineError, match="Cue.*theme.*viewport"):
        engine.approve_proposal(tid)
    assert engine._get(tid)["status"] == "draft"
    engine.approve_proposal(tid, {"stage_executor": "codex"})
    assert engine.claim("mac-local", ["codex"])["id"] == tid
    engine.request_clarification(tid, "Pause")
    before = engine._get(tid)
    with pytest.raises(EngineError, match="Cue.*reroute"):
        engine.retry_stage(tid, executor="cue")
    assert engine._get(tid) == before


@pytest.mark.parametrize(("capabilities", "brief", "missing"), [
    (["viewport"], "", "viewport"),
    (["theme"], "", "theme"),
    (["network-count"], "", "network-count"),
    ([], "需单次读取 attachment-max=65536", "attachment-max"),
    ([], "390x844 / 1440x900 light and dark", "theme.*viewport"),
])
def test_cue_capability_requirements(stack, capabilities, brief, missing):
    with pytest.raises(EngineError, match=missing):
        stack.engine.create_task(TaskCreate(
            title="QC", stage_executor="cue", required_capabilities=capabilities, description=brief,
        ))


def test_cue_preflight_scopes_graph_work_and_rechecks_old_claims(client):
    engine = client.app.state.engine
    engine.heartbeat(WorkerHeartbeatRequest(worker_id="mac-local", capabilities=["cue", "macos", "codex"]))
    task = engine.create_task(TaskCreate(title="四格矩阵及单页检查", repo="agent-todo"))
    tid = task["id"]
    spec = {
        "node_key": "browser", "instruction": "检查当前页面", "acceptance": "四格矩阵",
        "legacy_stage_config": {"default_executor": "cue"}, "required_capabilities": ["cue"],
        "required_permissions": ["task.claim", "task.submit", "code.read"],
    }
    insert_direct_graph_draft(client, tid, [spec])
    report = engine.dry_run_requirement_graph_reachability(tid)
    assert not report["ok"]
    assert report["conflicts"][0]["rejections"][0]["missing_capabilities"] == ["theme", "viewport"]
    with pytest.raises(EngineError, match="Cue.*browser.*reroute"):
        engine.seal_requirement_graph(tid, 0)
    # The matrix belongs to another Node. Cue only needs its current viewport.
    engine.edit_requirement_graph_draft(tid, 0, [
        {**spec, "acceptance": "报告当前视口，分块核对 358933 bytes"},
        {"node_key": "matrix", "instruction": "四格矩阵", "depends_on": ["browser"]},
    ])
    sealed = engine.seal_requirement_graph(tid, 1)
    node_id = next(n["node_id"] for n in sealed["graph"]["nodes"] if n["node_key"] == "browser")
    assert engine.graph_authorized_candidates(tid, node_id)
    # Simulate a frozen pre-upgrade order that passed the old checks.
    with engine.db.transaction() as conn:
        conn.execute("UPDATE nodes SET acceptance=? WHERE node_id=?", ("四格矩阵", node_id))
    assert engine.graph_authorized_candidates(tid, node_id) == []
    assert engine.claim_next_requirement_graph_node("mac-local", available_executors=["cue"]) is None
    with pytest.raises(EngineError, match="Cue.*reroute"):
        engine.claim_requirement_graph_node(tid, node_id, "mac-local", executor="cue")
    assert not engine.get_requirement_graph_state(tid)["graph"]["attempt_history"]


def test_legacy_cue_claim_skips_incompatible_queue_entry(stack):
    engine = stack.engine
    old = engine.create_task(TaskCreate(title="Existing order", stage_executor="cue"))
    with stack.db.transaction():
        stack.db.update_task(old["id"], acceptance_criteria="四格矩阵")
    with pytest.raises(EngineError, match="Cue.*reroute"):
        engine.claim("mac-local", ["cue"])
    compatible = engine.create_task(TaskCreate(
        title="检查当前视口，无需四格", description="分块读取 358933 bytes，attachment-max=12288",
        stage_executor="cue",
    ))
    assert engine.claim("mac-local", ["cue"])["id"] == compatible["id"]
    assert engine._get(old["id"])["stage_history"] == []


def test_cue_mapped_graph_preserves_title_requirement(stack):
    engine = stack.engine
    tid = engine.create_task(TaskCreate(
        title="四格验收", description="验证登录流程", stage_executor="cue", draft=True, repo="agent-todo",
    ))["id"]
    engine.create_requirement_graph_draft(tid)
    with pytest.raises(EngineError, match="Cue.*theme.*viewport"):
        engine.approve_proposal(tid)


def test_cue_automatic_verdict_gate_reports_capability_conflict(client):
    engine = client.app.state.engine
    tid = engine.create_task(TaskCreate(title="QC", repo="agent-todo"))["id"]
    insert_direct_graph_draft(client, tid, [{
        "node_key": "qc", "instruction": "四格矩阵", "required_gate": True,
        "require_verdict": True, "legacy_stage_config": {"default_executor": "cue"},
    }])
    report = engine.dry_run_requirement_graph_reachability(tid)
    assert not report["ok"]
    assert report["conflicts"][0]["rejections"][0]["missing_capabilities"] == ["theme", "viewport"]
