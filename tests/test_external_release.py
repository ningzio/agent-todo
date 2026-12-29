"""Admission and externally verified graph settlement across the real MCP/API boundary."""

import base64
from types import SimpleNamespace

import pytest

from server.engine import EngineError
from server.release import release_actions
from shared.models import AttachmentUpload, ReleaseIntent, TaskCreate, WorkerHeartbeatRequest
from shared.workflows import task_stage
from test_mcp_and_api import call, client, insert_direct_graph_draft, rpc  # noqa: F401


def test_release_brief_cannot_fall_back_to_legacy(client):
    engine = client.app.state.engine
    engine.settings.requirement_graph_default_routing_enabled = True
    result = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "create_task", "arguments": {
            "title": "T-704 上线：父分支合 main 并部署漫读",
            "description": "任务：建PR父分支->main并合并；部署rss-pipeline到大阪生产",
            "repo": "agent-todo", "required_capabilities": ["server-ops"],
        },
    }).json()["result"]
    assert result.get("isError")
    error = result["structuredContent"]["error"]
    assert error["code"] == "release_permission_conflict"
    assert error["missing_permissions"] == ["deploy", "pr.merge"]
    assert not engine.db.query_one("SELECT 1 FROM tasks")


def test_draft_approval_checks_latest_brief(stack):
    task = stack.engine.create_task(TaskCreate(title="maintenance", draft=True))
    with pytest.raises(EngineError, match="deploy"):
        stack.engine.approve_proposal(task["id"], {"description": "Deploy to production"})
    assert stack.engine._get(task["id"])["status"] == "draft"


def test_legacy_release_contract_is_checked_across_the_plan(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(
        title="maintenance", description="Deploy to production", draft=True, repo="agent-todo",
        stage_overrides={"execute": {
            "required_permissions": ["pr.merge"],
            "session_permissions_max": ["pr.merge"],
        }},
    ))
    with pytest.raises(EngineError, match="human-only"):
        engine.approve_proposal(task["id"])
    assert engine._get(task["id"])["status"] == "draft"

    task = engine.create_task(TaskCreate(
        title="merge PR #10", repo="agent-todo", stage_executor="human",
        release=ReleaseIntent(node_key="execute", operation="execute", target_branch="main"),
        stage_overrides={"execute": {
            "required_permissions": ["pr.merge"],
            "session_permissions_max": ["pr.merge"],
        }},
    ))
    assert task["status"] == "in_review"
    assert task_stage(task).required_permissions == ["pr.merge"]


def test_legacy_claim_rechecks_a_brief_changed_after_admission(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="maintenance", repo="agent-todo"))
    engine.db.update_task(task["id"], description="Merge PR #10 and deploy to production")
    engine.heartbeat(WorkerHeartbeatRequest(worker_id="worker-1", capabilities=["codex"]))
    with pytest.raises(EngineError, match="missing"):
        engine.claim("worker-1", ["codex"])
    assert engine._get(task["id"])["status"] == "queued"
    other = engine.create_task(TaskCreate(title="ordinary task"))
    assert engine.claim("worker-1", ["codex"])["id"] == other["id"]


@pytest.mark.parametrize(("brief", "expected"), [
    ("任务：建PR父分支->main并合并；部署rss-pipeline到大阪生产", {"pr.merge", "deploy"}),
    ("Do not merge or deploy", set()),
    ("部署 rss-pipeline 到生产", {"deploy"}),
    ("merge and deploy", {"pr.merge", "deploy"}),
    ("合并部署", {"pr.merge", "deploy"}),
    ("禁止合并PR或部署", set()),
    ("部署等 Wally，外部已完成合并部署", set()),
    ("Review deploy permissions. Deploy to production.", {"deploy"}),
    ("Do not merge the PR. Deploy to production", {"deploy"}),
    ("Review is done. Merge PR #42 and deploy to production", {"pr.merge", "deploy"}),
    ("核验已合并 PR，检查部署状态", set()),
    ("Review merge queue and deployment permissions", set()),
    ("将 PR #116 合并到 main 并部署到生产", {"pr.merge", "deploy"}),
])
def test_release_intent_detection_is_clause_scoped(brief, expected):
    assert release_actions(brief) == expected


def test_custom_release_node_needs_declared_human_permissions(stack):
    engine = stack.engine
    tid = engine.create_task(TaskCreate(title="ship", repo="agent-todo", draft=True))["id"]
    engine.create_requirement_graph_draft(tid)
    for spec in [
        {"node_key": "ops", "instruction": "Merge PR #42 and deploy to production"},
        {"node_key": "ops", "instruction": "将 PR 合并到 main 并部署到生产", "session_permissions_max": ["deploy"]},
        {"node_key": "ops", "required_permissions": ["deploy"]},
        {"node_key": "deploy"},
        {"node_key": "merge_deploy", "execution_mode": "interactive", "workspace_policy": "none",
         "required_permissions": ["pr.merge"]},
    ]:
        with pytest.raises(EngineError, match="deploy"):
            engine.edit_requirement_graph_draft(tid, 0, [spec])
        assert engine.get_requirement_graph_state(tid)["revision"] == 0


@pytest.mark.parametrize("title", [
    "只做开发，禁止合并，不部署", "核验已合并 PR，检查部署状态",
    "Review merge queue and deployment permissions", "Do not merge or deploy",
    "合并/部署节点权限与图状态收尾", "合并部署类提前报缺权限",
])
def test_non_release_briefs_remain_claimable(stack, title):
    assert stack.engine.create_task(TaskCreate(title=title))["status"] == "queued"


ADMIN = {"Authorization": "Bearer adm"}


def _release_fixture(client, monkeypatch, *, gate=None, merge_only=False,
                     target_environment="production", evidence_environment="production",
                     include_scope=True):
    engine = client.app.state.engine
    source = engine.create_task(TaskCreate(title="Verify production", repo="agent-todo"))["id"]
    insert_direct_graph_draft(client, source, [{"node_key": "smoke"}])
    state = engine.seal_requirement_graph(source, 0)
    source_node = state["graph"]["nodes"][0]["node_id"]
    worker = "osaka-a1-01"
    engine.heartbeat(WorkerHeartbeatRequest(worker_id=worker, capabilities=["codex", "server-ops"]))
    claim = engine.claim_requirement_graph_node(source, source_node, worker, executor="codex")
    args = source, source_node, claim["attempt_id"], claim["fence"], worker
    environment_label = {
        "production": "production", "staging": "staging", "osaka-production": "大阪生产",
    }.get(evidence_environment, evidence_environment)
    report = (f"https://github.com/ningzio/agent-todo/pull/116 head {'a' * 40} "
              f"merged {'b' * 40} deployed {'c' * 40} {environment_label} version 20261229.001")
    upload = engine.upload_requirement_graph_node_evidence(
        *args, AttachmentUpload(filename="release.md", content_base64=base64.b64encode(report.encode()).decode()),
    )
    engine.finish_requirement_graph_node(*args, "verified")
    title = ("Merge PR #116 into main" if merge_only else
             f"Merge PR #116 into main and deploy to {target_environment}")
    scope = None
    if include_scope:
        scope = {"node_key": "release", "operation": "execute", "target_branch": "main"}
        if not merge_only:
            scope["environment"] = target_environment
    tid = engine.create_task(TaskCreate(title=title, repo="agent-todo", draft=True, release=scope))["id"]
    engine.create_requirement_graph_draft(tid)
    nodes = [{
        "node_key": "release", "execution_mode": "interactive", "workspace_policy": "none",
        "required_permissions": ["pr.merge"] if merge_only else ["pr.merge", "deploy"],
        "depends_on": ["gate"] if gate is not None else [],
    }]
    if gate is not None:
        nodes.append({"node_key": "gate", "kind": "approval", "execution_mode": "interactive",
                      "required_gate": True})
    engine.edit_requirement_graph_draft(tid, 0, nodes)
    engine.approve_proposal(tid)
    state = engine.seal_requirement_graph(tid, 1)
    ids = {n["node_key"]: n["node_id"] for n in state["graph"]["nodes"]}
    if gate is not None:
        engine.decide_requirement_graph_approval(tid, ids["gate"], approved=gate, note="release decision")
    assert engine._get(tid)["status"] == ("blocked" if gate is False else "in_review")
    url = f"/api/admin/tasks/{tid}/requirement-graph/external-release"
    context_digest = "0" * 64
    if include_scope:
        response = client.get(url, params={"node_id": ids["release"]}, headers=ADMIN)
        assert response.status_code == 200, response.text
        context_digest = response.json()["context_digest"]
    body = {
        "node_id": ids["release"], "context_digest": context_digest,
        "decision": "accept", "reason": "Checked production health and authorized closure",
        "pr_number": 116, "head_branch": f"agent/{tid}-integration",
        "head_sha": "a" * 40, "merge_sha": "b" * 40,
        "environment": evidence_environment, "deployed_sha": "c" * 40,
        "deployment_version": "20261229.001",
        "evidence_task_id": source, "attachment_id": upload["id"], "attachment_sha256": upload["sha256"],
    }
    if merge_only:
        del body["deployment_version"], body["deployed_sha"], body["environment"]
    repo = {"full_name": "ningzio/agent-todo"}
    pr = {
        "number": 116, "state": "closed", "merged": True, "merge_commit_sha": body["merge_sha"],
        "head": {"ref": body["head_branch"], "sha": body["head_sha"], "repo": repo},
        "base": {"ref": "main", "repo": repo},
    }

    def github(method, path, **kwargs):
        assert method == "GET"
        if path.endswith("/pulls/116"):
            return pr
        assert path == f"/repos/ningzio/agent-todo/compare/{'b' * 40}...{'c' * 40}"
        return {"base_commit": {"sha": "b" * 40}, "merge_base_commit": {"sha": "b" * 40},
                "status": "ahead"}

    monkeypatch.setattr(engine.github, "_request", github)
    return tid, url, body, pr, ids


def _attest(client, url, body):
    response = client.post(url, headers=ADMIN, json=body)
    assert response.status_code == 200, response.text
    return response.json()["attestation_id"]


def _close(client, tid, event_id):
    return call(client, "/mcp/muse", "muse-tok", "close_external_release",
                {"task_id": tid, "attestation_id": event_id})


def test_muse_consumes_only_independent_verified_release(client, monkeypatch):
    tid, url, body, pr, ids = _release_fixture(client, monkeypatch)
    engine = client.app.state.engine
    for token in ("agent-tok", "muse-tok", "work-tok"):
        assert client.post(url, headers={"Authorization": f"Bearer {token}"}, json=body).status_code in (401, 403)
    for override in ({"attachment_sha256": "d" * 64}, {"evidence_task_id": tid},
                     {"head_branch": "other"}, {"context_digest": "e" * 64},
                     {"pr_number": 11}, {"deployed_sha": "f" * 40},
                     {"deployment_version": "20261229.00"}, {"merge_sha": "a1" * 20},
                     {"deployed_sha": None, "deployment_version": None}):
        assert client.post(url, headers=ADMIN, json={**body, **override}).status_code >= 400
    event_id = _attest(client, url, body)
    with pytest.raises(EngineError, match="Muse-only"):
        engine.close_external_release(tid, event_id, actor="executor")
    with pytest.raises(EngineError, match="attestation"):
        engine.close_external_release(tid, event_id - 1, actor="muse")
    result = _close(client, tid, event_id)
    assert (result["root_status"], result["task_status"]) == ("succeeded", "done")
    assert result["node_statuses"] == {ids["release"]: "succeeded"}
    state = engine.get_requirement_graph_state(tid)
    assert not state["graph"]["attempt_history"]
    assert state["graph"]["result_summaries"][0]["source_attempt_id"] is None
    assert not engine._get(tid)["needs_human"]
    with pytest.raises(EngineError):
        engine.close_external_release(tid, event_id, actor="muse")
    row = engine.db.query_one("SELECT id FROM task_events WHERE task_id=? AND event_type='external_release_closed'", (tid,))
    audit = engine.db.get_event(tid, row["id"])
    assert audit["actor"] == "muse" and audit["payload"]["record"] == body
    assert audit["payload"]["attestation_id"] == event_id


def test_supersession_never_approves_an_unsettled_gate(client, monkeypatch):
    tid, url, body, pr, ids = _release_fixture(client, monkeypatch, gate=False)
    assert client.post(url, headers=ADMIN, json=body).status_code >= 400
    event_id = _attest(client, url, {**body, "decision": "supersede"})
    result = _close(client, tid, event_id)
    assert result["task_status"] == result["root_status"] == "cancelled"
    assert result["node_statuses"] == {ids["gate"]: "cancelled", ids["release"]: "skipped"}
    state = client.app.state.engine.get_requirement_graph_state(tid)
    assert not state["root_acceptance"]["accepted"]
    assert [a["outcome"] for a in state["graph"]["attempt_history"]] == ["rejected"]


@pytest.mark.parametrize("change", ["open", "head", "merge", "base", "repo", "attachment", "race", "ancestry"])
def test_external_release_fails_closed(client, monkeypatch, change):
    tid, url, body, pr, ids = _release_fixture(client, monkeypatch)
    engine = client.app.state.engine
    event_id = _attest(client, url, body)
    before = engine.get_requirement_graph_state(tid)
    if change == "open":
        pr["merged"] = False
    elif change == "head":
        pr["head"]["sha"] = "f" * 40
    elif change == "merge":
        pr["merge_commit_sha"] = "f" * 40
    elif change == "base":
        pr["base"]["ref"] = "other"
    elif change == "repo":
        pr["head"]["repo"] = {"full_name": "unrelated/repository"}
    elif change == "attachment":
        meta = engine.db.get_attachment(body["evidence_task_id"], body["attachment_id"])
        engine.attachments.file_path(meta).write_bytes(b"forgery")
    else:
        request = engine.github._request

        def changed(method, path, **kwargs):
            data = request(method, path, **kwargs)
            if "/compare/" in path:
                if change == "race":
                    engine.db.update_task(tid, blocking_question="new hold")
                else:
                    data["status"] = "diverged"
            return data

        monkeypatch.setattr(engine.github, "_request", changed)
    with pytest.raises(EngineError):
        engine.close_external_release(tid, event_id, actor="muse")
    assert engine.get_requirement_graph_state(tid) == before
    assert not engine.db.query_one(
        "SELECT 1 FROM task_events WHERE task_id=? AND event_type='external_release_closed'", (tid,),
    )

def test_only_latest_attestation_can_close_an_approved_merge_only_graph(client, monkeypatch):
    tid, url, body, _, ids = _release_fixture(client, monkeypatch, gate=True, merge_only=True)
    old = _attest(client, url, {**body, "decision": "supersede"})
    latest = _attest(client, url, body)
    with pytest.raises(EngineError, match="superseded"):
        client.app.state.engine.close_external_release(tid, old, actor="muse")
    result = _close(client, tid, latest)
    assert result["task_status"] == "done"
    assert result["node_statuses"] == {ids["gate"]: "succeeded", ids["release"]: "succeeded"}


def test_dispatch_refuses_stale_release_brief_without_assigning_a_worker(stack):
    engine = stack.engine
    engine.db.auto_assignment.set_project_enabled("agent-todo", True)
    task = engine.create_task(TaskCreate(title="maintenance", repo="agent-todo"))
    engine.db.update_task(task["id"], description="Merge PR #42 and deploy to production")
    assert engine.auto_assign_queued()["refused"] == 1
    assignment = engine.db.auto_assignment.get_assignment(task["id"], "execute")
    assert assignment["status"] == "refused"
    assert assignment["decision_reason"] == "release_permission_conflict"
    assert assignment["candidates"][0]["missing_permissions"] == ["deploy", "pr.merge"]


@pytest.mark.parametrize("key", ["deploy", "deploy_verify", "merge", "verify_deploy"])
def test_historical_key_never_authorizes_external_closure(stack, key):
    from test_requirement_graph_engine import _root_graph

    task, _ = _root_graph(stack, nodes=[
        {"key": "gate", "kind": "approval", "execution_mode": "interactive", "required_gate": True},
        {"key": key, "dependencies": ("@gate",), "permission_mode": "workspace-write"},
    ])
    tid = task["id"]
    stack.engine.decide_requirement_graph_approval(tid, f"node:{tid}:gate", approved=False, note="changes needed")
    with pytest.raises(EngineError, match="declared or reviewed"):
        stack.engine.external_release_context(tid, f"node:{tid}:{key}")


def test_seal_rechecks_current_task_intent(client):
    engine = client.app.state.engine
    tid = engine.create_task(TaskCreate(title="maintenance", repo="agent-todo"))["id"]
    insert_direct_graph_draft(client, tid, [{"node_key": "ops"}])
    engine.db.update_task(tid, acceptance_criteria="Deploy to production")
    with pytest.raises(EngineError, match="deploy") as exc:
        engine.seal_requirement_graph(tid, 0)
    assert exc.value.code == "release_permission_conflict"
    assert not engine.get_requirement_graph_state(tid)["active"]


@pytest.mark.parametrize("description", [
    "已上线20261229.001。只合main不部署，部署等Wally。合并/部署节点权限与图状态收尾",
    "pr.merge/deploy不下放，子以父分支为base父验收串行合并，最终只父交付。只合main不部署。",
    "只读核验已合并 PR，检查部署状态。Verify deploy to production.",
])
def test_development_policy_does_not_block_dispatch(stack, description):
    _exercise_dev_routes(stack, "Development", description, "")


def _exercise_dev_routes(stack, title, description, acceptance):
    engine = stack.engine
    worker = "osaka-a1-01"
    caps = ["codex", "linux", "server-ops"]
    engine.heartbeat(WorkerHeartbeatRequest(worker_id=worker, capabilities=caps, max_concurrency=5))
    args = dict(title=title, description=description, acceptance_criteria=acceptance,
                workflow_type="dev_review", repo="agent-todo", required_capabilities=["server-ops"])
    task = engine.create_task(TaskCreate(**args))
    assert engine.claim(worker, caps)["id"] == task["id"]
    draft = engine.create_task(TaskCreate(**args, draft=True))
    assert engine.approve_proposal(draft["id"])["status"] == "queued"
    stack.db.auto_assignment.set_project_enabled("agent-todo", True)
    assert engine.auto_assign_queued()["assigned"] == 1
    assert engine.claim(worker, caps)["id"] == draft["id"]
    tid = engine.create_task(TaskCreate(**args, draft=True))["id"]
    engine.create_requirement_graph_draft(tid)
    engine.edit_requirement_graph_draft(tid, 0, [
        {"node_key": "dev", "instruction": description, "required_capabilities": ["server-ops"],
         "required_permissions": ["code.read", "task.claim", "task.submit"]},
        {"node_key": "review", "depends_on": ["dev"], "required_gate": True,
         "require_verdict": True, "on_reject": "dev"},
    ])
    engine.approve_proposal(tid)
    state = engine.seal_requirement_graph(tid, 1)
    node_id = next(n["node_id"] for n in state["graph"]["nodes"] if n["node_key"] == "dev")
    assert engine.claim_requirement_graph_node(tid, node_id, worker)["node_id"] == node_id


def test_deployment_migration_requires_explicit_human_route(client):
    engine = client.app.state.engine
    args = {"title": "部署漫读翻译修复到生产", "repo": "agent-todo",
            "required_capabilities": ["server-ops"],
            "release": {"node_key": "execute", "operation": "execute", "environment": "production"}}
    with pytest.raises(EngineError, match="deploy"):
        engine.create_task(TaskCreate(**args))
    args["stage_overrides"] = {"execute": {"required_permissions": ["deploy"]}}
    with pytest.raises(EngineError, match="human-only"):
        engine.create_task(TaskCreate(**args))
    receipt = call(client, "/mcp/muse", "muse-tok", "create_task", {**args, "executor": "human"})
    task = engine._get(receipt["id"])
    assert task["status"] == "in_review" and task_stage(task).human_gate
    assert task_stage(task).required_permissions == ["deploy"]
    assert task["plan"]["release"]["environment"] == "production"


def test_release_actions_cannot_be_sealed_without_their_target_scope(stack):
    engine = stack.engine
    tid = engine.create_task(TaskCreate(title="Release", repo="agent-todo", draft=True))["id"]
    engine.create_requirement_graph_draft(tid)
    with pytest.raises(EngineError) as error:
        engine.edit_requirement_graph_draft(tid, 0, [{
            "node_key": "release", "execution_mode": "interactive", "workspace_policy": "none",
            "required_permissions": ["pr.merge", "deploy"],
        }])
    assert error.value.code == "release_scope_required"
    assert set(error.value.context["missing_scope"]) == {
        "operation=execute", "target_branch", "environment",
    }
    assert engine.get_requirement_graph_state(tid)["revision"] == 0


def test_unscoped_legacy_release_refuses_external_closure(stack):
    from unittest.mock import patch
    from test_requirement_graph_engine import _root_graph

    permissions = ["task.claim", "task.submit", "code.read", "project.view", "deploy"]
    with patch.object(stack.engine, "_require_release_scope", return_value=None):
        task, _ = _root_graph(stack, nodes=[
            {"key": "gate", "kind": "approval", "execution_mode": "interactive",
             "required_gate": True, "workspace_policy": "none", "code_input": "none"},
            {"key": "ship", "dependencies": ("@gate",), "execution_mode": "interactive",
             "permission_mode": "readonly", "workspace_policy": "none", "code_input": "none",
             "permissions": permissions, "session_permissions": permissions},
        ])
    tid = task["id"]
    stack.engine.decide_requirement_graph_approval(tid, f"node:{tid}:gate", approved=False, note="hold")
    with pytest.raises(EngineError) as error:
        stack.engine.external_release_context(tid, f"node:{tid}:ship")
    assert error.value.code == "release_scope_required"


def test_production_scope_rejects_complete_staging_report(client, monkeypatch):
    _, url, body, _, _ = _release_fixture(
        client, monkeypatch, target_environment="production", evidence_environment="staging",
    )
    assert body["environment"] == "staging"
    response = client.post(url, headers=ADMIN, json=body)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_evidence"


def test_missing_production_scope_cannot_close_with_complete_staging_evidence(client, monkeypatch):
    from unittest.mock import patch

    engine = client.app.state.engine
    with patch.object(engine, "_require_release_scope", return_value=None):
        _, url, body, _, _ = _release_fixture(
            client, monkeypatch, target_environment="production",
            evidence_environment="staging", include_scope=False,
        )
    response = client.post(url, headers=ADMIN, json=body)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "release_scope_required"


def test_scoped_verification_is_not_an_execution_grant(client):
    receipt = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "Release readiness"})
    assert "release_advisory" in receipt
    engine = client.app.state.engine
    intent = {"node_key": "deploy", "operation": "verify", "environment": "production"}
    tid = engine.create_task(TaskCreate(title="check rollout", draft=True, repo="agent-todo",
                                       release=intent))["id"]
    engine.create_requirement_graph_draft(tid)
    with pytest.raises(EngineError, match="exceed"):
        engine.edit_requirement_graph_draft(tid, 0, [{"node_key": "deploy", "required_permissions": ["deploy"]}])
    engine.edit_requirement_graph_draft(tid, 0, [{"node_key": "deploy", "instruction": "核验部署状态"}])
    engine.approve_proposal(tid)
    assert engine.seal_requirement_graph(tid, 1)["active"]


def test_historical_release_instruction_does_not_freeze_independent_work(stack):
    from test_requirement_graph_engine import _root_graph

    task, _ = _root_graph(stack, nodes=[{"key": "execute"}, {"key": "ops"}])
    tid = task["id"]
    stack.db.update_task(tid, description="Merge PR #42 and deploy to production")
    with stack.db.transaction() as conn:
        conn.execute("UPDATE nodes SET instruction=? WHERE task_id=? AND node_key='ops'",
                     ("Deploy to production", tid))
    with pytest.raises(EngineError, match="deploy"):
        stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:ops", "osaka-a1-01")
    assert stack.engine.claim_requirement_graph_node(tid, f"node:{tid}:execute", "osaka-a1-01")


def _two_round_release(client, monkeypatch):
    from test_requirement_graph_engine import _finish_graph_writer

    engine = client.app.state.engine
    stack = SimpleNamespace(engine=engine, db=engine.db)
    _, _, record, pr, _ = _release_fixture(client, monkeypatch)
    task = engine.create_task(TaskCreate(
        title="ship", repo="agent-todo", draft=True,
        release={"node_key": "ship", "operation": "execute", "target_branch": "main",
                 "environment": "production"},
    ))
    tid = task["id"]
    engine.create_requirement_graph_draft(tid)
    permissions = ["code.read", "task.claim", "task.submit"]
    engine.edit_requirement_graph_draft(tid, 0, [
        {"node_key": "writer", "permission_mode": "workspace-write", "require_code_delivery": True,
         "required_permissions": [*permissions, "code.write"], "required_capabilities": ["server-ops"]},
        {"node_key": "test", "depends_on": ["writer"], "code_input": "inherit",
         "required_permissions": permissions, "required_capabilities": ["server-ops"]},
        {"node_key": "gate", "kind": "approval", "required_gate": True, "execution_mode": "interactive",
         "depends_on": ["writer"], "workspace_policy": "none", "code_input": "none",
         "require_verdict": True, "on_reject": "writer"},
        {"node_key": "ship", "execution_mode": "interactive", "workspace_policy": "none",
         "code_input": "none", "depends_on": ["test", "gate"], "required_permissions": ["deploy", "pr.merge"]},
    ])
    engine.approve_proposal(tid)
    state = engine.seal_requirement_graph(tid, 1)
    ids = {n["node_key"]: n["node_id"] for n in state["graph"]["nodes"]}

    def run_test(delivery):
        claim = engine.claim_requirement_graph_node(tid, ids["test"], "osaka-a1-01")
        assert claim["upstream_artifacts"] == [delivery]
        engine.finish_requirement_graph_node(
            tid, ids["test"], claim["attempt_id"], claim["fence"], "osaka-a1-01", "tests passed",
            session_ref={"observed_head": delivery["commit_sha"]},
        )

    first = _finish_graph_writer(stack, tid, "writer", "d" * 40, node_id=ids["writer"])
    run_test(first)
    engine.decide_requirement_graph_approval(tid, ids["gate"], approved=False, note="fix it")
    second = _finish_graph_writer(stack, tid, "writer", record["head_sha"], node_id=ids["writer"])
    assert second["fence"] > first["fence"]
    engine.decide_requirement_graph_approval(tid, ids["gate"], approved=True, note="current build checked")
    pr["head"]["ref"] = second["branch_name"]
    record.update(node_id=ids["ship"], head_branch=second["branch_name"])
    url = f"/api/admin/tasks/{tid}/requirement-graph/external-release"
    return tid, ids, record, url, lambda: run_test(second)


def test_external_accept_needs_both_branches_on_current_attempt(client, monkeypatch):
    engine = client.app.state.engine
    tid, ids, record, url, rerun = _two_round_release(client, monkeypatch)
    context = engine.external_release_context(tid, ids["ship"])
    assert context["node_statuses"][ids["test"]] == context["node_statuses"][ids["gate"]] == "succeeded"
    record["context_digest"] = context["context_digest"]
    assert client.post(url, headers=ADMIN, json=record).status_code >= 400
    assert not context["can_accept"]
    assert engine._get(tid)["status"] == "in_review"
    engine.request_rework(tid, "Recheck current writer", actor="muse", node_id=ids["test"])
    rerun()
    fresh = engine.external_release_context(tid, ids["ship"])
    assert fresh["can_accept"] and fresh["context_digest"] != record["context_digest"]
    record["context_digest"] = fresh["context_digest"]
    assert _close(client, tid, _attest(client, url, record))["task_status"] == "done"


def test_stale_branch_can_only_be_superseded(client, monkeypatch):
    engine = client.app.state.engine
    tid, ids, record, url, _ = _two_round_release(client, monkeypatch)
    record.update(context_digest=engine.external_release_context(tid, ids["ship"])["context_digest"],
                  decision="supersede")
    result = _close(client, tid, _attest(client, url, record))
    assert result["task_status"] == "cancelled" and result["node_statuses"][ids["ship"]] == "skipped"
    assert not engine.get_requirement_graph_state(tid)["root_acceptance"]["accepted"]


@pytest.mark.parametrize(("key", "field"), [
    ("test", "attempt_id"), ("test", "fence"), ("test", "commit_sha"),
    ("test", "observed_head"), ("gate", "upstream_artifacts"), ("gate", "current_delivery"),
])
def test_external_accept_rejects_missing_or_mismatched_snapshots(client, monkeypatch, key, field):
    engine = client.app.state.engine
    tid, ids, record, url, rerun = _two_round_release(client, monkeypatch)
    engine.request_rework(tid, "Retest B", actor="muse", node_id=ids["test"])
    rerun()
    assert engine.external_release_context(tid, ids["ship"])["can_accept"]
    from test_requirement_graph_engine import _corrupt_attempt_ref

    path = {
        "upstream_artifacts": "upstream_artifacts",
        "current_delivery": "current_delivery.commit_sha",
        "observed_head": "execution_session_ref.observed_head",
    }.get(field, "upstream_artifacts[0]." + field)
    value = {"fence": 1, "upstream_artifacts": [], "observed_head": None}.get(field, "d" * 40)
    _corrupt_attempt_ref(SimpleNamespace(db=engine.db), ids[key], 2, path, value)
    context = engine.external_release_context(tid, ids["ship"])
    assert not context["can_accept"] and context["accept_blocker"] == "stale_code_input"
    record["context_digest"] = context["context_digest"]
    assert client.post(url, headers=ADMIN, json=record).status_code >= 400
    assert engine._get(tid)["status"] == "in_review"


def test_approval_binding_rechecked_after_github_request(client, monkeypatch):
    engine = client.app.state.engine
    tid, ids, record, url, rerun = _two_round_release(client, monkeypatch)
    engine.request_rework(tid, "Retest current code", actor="muse", node_id=ids["test"])
    rerun()
    record["context_digest"] = engine.external_release_context(tid, ids["ship"])["context_digest"]
    event = _attest(client, url, record)
    request = engine.github._request

    def changed(method, path, **kwargs):
        if "/compare/" in path:
            from test_requirement_graph_engine import _corrupt_attempt_ref

            _corrupt_attempt_ref(SimpleNamespace(db=engine.db), ids["gate"], 2, "upstream_artifacts", [])
        return request(method, path, **kwargs)

    monkeypatch.setattr(engine.github, "_request", changed)
    with pytest.raises(EngineError, match="stale release context"):
        engine.close_external_release(tid, event, actor="muse")
    assert engine._get(tid)["status"] == "in_review"


def test_recheck_expired_human_attestation(client, monkeypatch):
    engine = client.app.state.engine
    tid, url, body, _, _ = _release_fixture(client, monkeypatch)
    event = _attest(client, url, body)
    with engine.db.transaction() as conn:
        conn.execute("UPDATE task_events SET created_at='2000-01-01T00:00:00+00:00' WHERE id=?", (event,))
    with pytest.raises(EngineError, match="expired"):
        engine.close_external_release(tid, event, actor="muse")
    assert _close(client, tid, _attest(client, url, body))["task_status"] == "done"


def test_reviewed_historical_graph_preserves_rejections_on_supersession(client, monkeypatch):
    from test_requirement_graph_engine import _prepare_rejection_limit_fixture

    engine = client.app.state.engine
    fixture = _prepare_rejection_limit_fixture(SimpleNamespace(engine=engine, db=engine.db))
    tid = fixture["tid"]
    node_id = fixture["node_ids"]["deploy"]
    _, _, record, pr, _ = _release_fixture(
        client, monkeypatch, target_environment="osaka-production",
        evidence_environment="osaka-production",
    )
    context = engine.external_release_context(tid, node_id)
    assert context["actions"] == ["deploy"] and not context["can_accept"]
    url = f"/api/admin/tasks/{tid}/requirement-graph/external-release"
    pr["head"]["ref"] = f"agent/{tid}-integration"
    record.update(node_id=node_id, context_digest=context["context_digest"], head_branch=pr["head"]["ref"])
    assert context["environment"] == "osaka-production"
    _, _, staging, staging_pr, _ = _release_fixture(
        client, monkeypatch, target_environment="staging", evidence_environment="staging",
    )
    staging_pr["head"]["ref"] = f"agent/{tid}-integration"
    staging.update(node_id=node_id, context_digest=context["context_digest"],
                   head_branch=staging_pr["head"]["ref"])
    assert client.post(url, headers=ADMIN, json=staging).status_code == 400
    assert client.post(url, headers=ADMIN, json=record).status_code >= 400
    before = engine.get_requirement_graph_state(tid)["graph"]["attempt_history"]
    result = _close(client, tid, _attest(client, url, {**record, "decision": "supersede"}))
    assert result["node_statuses"][node_id] == "skipped"
    assert result["task_status"] == result["root_status"] == "cancelled"
    assert engine.get_requirement_graph_state(tid)["graph"]["attempt_history"] == before
