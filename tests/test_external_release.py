"""Admission and externally verified graph settlement across the real MCP/API boundary."""

import base64

import pytest

from server.engine import EngineError
from server.release import release_actions
from shared.models import AttachmentUpload, TaskCreate, WorkerHeartbeatRequest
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


def _release_fixture(client, monkeypatch, *, gate=None, merge_only=False):
    engine = client.app.state.engine
    source = engine.create_task(TaskCreate(title="Verify production", repo="agent-todo"))["id"]
    insert_direct_graph_draft(client, source, [{"node_key": "smoke"}])
    state = engine.seal_requirement_graph(source, 0)
    source_node = state["graph"]["nodes"][0]["node_id"]
    worker = "osaka-a1-01"
    engine.heartbeat(WorkerHeartbeatRequest(worker_id=worker, capabilities=["codex", "server-ops"]))
    claim = engine.claim_requirement_graph_node(source, source_node, worker, executor="codex")
    args = source, source_node, claim["attempt_id"], claim["fence"], worker
    report = (f"https://github.com/ningzio/agent-todo/pull/116 head {'a' * 40} "
              f"merged {'b' * 40} deployed {'c' * 40} version 20261229.001")
    upload = engine.upload_requirement_graph_node_evidence(
        *args, AttachmentUpload(filename="release.md", content_base64=base64.b64encode(report.encode()).decode()),
    )
    engine.finish_requirement_graph_node(*args, "verified")
    title = "合并 PR" if merge_only else "合并并部署"
    tid = engine.create_task(TaskCreate(title=title, repo="agent-todo", draft=True))["id"]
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
    response = client.get(url, params={"node_id": ids["release"]}, headers=ADMIN)
    assert response.status_code == 200, response.text
    body = {
        "node_id": ids["release"], "context_digest": response.json()["context_digest"],
        "decision": "accept", "reason": "Checked production health and authorized closure",
        "pr_number": 116, "head_branch": f"agent/{tid}-integration",
        "head_sha": "a" * 40, "merge_sha": "b" * 40,
        "deployed_sha": "c" * 40, "deployment_version": "20261229.001",
        "evidence_task_id": source, "attachment_id": upload["id"], "attachment_sha256": upload["sha256"],
    }
    if merge_only:
        del body["deployment_version"], body["deployed_sha"]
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


def test_historical_blocked_deploy_can_be_superseded_with_a_different_tasks_report(client, monkeypatch):
    from types import SimpleNamespace

    from test_requirement_graph_engine import _root_graph

    engine = client.app.state.engine
    _, _, record, pr, _ = _release_fixture(client, monkeypatch)
    task, _ = _root_graph(SimpleNamespace(engine=engine, db=engine.db), nodes=[
        {"key": "gate", "kind": "approval", "execution_mode": "interactive", "required_gate": True},
        {"key": "deploy", "dependencies": ("@gate",), "permission_mode": "workspace-write"},
    ])
    tid = task["id"]
    engine.decide_requirement_graph_approval(tid, f"node:{tid}:gate", approved=False, note="changes needed")
    node_id = f"node:{tid}:deploy"
    context = engine.external_release_context(tid, node_id)
    assert context["task_status"] == "blocked" and not context["can_accept"]
    assert context["actions"] == ["deploy"]
    url = f"/api/admin/tasks/{tid}/requirement-graph/external-release"
    pr["head"]["ref"] = f"agent/{tid}-integration"
    record.update(node_id=node_id, context_digest=context["context_digest"],
                  decision="supersede", head_branch=pr["head"]["ref"])
    result = _close(client, tid, _attest(client, url, record))
    assert result["node_statuses"][node_id] == "skipped"
    assert result["root_status"] == result["task_status"] == "cancelled"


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
