from __future__ import annotations

import hashlib
import json

import pytest
from fastapi.testclient import TestClient

from server.auth import COOKIE_NAME
from server.main import create_app
from shared.models import TaskCreate, WorkerFinalizeRequest, WorkflowType
from shared.version import VersionInfo

MCP_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}
MUSE_TOOLS = {
    "create_task", "list_tasks", "get_task_detail", "answer_clarification", "retry_review",
    "approve_proposal", "complete_task", "request_rework", "cancel_task",
    "list_workers", "list_attachments", "get_attachment",
    "approve_design", "request_design_rework",
    "retry_stage", "approve_gate", "reject_gate", "list_workflow_presets",
}
AGENT_TOOLS = {
    "get_my_task", "report_progress", "request_clarification",
    "submit_stage_result", "propose_followup_task", "create_subtask", "upload_attachment",
    "get_attachment",
    "get_task_detail", "get_task_event", "search_tasks",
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
    if tool == "list_tasks":
        return sc["result"]  # Its legacy array now has additive sibling metadata.
    return sc.get("result", sc) if isinstance(sc, dict) and set(sc) == {"result"} else sc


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
    muse = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    agent = rpc(client, "/mcp/agent", "agent-tok", "tools/list").json()["result"]["tools"]
    assert {t["name"] for t in muse} == MUSE_TOOLS
    assert {t["name"] for t in agent} == AGENT_TOOLS


def task_list_result(client, **args):
    result = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "list_tasks", "arguments": args,
    }).json()["result"]
    assert not result.get("isError"), result
    return result


def test_muse_task_list_total_pagination_and_legacy_content(client):
    engine = client.app.state.engine
    tasks = [engine.create_task(TaskCreate(title=f"task {i}")) for i in range(65)]
    expected_ids = [t["id"] for t in reversed(tasks)]
    first_result = task_list_result(client)
    first = first_result["structuredContent"]
    assert first["total"] == 65
    assert len(first["result"]) == first["limit"] == 30
    assert first["offset"] == 0 and first["has_more"] is True
    assert first["next_offset"] == 30
    assert sum(first["by_status"].values()) == 65
    assert first["by_status"]["queued"] == 65
    # Old clients can still read structuredContent.result or the per-task blocks.
    assert [json.loads(block["text"]) for block in first_result["content"]] == first["result"]
    assert [t["id"] for t in first["result"]] == expected_ids[:30]
    assert call(client, "/mcp/muse", "muse-tok", "list_tasks", {}) == first["result"]

    second = task_list_result(client, offset=first["next_offset"])["structuredContent"]
    third = task_list_result(client, offset=second["next_offset"])["structuredContent"]
    assert second["total"] == third["total"] == 65
    assert second["next_offset"] == 60 and second["has_more"] is True
    assert third["next_offset"] is None and third["has_more"] is False
    assert [t["id"] for page in (first, second, third) for t in page["result"]] == expected_ids

    for offset in (65, 1000):
        empty = task_list_result(client, offset=offset)["structuredContent"]
        assert empty["result"] == [] and empty["total"] == 65
        assert empty["has_more"] is False and empty["next_offset"] is None
    zero = task_list_result(client, limit=0)["structuredContent"]
    assert zero["result"] == [] and zero["total"] == 65
    assert zero["by_status"] == first["by_status"]
    assert zero["has_more"] is True and zero["next_offset"] is None


def test_muse_task_list_counts_follow_all_filters_before_pagination(client):
    engine = client.app.state.engine
    parent = engine.create_task(TaskCreate(title="parent", repo="alpha", allow_subtasks=True))
    children = [engine.create_task(TaskCreate(
        title=f"child {i}", parent_id=parent["id"], repo=repo, draft=draft,
    )) for i, (repo, draft) in enumerate((("alpha", False), ("alpha", True), ("beta", True)))]
    unrelated = engine.create_task(TaskCreate(title="unrelated", repo="alpha", draft=True))
    cases = [
        ({"parent_id": parent["id"]}, children, {"draft": 2, "queued": 1}),
        ({"repo": "alpha"}, [parent, *children[:2], unrelated], {"draft": 2, "queued": 2}),
        ({"parent_id": parent["id"], "repo": "alpha"}, children[:2], {"draft": 1, "queued": 1}),
        ({"parent_id": parent["id"], "repo": "alpha", "status": "draft"}, [children[1]], {"draft": 1}),
        ({"parent_id": parent["id"], "repo": "missing"}, [], {}),
    ]
    for filters, matching, counts in cases:
        total = len(matching)
        for offset in (0, 1, 100):
            page = task_list_result(client, **filters, limit=1, offset=offset)["structuredContent"]
            assert page["total"] == total
            assert {status: count for status, count in page["by_status"].items() if count} == counts
            assert sum(page["by_status"].values()) == total
            assert len(page["result"]) == min(1, max(0, total - offset))
            assert page["has_more"] == (offset + len(page["result"]) < total)
            assert page["next_offset"] == (offset + 1 if page["has_more"] else None)
            for task in page["result"]:
                assert all(task[key] == value for key, value in filters.items())
                assert task["id"] in {t["id"] for t in matching}


def test_muse_task_list_empty_and_limit_cap(client):
    empty = task_list_result(client)["structuredContent"]
    assert empty["result"] == [] and empty["total"] == 0
    assert not any(empty["by_status"].values())
    assert empty["has_more"] is False and empty["next_offset"] is None
    engine = client.app.state.engine
    for i in range(102):
        engine.create_task(TaskCreate(title=f"task {i}"))
    capped = task_list_result(client, limit=1000)["structuredContent"]
    assert len(capped["result"]) == capped["limit"] == 100
    assert capped["total"] == 102 and capped["next_offset"] == 100
    overview = client.get("/api/ui/overview", headers={"Authorization": "Bearer adm"}).json()
    assert isinstance(overview["tasks"], list) and len(overview["tasks"]) == 102
    # The DB helper used by the dashboard retains its list return type.
    assert isinstance(client.app.state.db.list_tasks(), list)


@pytest.mark.parametrize("args", [{"limit": -1}, {"offset": -1}])
def test_muse_task_list_rejects_negative_pagination(client, args):
    result = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "list_tasks", "arguments": args,
    }).json()["result"]
    assert result["isError"] is True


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
    engine.claim("codex", ["codex"])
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
    assert detail["events"][0]["event_type"] == "stage_retried"
    assert detail["events"][0]["actor"] == actor
    assert detail["events"][0]["payload"]["review_round"] == 0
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
    accepted = call(client, "/mcp/muse", "muse-tok", "complete_task", {"task_id": tid})
    assert accepted["status"] == "done"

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
                rework = call(client, "/mcp/muse", "muse-tok", "request_design_rework", {
                    "task_id": tid, "feedback": "Increase contrast of the primary action",
                })
            else:
                bad = client.post(f"/api/ui/tasks/{tid}/design-rework", headers=admin, json={"feedback": " "})
                assert bad.status_code == 400
                rework = client.post(f"/api/ui/tasks/{tid}/design-rework", headers=admin,
                                     json={"feedback": "Increase contrast of the primary action"}).json()
            assert rework["status"] == "queued" and rework["stage"] == "design"

    if actor == "muse":
        result = call(client, "/mcp/muse", "muse-tok", "approve_design", {"task_id": tid})
    else:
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
    assert [event["actor"] for event in decisions] == [actor, actor]
    assert detail["task"]["artifacts"] == {"branch_name": f"agent/{tid}"}


def test_design_first_dashboard_creation_and_draft_review_option(client):
    admin = {"Authorization": "Bearer adm"}
    created = client.post("/api/ui/tasks", headers=admin, json={
        "title": "Draft design task", "workflow_type": "design_first", "draft": True,
    }).json()
    approved = call(client, "/mcp/muse", "muse-tok", "approve_proposal", {
        "task_id": created["id"], "include_review": True,
    })
    assert approved["stage"] == "design" and approved["include_review"] is True


def test_executor_proposal_then_muse_approves(client):
    src = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "src"})
    prop = call(client, "/mcp/agent", "agent-tok", "propose_followup_task", {
        "source_task_id": src["id"], "title": "tidy up"})
    assert prop["status"] == "draft"
    drafts = call(client, "/mcp/muse", "muse-tok", "list_tasks", {"status": "draft"})
    assert [d["id"] for d in drafts] == [prop["id"]]
    ok = call(client, "/mcp/muse", "muse-tok", "approve_proposal", {"task_id": prop["id"]})
    assert ok["status"] == "queued"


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


@pytest.mark.parametrize("events_order", [None, "asc", "desc"])
def test_dashboard_task_events_report_total_and_page_by_id_cursor(client, events_order):
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="event pagination"))
    other = engine.create_task(TaskCreate(title="unrelated events"))
    for i in range(211):
        db.add_event(task["id"], "system", "progress", f"event {i + 1}")
        if i % 5 == 0:
            db.add_event(other["id"], "system", "progress", "interleaved")

    expected_ids = [event["id"] for event in db.list_events(task["id"], 1000)]
    params = {"events_order": events_order} if events_order is not None else {}
    descending = events_order != "asc"

    auth = {"Authorization": "Bearer adm"}
    first = client.get(f"/api/ui/tasks/{task['id']}", params=params, headers=auth).json()
    assert first["events_total"] == 212
    assert len(first["events"]) == 100
    assert first["has_more"] is True
    assert first["next_cursor"] == min(event["id"] for event in first["events"])
    assert first["events_window"]["order"] == ("newest_first" if descending else "oldest_first")
    assert [e["id"] for e in first["events"]] == sorted(expected_ids[-100:], reverse=descending)

    offset_page = client.get(
        f"/api/ui/tasks/{task['id']}", params={**params, "events_offset": 100}, headers=auth
    ).json()
    # New records must not shift the exclusive ID cursor into a duplicate page.
    db.add_event(task["id"], "system", "progress", "arrived while reading")

    pages = [first]
    while pages[-1]["has_more"]:
        page = client.get(
            f"/api/ui/tasks/{task['id']}",
            params={**params, "events_before_id": pages[-1]["next_cursor"], "events_offset": 900},
            headers=auth,
        ).json()
        pages.append(page)

    ids = [event["id"] for page in pages for event in page["events"]]
    assert len(ids) == 212
    assert len(set(ids)) == 212
    assert sorted(ids) == expected_ids
    ordered_ids = [event["id"] for page in pages
                   for event in (page["events"] if descending else reversed(page["events"]))]
    assert ordered_ids == list(reversed(expected_ids))
    assert pages[-1]["events_total"] == 213
    assert pages[-1]["has_more"] is False
    assert pages[-1]["next_cursor"] is None

    assert [event["id"] for event in offset_page["events"]] == [event["id"] for event in pages[1]["events"]]
    latest = client.get(f"/api/ui/tasks/{task['id']}", params=params, headers=auth).json()
    assert latest["events_total"] == 213
    assert latest["events"][0 if descending else -1]["content"] == "arrived while reading"
    muse_page = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {
        "task_id": task["id"], "events_limit": 100, "events_cursor": first["next_cursor"],
        **params,
    })
    assert muse_page["events"] == pages[1]["events"] and muse_page["events_total"] == 213


@pytest.mark.parametrize("events_order", ["asc", "desc"])
def test_dashboard_event_page_boundaries_and_validation(client, events_order):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title="boundaries"))
    url = f"/api/ui/tasks/{task['id']}"
    auth = {"Authorization": "Bearer adm"}
    assert client.get(url).status_code == 401
    for params in ({"events_limit": -1}, {"events_limit": 101},
                   {"events_before_id": 0}, {"events_cursor": -1}, {"events_offset": -1},
                   {"events_before_id": 2, "events_cursor": 3}, {"events_order": "typo"}):
        assert client.get(url, params=params, headers=auth).status_code == 400
    zero = client.get(url, params={"events_order": events_order, "events_limit": 0}, headers=auth).json()
    assert zero["events"] == [] and zero["events_total"] == 1 and zero["has_more"] is True
    for params in ({"events_offset": 1}, {"events_offset": 1000}, {"events_before_id": 1}):
        empty = client.get(url, params={"events_order": events_order, **params}, headers=auth).json()
        assert empty["events"] == [] and empty["events_total"] == 1
        assert empty["has_more"] is False and empty["next_cursor"] is None
    one = client.get(url, params={"events_order": events_order, "events_limit": 1}, headers=auth).json()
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
    approved = call(client, "/mcp/muse", "muse-tok", "approve_gate", {
        "task_id": tid, "note": "browser check passed",
    })
    assert approved["status"] == "in_review" and approved["human_gate"] is False
    call(client, "/mcp/muse", "muse-tok", "complete_task", {"task_id": tid})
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
