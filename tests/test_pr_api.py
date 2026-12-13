from __future__ import annotations

import json
from datetime import timedelta

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from server.db import iso, now_dt
from server.main import create_app
from shared.models import TaskCreate, WorkerMergeClaimRequest, WorkerMergeResult

from test_mcp_and_api import call, rpc
from test_pr_workflow import pull


@pytest.fixture
def client(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        yield client
    app.state.db.close()


def ready(client):
    e = client.app.state.engine
    task = e.create_task(TaskCreate(title="ready", repo="agent-todo"))
    e.claim("dev", ["codex"])
    return e.submit_stage_result(task["id"], "report", {"branch_name": f"agent/{task['id']}"})


def test_dashboard_merge_retry_is_scoped_authenticated_and_preserves_history(client):
    engine = client.app.state.engine
    task = ready(client)
    tid = task["id"]
    job = engine.enqueue_merge(tid)
    owned = engine.claim_merge_job(WorkerMergeClaimRequest(
        worker_id="merger", repos=["agent-todo"], phase="precheck",
    ))
    engine.report_merge_job(job["id"], WorkerMergeResult(
        worker_id="merger", claim_token=owned["claim_token"],
        status="failed", error="git fetch failed (exit 128)",
    ))
    route = f"/api/ui/tasks/{tid}/retry-merge"
    for token in (None, "work-tok", "agent-tok", "muse-tok"):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        assert client.post(route, json={"job_id": job["id"]}, headers=headers).status_code == 401
    admin = {"Authorization": "Bearer adm"}
    other = engine.create_task(TaskCreate(title="unrelated"))
    assert client.post(f"/api/ui/tasks/{other['id']}/retry-merge",
                       json={"job_id": job["id"]}, headers=admin).status_code == 400
    assert client.post(route, json={"job_id": 9999}, headers=admin).status_code == 400
    assert client.post(route, json={"job_id": 0}, headers=admin).status_code == 422
    response = client.post(route, json={"job_id": job["id"]}, headers=admin)
    assert response.status_code == 200
    retry = response.json()
    assert retry["status"] == "pending" and retry["retry_of_id"] == job["id"]
    stored = client.app.state.db.get_task(tid)
    assert stored["status"] == "in_review" and stored["merge_job_id"] == retry["id"]
    assert client.app.state.db.get_merge_job(job["id"])["error"] == "git fetch failed (exit 128)"
    assert client.app.state.db.list_events(tid)[-1]["actor"] == "admin"
    # A stale UI retry must not create another job while the new precheck is active.
    assert client.post(route, json={"job_id": job["id"]}, headers=admin).json()["id"] == retry["id"]


def test_mcp_structured_pr_fields_visible_to_muse_and_other_agents(client):
    task = ready(client)
    tid = task["id"]
    for state in ("pending", "open", "closed", "merged"):
        if state != "pending":
            task = call(client, "/mcp/muse", "muse-tok", "set_task_pr", {
                "task_id": tid, "pr_number": 12, "pr_state": state,
            })
        expected = {key: task[key] for key in ("pr_number", "pr_url", "pr_state", "pr_base")}
        views = [
            call(client, "/mcp/muse", "muse-tok", "get_task_detail", {"task_id": tid})["task"],
            call(client, "/mcp/muse", "muse-tok", "list_tasks", {})[0],
            call(client, "/mcp/agent", "agent-tok", "get_task_detail", {"task_id": tid})["task"],
            call(client, "/mcp/agent", "agent-tok", "search_tasks", {})["tasks"][0],
            call(client, "/mcp/agent", "agent-tok", "get_my_task", {"task_id": tid}),
        ]
        assert all({key: view[key] for key in expected} == expected for view in views)
    assert call(client, "/mcp/muse", "muse-tok", "complete_task", {"task_id": tid})["status"] == "done"


@pytest.mark.parametrize("endpoint", ["/mcp/muse", "/api/ui"])
def test_complete_surfaces_gate_and_closed_state_with_actionable_error(client, endpoint):
    tid = ready(client)["id"]
    for state in ("pending", "open", "closed", "merged"):
        if state != "pending":
            client.app.state.engine.set_task_pr(tid, 12, state)
        if endpoint == "/mcp/muse":
            result = rpc(client, endpoint, "muse-tok", "tools/call", {
                "name": "complete_task", "arguments": {"task_id": tid},
            }).json()["result"]
            if state != "merged":
                assert result["isError"] is True
                error = result["structuredContent"]["error"]
                assert error["code"] == "pr_not_merged" and error["pr_state"] == state
                assert "pr_state=merged" in str(result) and "in_review" in str(result)
                if state == "closed":
                    assert "Reopen" in str(result) and "request_rework" in str(result)
            else:
                assert not result.get("isError")
        else:
            result = client.post(f"/api/ui/tasks/{tid}/complete", json={}, headers={"Authorization": "Bearer adm"})
            assert result.status_code == (200 if state == "merged" else 400)
            if state != "merged":
                assert "pr_state=merged" in result.text
                error = result.json()["error"]
                assert error["code"] == "pr_not_merged" and error["pr_state"] == state
        assert client.app.state.db.get_task(tid)["status"] == ("done" if state == "merged" else "in_review")


@pytest.mark.parametrize("status,action,body,allowed", [
    ("done", "complete", {"note": "duplicate"}, ["in_review"]),
    ("cancelled", "rework", {"feedback": "stale request"}, ["in_review", "failed"]),
])
def test_ui_transition_conflict_preserves_state_and_exposes_expected_statuses(client, status, action, body, allowed):
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="disposable conflict", notify_policy="never"))
    tid = task["id"]
    if status == "done":
        engine.claim("dev", ["codex"])
        engine.submit_stage_result(tid, "accepted report")
        engine.complete_task(tid)
    else:
        engine.cancel_task(tid)
    before, events = db.get_task(tid), db.list_events(tid, 100)
    response = client.post(f"/api/ui/tasks/{tid}/{action}", json=body,
                           headers={"Authorization": "Bearer adm"})
    assert response.status_code == 400
    data = response.json()
    assert isinstance(data["detail"], str)  # Existing REST clients keep their message.
    assert data["error"]["code"] == "state_conflict"
    assert data["error"]["current_status"] == status
    assert data["error"]["allowed_statuses"] == allowed
    assert db.get_task(tid) == before and db.list_events(tid, 100) == events


def test_pr_backfill_is_admin_or_muse_only_and_validates_reference(client):
    tid = ready(client)["id"]
    route = f"/api/ui/tasks/{tid}/pr"
    body = {"pr_number": 12, "pr_state": "merged"}
    for token in (None, "work-tok", "agent-tok"):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        assert client.post(route, json=body, headers=headers).status_code == 401
    result = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
        "name": "set_task_pr", "arguments": {"task_id": tid, **body},
    }).json()["result"]
    assert result["isError"] is True
    assert client.app.state.db.get_task(tid)["pr_state"] == "pending"
    headers = {"Authorization": "Bearer adm"}
    assert client.post(route, json={**body, "pr_number": 0}, headers=headers).status_code == 422
    assert client.post(route, json={**body, "pr_state": "done"}, headers=headers).status_code == 422
    assert client.post(route, json={**body, "pr_url": "https://github.com/another/repo/pull/12"}, headers=headers).status_code == 400
    result = client.post(route, json=body, headers=headers)
    assert result.status_code == 200
    assert result.json()["pr_state"] == "merged"
    assert client.app.state.db.list_events(tid)[-1]["actor"] == "admin"


def test_mcp_create_reserves_integration_branch_and_pr_base(client):
    result = call(client, "/mcp/muse", "muse-tok", "create_task", {
        "title": "child", "repo": "agent-todo", "integration_branch": "agent/T-100", "pr_base": "release/v2",
    })
    stored = client.app.state.db.get_task(result["id"])
    assert stored["integration_branch"] == "agent/T-100" and stored["pr_base"] == "release/v2"


def test_complete_mcp_refreshes_github_before_gate_and_persists_events(client, monkeypatch):
    original = httpx.Client
    state = pull()

    def github(req):
        return httpx.Response(200, json=[state] if req.url.path.endswith("/pulls") else state)

    monkeypatch.setattr("server.github.httpx.Client", lambda **kw: original(**kw, transport=httpx.MockTransport(github)))
    client.app.state.settings.github_token = SecretStr("test-pat")
    tid = ready(client)["id"]
    state = pull(state="closed")
    error = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "complete_task", "arguments": {"task_id": tid},
    }).json()["result"]
    assert error["isError"] is True
    detail = call(client, "/mcp/agent", "agent-tok", "get_task_detail", {"task_id": tid})
    assert detail["task"]["pr_state"] == "closed"
    assert "pr_closed" in [event["event_type"] for event in detail["events"]]
    state = pull(state="closed", merged=True)
    result = call(client, "/mcp/muse", "muse-tok", "complete_task", {"task_id": tid})
    assert result["status"] == "done" and result["pr_state"] == "merged"


def test_review_notification_exposes_structured_pr_and_merge_next_step(client):
    task = ready(client)
    body = client.app.state.db.list_outbox()[0]["body"]
    assert "PR: pending" in body and "set_task_pr" in body and "merge the PR" in body
    assert client.app.state.db.get_task(task["id"])["status"] == "in_review"


@pytest.mark.parametrize("github_available", [False, True])
def test_review_keeps_pr_email_and_dot_review_identity(client, monkeypatch, github_available):
    engine = client.app.state.engine
    engine.dot.grant("dot", "agent-todo", True)
    engine.dot.subscribe("dot", "dot", "agent-todo", "task.review_ready",
                         iso(now_dt() + timedelta(hours=1)))
    if github_available:
        original = httpx.Client
        monkeypatch.setattr("server.github.httpx.Client", lambda **kw: original(
            **kw, transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[pull()])),
        ))
        client.app.state.settings.github_token = SecretStr("test-pat")

    task = ready(client)
    expected_state = "open" if github_available else "pending"
    assert task["pr_state"] == expected_state and task["review_entry_id"]
    mail = client.app.state.db.list_outbox()
    assert len(mail) == 1
    assert (task["pr_url"] if github_available else "PR: pending") in mail[0]["body"]
    dot_events = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (task["id"],))
    assert len(dot_events) == 1 and dot_events[0]["event_name"] == "task.review_ready"
    assert json.loads(dot_events[0]["payload_json"])["data"]["review_entry_id"] == task["review_entry_id"]
    for path, token in (("/mcp/muse", "muse-tok"), ("/mcp/agent", "agent-tok")):
        detail = call(client, path, token, "get_task_detail", {"task_id": task["id"]})["task"]
        assert detail["pr_state"] == expected_state
        assert detail["review_entry_id"] == task["review_entry_id"]
