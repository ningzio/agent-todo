"""HTTP contracts for T-426's remaining orchestrator usability findings."""

from __future__ import annotations

import hashlib
import json
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from server.db import now_dt
from server.engine import EngineError
from server.main import create_app
from server.workflow_config import DEFAULT_CONFIG, WorkflowConfig
from shared.models import TaskCreate

from test_mcp_and_api import MUSE_TOOLS, WORKER, call, rpc


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings)) as client:
        yield client


def muse(client, tool, **arguments):
    return call(client, "/mcp/muse", "muse-tok", tool, arguments)


def failure(client, tool, **arguments):
    response = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": tool, "arguments": arguments,
    })
    assert response.status_code == 200
    result = response.json()["result"]
    assert result["isError"] is True
    body = result["structuredContent"]
    assert json.loads(result["content"][0]["text"]) == body
    error = body["error"]
    assert set(error) >= {"code", "message", "retryable", "fields"}
    return error


def heartbeat(client, worker_id="local", capabilities=None, **kwargs):
    response = client.post("/api/workers/heartbeat", headers=WORKER, json={
        "worker_id": worker_id, "capabilities": capabilities or ["codex"],
        "max_concurrency": 2, **kwargs,
    })
    assert response.status_code == 200


def test_pagination_reaches_old_tasks_and_keeps_legacy_array(client):
    engine = client.app.state.engine
    ids = [engine.create_task(TaskCreate(title=f"task {i}", draft=True))["id"] for i in range(107)]
    assert len(muse(client, "list_tasks")) == 30
    actual, offset = [], 0
    while True:
        page = muse(client, "list_tasks", paginated=True, limit=30, offset=offset)
        assert page["total"] == 107 and page["offset"] == offset and page["limit"] == 30
        actual.extend(t["id"] for t in page["tasks"])
        assert page["has_more"] is (page["next_offset"] is not None)
        offset = page["next_offset"]
        if offset is None:
            break
    assert actual == ids[::-1]
    assert [t["id"] for t in muse(client, "list_tasks", limit=7, offset=100)] == ids[::-1][100:]
    empty = muse(client, "list_tasks", paginated=True, offset=200)
    assert empty["tasks"] == [] and empty["total"] == 107 and empty["next_offset"] is None


def test_pagination_filters_and_explicit_nulls_precede_window(client):
    engine = client.app.state.engine
    parent = engine.create_task(TaskCreate(title="parent", repo="app", draft=True))
    child = engine.create_task(TaskCreate(title="child", repo="app", parent_id=parent["id"], draft=True))
    root = engine.create_task(TaskCreate(title="no repo", draft=True))
    for i in range(31):
        engine.create_task(TaskCreate(title=f"other {i}", repo="other", draft=True))
    page = muse(client, "list_tasks", paginated=True, status="draft", repo="app",
                parent_id=parent["id"], limit=1)
    assert page["total"] == 1 and page["tasks"][0]["id"] == child["id"]
    assert page["has_more"] is False
    page = muse(client, "list_tasks", paginated=True, repo_is_null=True, parent_is_null=True)
    assert [t["id"] for t in page["tasks"]] == [root["id"]]
    assert page["total"] == 1
    assert failure(client, "list_tasks", repo="app", repo_is_null=True)["code"] == "invalid_arguments"
    assert failure(client, "list_tasks", parent_id=parent["id"], parent_is_null=True)["code"] == "invalid_arguments"


def test_creation_receipt_previews_saved_brief_and_effective_route(client):
    description = "中🙂" * 350
    created = muse(client, "create_task", title="receipt", description=description,
                   acceptance_criteria="verify receipt", executor="codex", draft=True,
                   stage_overrides={"execute": {"required_capabilities": ["special"], "model": "test-model"}})
    assert created["description"] == description[:500]
    assert created["description_total_chars"] == len(description) and created["description_truncated"] is True
    assert created["acceptance_criteria"] == "verify receipt"
    assert created["acceptance_criteria_truncated"] is False
    assert created["required_capabilities"] == ["special"] and created["model"] == "test-model"
    assert muse(client, "get_task_detail", task_id=created["id"])["task"]["description"] == description


def test_eligibility_distinguishes_missing_capability_from_offline(client, monkeypatch):
    created = muse(client, "create_task", title="unmatched", required_capabilities=["special"])
    assert created["status"] == "queued"
    assert created["eligibility"]["state"] == "no_matching_worker"
    heartbeat(client)
    detail = muse(client, "get_task_detail", task_id=created["id"])
    eligibility = detail["eligibility"]
    assert eligibility["advisory"] is True
    assert eligibility["required_capabilities"] == ["codex", "special"]
    assert eligibility["workers"][0]["missing_capabilities"] == ["special"]
    with monkeypatch.context() as patch:
        patch.setattr("server.db.now_dt", lambda: now_dt() - timedelta(hours=1))
        heartbeat(client, "offline", ["codex", "special"])
    eligibility = muse(client, "get_task_detail", task_id=created["id"])["eligibility"]
    assert eligibility["state"] == "waiting_for_worker"
    assert eligibility["matching_worker_ids"] == ["offline"]
    assert "offline" in next(w for w in eligibility["workers"] if w["worker_id"] == "offline")["reasons"]
    heartbeat(client, "offline", ["codex", "special"])
    before = client.app.state.db.get_task(created["id"])
    events = client.app.state.db.list_events(created["id"])
    eligibility = muse(client, "get_task_detail", task_id=created["id"])["eligibility"]
    assert eligibility["state"] == "candidate_available" and eligibility["available_worker_ids"] == ["offline"]
    assert "worker_repo_allowlist" in eligibility["unknown_inputs"]
    assert client.app.state.db.get_task(created["id"]) == before
    assert client.app.state.db.list_events(created["id"]) == events
    claimed = client.app.state.engine.claim("offline", ["codex", "special"], available_executors=["codex"])
    assert claimed["id"] == created["id"]


def test_permission_aware_eligibility_and_dashboard_reason(client):
    engine = client.app.state.engine
    engine.db.auto_assignment.set_project_enabled("agent-todo", True)
    heartbeat(client, "mac-local", ["cue", "macos"], max_concurrency=2)
    created = muse(
        client,
        "create_task",
        title="Cue write permission diagnostic",
        repo="agent-todo",
        executor="cue",
        required_capabilities=["cue"],
    )

    info = created["eligibility"]
    assert info["permission_aware"] is True
    assert info["state"] == "waiting_for_worker"
    assert info["claim_reason"]["code"] == "missing_permissions"
    assert info["claim_reason"]["missing_permissions"] == ["code.write"]
    worker = next(item for item in info["workers"] if item["worker_id"] == "mac-local")
    assert "missing_permissions" in worker["reasons"]
    assert worker["missing_permissions"] == ["code.write"]

    decision = engine.auto_assign_queued()
    assert decision["refused"] == 1
    assignment = engine.db.auto_assignment.get_assignment(created["id"], "execute")
    assert assignment["decision_reason"] == "missing_permissions"

    headers = {"Authorization": "Bearer adm"}
    overview = client.get("/api/ui/overview?space_id=agenthub", headers=headers)
    assert overview.status_code == 200
    row = next(item for item in overview.json()["tasks"] if item["id"] == created["id"])
    assert row["claim_reason"]["code"] == "missing_permissions"
    assert row["eligibility"]["claim_reason"]["missing_permissions"] == ["code.write"]

    detail = client.get(f"/api/ui/tasks/{created['id']}", headers=headers)
    assert detail.status_code == 200
    assert detail.json()["eligibility"]["claim_reason"]["code"] == "missing_permissions"


def test_permission_aware_eligibility_honors_assignment_capacity(client):
    engine = client.app.state.engine
    engine.db.auto_assignment.set_project_enabled("agent-todo", True)
    heartbeat(client, "osaka-a1-01", ["codex", "linux", "server-ops"], max_concurrency=1)
    first = muse(client, "create_task", title="First reserved task", repo="agent-todo")
    second = muse(client, "create_task", title="Second reserved task", repo="agent-todo")

    decision = engine.auto_assign_queued()
    assert decision["assigned"] == 1
    assert decision["refused"] == 1

    info = engine.task_eligibility(second["id"])
    assert info["state"] == "waiting_for_worker"
    assert info["claim_reason"]["code"] == "no_capacity"
    worker = next(item for item in info["workers"] if item["worker_id"] == "osaka-a1-01")
    assert "no_capacity" in worker["reasons"]
    candidate = worker["registry_candidates"][0]
    assert candidate["reason"] == "no_capacity"

    headers = {"Authorization": "Bearer adm"}
    overview = client.get("/api/ui/overview?space_id=agenthub", headers=headers)
    assert overview.status_code == 200
    row = next(item for item in overview.json()["tasks"] if item["id"] == second["id"])
    assert row["claim_reason"]["code"] == "no_capacity"
    detail = client.get(f"/api/ui/tasks/{second['id']}", headers=headers)
    assert detail.status_code == 200
    assert detail.json()["claim_reason"]["code"] == "no_capacity"
    assert engine.db.auto_assignment.get_assignment(first["id"], "execute")["status"] == "assigned"


def test_permission_aware_eligibility_reports_missing_live_capability(client):
    engine = client.app.state.engine
    engine.db.auto_assignment.set_project_enabled("agent-todo", True)
    heartbeat(client, "osaka-a1-01", ["codex", "server-ops"], max_concurrency=2)
    created = engine.create_task(TaskCreate(
        title="Registered agent capability is missing from worker heartbeat",
        repo="agent-todo",
        stage_overrides={"execute": {"required_capabilities": ["linux"]}},
    ))

    info = engine.task_eligibility(created["id"])
    assert info["state"] == "no_matching_worker"
    assert info["claim_reason"]["code"] == "missing_capabilities"
    assert info["claim_reason"]["missing_capabilities"] == ["linux"]
    worker = next(item for item in info["workers"] if item["worker_id"] == "osaka-a1-01")
    assert worker["missing_capabilities"] == ["linux"]
    assert worker["registry_candidates"][0]["reason"] == "missing_live_capabilities"
    headers = {"Authorization": "Bearer adm"}
    overview = client.get("/api/ui/overview?space_id=agenthub", headers=headers)
    row = next(item for item in overview.json()["tasks"] if item["id"] == created["id"])
    assert row["claim_reason"]["code"] == "missing_capabilities"
    detail = client.get(f"/api/ui/tasks/{created['id']}", headers=headers)
    assert detail.json()["claim_reason"]["missing_capabilities"] == ["linux"]


def test_permission_aware_eligibility_does_not_call_unregistered_worker_permission_denied(client):
    engine = client.app.state.engine
    engine.db.auto_assignment.set_project_enabled("agent-todo", True)
    heartbeat(client, "unregistered-cue", ["cue", "macos"], max_concurrency=2)
    created = engine.create_task(TaskCreate(
        title="Cue worker without registered agent instance",
        repo="agent-todo",
        stage_executor="cue",
        required_capabilities=["cue"],
    ))

    info = engine.task_eligibility(created["id"])
    assert info["claim_reason"]["code"] == "agent_unregistered"
    worker = next(item for item in info["workers"] if item["worker_id"] == "unregistered-cue")
    assert "agent_unregistered" in worker["reasons"]
    assert "missing_permissions" not in worker["reasons"]
    assert "missing_permissions" not in info


def test_permission_aware_eligibility_reports_offline_matching_worker(client, monkeypatch):
    engine = client.app.state.engine
    engine.db.auto_assignment.set_project_enabled("agent-todo", True)
    with monkeypatch.context() as patch:
        patch.setattr("server.db.now_dt", lambda: now_dt() - timedelta(hours=1))
        heartbeat(client, "osaka-a1-01", ["codex", "linux", "server-ops"], max_concurrency=2)
    created = engine.create_task(TaskCreate(
        title="Codex worker heartbeat expired",
        repo="agent-todo",
    ))

    info = engine.task_eligibility(created["id"])
    assert info["state"] == "waiting_for_worker"
    assert info["claim_reason"]["code"] == "offline"
    worker = next(item for item in info["workers"] if item["worker_id"] == "osaka-a1-01")
    assert "offline" in worker["reasons"]
    assert worker["registry_candidates"][0]["reason"] == "offline"
    headers = {"Authorization": "Bearer adm"}
    overview = client.get("/api/ui/overview?space_id=agenthub", headers=headers)
    row = next(item for item in overview.json()["tasks"] if item["id"] == created["id"])
    assert row["claim_reason"]["code"] == "offline"
    detail = client.get(f"/api/ui/tasks/{created['id']}", headers=headers)
    assert detail.json()["claim_reason"]["code"] == "offline"


@pytest.mark.parametrize("worker_fields, reason", [
    ({"draining": True}, "draining"),
    ({"max_concurrency": 1, "running_task_ids": ["synthetic"]}, "no_capacity"),
    ({"executor_concurrency": {"codex": 1}, "running_by_executor": {"codex": 1}}, "executor_capacity"),
])
def test_eligibility_reports_transient_worker_blockers(client, worker_fields, reason):
    heartbeat(client, **worker_fields)
    created = muse(client, "create_task", title="waiting")
    info = created["eligibility"]
    assert info["state"] == "waiting_for_worker" and info["available_worker_ids"] == []
    assert reason in info["workers"][0]["reasons"]


def test_eligibility_dependencies_affinity_and_human_gate(client, tmp_path):
    engine = client.app.state.engine
    dependency = engine.create_task(TaskCreate(title="dependency", draft=True))
    task = muse(client, "create_task", title="depends", depends_on=[dependency["id"]])
    assert "dependencies_incomplete" in [r["code"] for r in task["eligibility"]["reasons"]]
    assert task["eligibility"]["state"] == "blocked"
    engine.cancel_task(task["id"])
    heartbeat(client, "home")
    heartbeat(client, "other")
    task = engine.create_task(TaskCreate(title="affinity"))
    engine.claim("home", ["codex"])
    engine.request_clarification(task["id"], "question")
    engine.answer_clarification(task["id"], "answer")
    info = muse(client, "get_task_detail", task_id=task["id"])["eligibility"]
    assert info["available_worker_ids"] == ["home"]
    assert "preferred_worker_online" in next(w for w in info["workers"] if w["worker_id"] == "other")["reasons"]
    config = tmp_path / "human-first.toml"
    config.write_text(DEFAULT_CONFIG.read_text() + '''
[[workflows.human_only.stages]]
name = "decision"
role = "human_gate"
''')
    engine.settings.workflow_config_path = str(config)
    engine.workflow_config = WorkflowConfig(str(config))
    human = muse(client, "create_task", title="human", workflow_type="human_only")
    assert human["eligibility"]["state"] == "human_gate"


def test_summary_projects_repeated_reports_and_pages_unicode(client):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title="large report"))
    engine.claim("synthetic", ["codex"])
    report = "中文🙂" * 18000
    engine.submit_stage_result(task["id"], report)
    raw_full = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "get_task_detail", "arguments": {"task_id": task["id"]},
    })
    raw_summary = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "get_task_detail", "arguments": {"task_id": task["id"], "view": "summary"},
    })
    assert raw_summary.json()["result"].get("isError") is not True
    detail = raw_summary.json()["result"]["structuredContent"]
    assert len(raw_summary.content) < len(raw_full.content) // 10
    assert not {"session_refs", "stage_history", "plan", "artifacts", "result_summary"} & detail["task"].keys()
    assert detail["task"]["stage_executor"] == "codex"
    assert all("payload" not in e and len(e["content_preview"]) <= 500 for e in detail["events"])
    text, offset = "", 0
    while True:
        result = muse(client, "get_task_detail", task_id=task["id"], view="summary",
                      result_offset=offset, result_length=20000, events_limit=0)["result"]
        assert result["sha256"] == hashlib.sha256(report.encode()).hexdigest()
        text += result["text"]
        offset = result["next_offset"]
        if offset is None:
            break
    assert text == report
    full = muse(client, "get_task_detail", task_id=task["id"])
    assert full["task"]["result_summary"] == report and "stage_history" in full["task"]
    assert failure(client, "get_task_detail", task_id=task["id"], result_length=300)["code"] == "invalid_arguments"


@pytest.mark.parametrize("text", ["", " \n\t", "\u3000"])
@pytest.mark.parametrize("action", ["answer_clarification"])
def test_blank_feedback_preserves_task_history_and_outbox(client, action, text):
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="preserve state"))
    engine.claim("synthetic", ["codex"])
    field = "answer" if action == "answer_clarification" else "feedback"
    if action == "answer_clarification":
        engine.request_clarification(task["id"], "required question")
    else:
        engine.submit_stage_result(task["id"], "result")
    before = engine.task_detail(task["id"])
    with db._lock:
        outbox = [dict(row) for row in db._conn.execute("SELECT * FROM notifications_outbox")]
    err = failure(client, action, task_id=task["id"], **{field: text})
    assert err["code"] == "invalid_arguments" and err["fields"][0]["field"] == field
    with pytest.raises(EngineError):
        getattr(engine, action)(task["id"], text)
    path = "clarify" if action == "answer_clarification" else "rework"
    response = client.post(f"/api/ui/tasks/{task['id']}/{path}",
                           headers={"Authorization": "Bearer adm"}, json={field: text})
    assert response.status_code == 400
    assert engine.task_detail(task["id"]) == before
    with db._lock:
        assert [dict(row) for row in db._conn.execute("SELECT * FROM notifications_outbox")] == outbox
    result = muse(client, action, task_id=task["id"], **{field: "可执行的反馈🙂"})
    assert result["status"] == "queued"


def test_request_rework_is_available_to_muse_and_dashboard_and_blank_feedback_preserves_state(client):
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="dashboard-only rework"))
    engine.claim("synthetic", ["codex"])
    engine.submit_stage_result(task["id"], "result")
    before = engine.task_detail(task["id"])
    with db._lock:
        outbox = [dict(row) for row in db._conn.execute("SELECT * FROM notifications_outbox")]

    invalid_muse = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "request_rework",
        "arguments": {"task_id": task["id"], "feedback": " \t"},
    }).json()["result"]
    assert invalid_muse["isError"] is True
    assert invalid_muse["structuredContent"]["error"]["code"] == "invalid_arguments"

    invalid = client.post(f"/api/ui/tasks/{task['id']}/rework",
                          headers={"Authorization": "Bearer adm"},
                          json={"feedback": " \n\t"})
    assert invalid.status_code == 400
    assert engine.task_detail(task["id"]) == before
    with db._lock:
        assert [dict(row) for row in db._conn.execute("SELECT * FROM notifications_outbox")] == outbox

    accepted = client.post(f"/api/ui/tasks/{task['id']}/rework",
                           headers={"Authorization": "Bearer adm"},
                           json={"feedback": "please address the missing evidence"})
    assert accepted.status_code == 200
    assert accepted.json()["status"] == "queued"

    graph_task = engine.create_task(TaskCreate(title="Muse rework authorization"))
    first_claim = engine.claim("synthetic", ["codex"])
    engine.submit_stage_result(first_claim["id"], "finish earlier rework")
    graph_claim = engine.claim("synthetic", ["codex"])
    assert graph_claim["id"] == graph_task["id"]
    engine.submit_stage_result(graph_task["id"], "result")
    muse_accepted = muse(client, "request_rework", task_id=graph_task["id"],
                         feedback="please add the missing evidence")
    assert muse_accepted["status"] == "queued"


@pytest.mark.parametrize("tool, arguments, code, field", [
    ("list_tasks", {"status": "typo"}, "invalid_arguments", "status"),
    ("list_tasks", {"offset": -1}, "invalid_arguments", "offset"),
    ("create_task", {"brief": "typo", "title": "x"}, "invalid_arguments", "brief"),
    ("create_task", {}, "invalid_arguments", "title"),
    ("create_task", {"title": " "}, "invalid_arguments", "title"),
    ("get_task_detail", {"task_id": "T-999999"}, "not_found", None),
    ("does_not_exist", {}, "unknown_tool", None),
])
def test_error_envelope_is_consistent_and_short(client, tool, arguments, code, field):
    err = failure(client, tool, **arguments)
    assert err["code"] == code and err["retryable"] is False
    assert "pydantic" not in json.dumps(err).lower() and "https://" not in json.dumps(err)
    if field:
        assert err["fields"][0]["field"] == field
    if field == "status":
        assert "queued" in err["fields"][0]["allowed_values"]


def test_state_conflict_error_includes_current_and_allowed_statuses(client):
    created = muse(client, "create_task", title="draft", draft=True)
    response = client.post(
        f"/api/ui/tasks/{created['id']}/complete",
        headers={"Authorization": "Bearer adm"}, json={},
    )
    assert response.status_code == 400
    error = response.json()["error"]
    assert error["code"] == "state_conflict"
    assert error["current_status"] == "draft" and error["allowed_statuses"] == ["in_review"]


def test_existing_tool_entries_retained(client):
    tools = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    assert {t["name"] for t in tools} == MUSE_TOOLS


def test_summary_validation_and_missing_result_preserve_storage(client):
    task = muse(client, "create_task", title="empty result", draft=True)
    before = client.app.state.engine.task_detail(task["id"])
    detail = muse(client, "get_task_detail", task_id=task["id"], view="summary", events_limit=100)
    assert detail["result"]["text"] is None and detail["result"]["sha256"] is None
    assert detail["result"]["next_offset"] is None
    for args in ({"result_length": 0}, {"result_length": 20001}, {"result_offset": -1},
                 {"result_offset": 1}, {"events_limit": 101}, {"events_cursor": -1},
                 {"events_offset": -1}, {"events_cursor": 1, "events_before_id": 2}):
        failure(client, "get_task_detail", task_id=task["id"], view="summary", **args)
    assert client.app.state.engine.task_detail(task["id"]) == before


def test_nested_validation_and_business_errors_use_same_envelope(client):
    error = failure(client, "create_task", title="nested typo",
                    stage_overrides={"execute": {"executro": "codex"}})
    assert error["code"] == "invalid_arguments"
    assert "stage_overrides.execute.executro" in [f["field"] for f in error["fields"]]
    error = failure(client, "create_task", title="bad workflow", workflow_type="missing")
    assert error["code"] == "invalid_request" and "unknown workflow" in error["message"]
    assert client.app.state.db.list_tasks() == []


def test_triage_schema_advertises_only_the_accepted_field_names(client):
    tools = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    schema = next(tool for tool in tools if tool["name"] == "create_task")["inputSchema"]
    triage = schema["properties"]["bug_ui_triage"]["anyOf"][0]
    if "$ref" in triage:
        triage = schema["$defs"][triage["$ref"].rsplit("/", 1)[-1]]
    assert set(triage["properties"]) == {"trivial", "user_screenshot", "code_verified"}
    assert triage["additionalProperties"] is False
    err = failure(client, "create_task", title="triage typo", bug_ui_triage={"trival": True})
    assert err["code"] == "invalid_arguments"
    assert err["fields"][0]["field"] == "bug_ui_triage.trival"
    assert client.app.state.db.list_tasks() == []
    created = muse(client, "create_task", title="triage", draft=True,
                   bug_ui_triage={"trivial": True, "user_screenshot": False, "code_verified": True})
    assert client.app.state.db.get_task(created["id"])["plan"]["triage"] == {
        "trivial": True, "user_screenshot": False, "code_verified": True,
    }


def test_sdk_argument_coercion_still_works(client):
    task = muse(client, "create_task", title="legacy coercion", draft="true",
                required_capabilities='["server-ops"]')
    assert task["status"] == "draft" and task["required_capabilities"] == ["server-ops"]
    page = muse(client, "list_tasks", paginated="true", limit="1", offset="0")
    assert page["total"] == 1


def test_summary_keeps_live_lock_progress_and_task_relationships(client):
    engine = client.app.state.engine
    parent = engine.create_task(TaskCreate(title="parent", draft=True))
    task = engine.create_task(TaskCreate(title="running child", parent_id=parent["id"]))
    engine.claim("synthetic", ["codex"])
    engine.report_progress(task["id"], "已完成接口核验")
    fields = ("locked_by_worker_id", "last_progress_at", "last_progress_message", "parent_id", "source_task_id")
    before = engine.task_detail(task["id"])
    detail = muse(client, "get_task_detail", task_id=task["id"], view="summary")
    assert {key: detail["task"][key] for key in fields} == {key: before["task"][key] for key in fields}
    assert detail["task"]["locked_by_worker_id"] == "synthetic"
    assert detail["task"]["last_progress_message"] == "已完成接口核验"
    assert detail["task"]["parent_id"] == parent["id"]
    assert engine.task_detail(task["id"]) == before

    engine.request_clarification(task["id"], "请选择方案")
    detail = muse(client, "get_task_detail", task_id=task["id"], view="summary")
    assert detail["task"]["locked_by_worker_id"] is None
    assert detail["task"]["blocking_question"] == "请选择方案"
    assert not {"session_refs", "stage_history", "plan", "artifacts"} & detail["task"].keys()
    proposal = engine.propose_followup_task(task["id"], TaskCreate(title="follow-up"))
    detail = muse(client, "get_task_detail", task_id=proposal["id"], view="summary")
    assert detail["task"]["source_task_id"] == task["id"]


@pytest.mark.parametrize("window_arguments", [
    {"events_limit": 2}, {"events_limit": 2, "events_offset": 1},
    {"events_limit": 100}, {"events_limit": 2, "events_before_id": 1}, {"events_limit": 0},
])
def test_summary_event_body_guidance_uses_available_muse_tool_and_stable_window(client, window_arguments):
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title="event preview"))
    engine.claim("synthetic", ["codex"])
    question = "需要完整正文🙂" * 200
    engine.request_clarification(task["id"], question)
    detail = muse(client, "get_task_detail", task_id=task["id"], view="summary", **window_arguments)
    window = detail["events_window"]
    tools = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    assert window["read_content_tool"] in {tool["name"] for tool in tools}
    assert window["read_content_arguments"]["view"] == "full"
    if detail["events"] and "events_offset" not in window_arguments:
        assert detail["events"][-1]["content_truncated"] is True
    engine.answer_clarification(task["id"], "使用方案 A")
    full = muse(client, window["read_content_tool"], **window["read_content_arguments"])
    assert [event["id"] for event in full["events"]] == [event["id"] for event in detail["events"]]
    if full["events"] and "events_offset" not in window_arguments:
        assert full["events"][-1]["content"] == question

    # Executor clients retain their endpoint's existing bounded event reader.
    agent_detail = call(client, "/mcp/agent", "agent-tok", "get_task_detail", {"task_id": task["id"]})
    assert agent_detail["events_window"]["read_content_tool"] == "get_task_event"


@pytest.mark.parametrize("view", ["full", "summary"])
@pytest.mark.parametrize("arguments, field", [
    ({"events_limit": -1}, "events_limit"),
    ({"events_limit": 101}, "events_limit"),
    ({"events_before_id": 0}, "events_before_id"),
    ({"events_cursor": 0}, "events_cursor"),
    ({"events_offset": -1}, "events_offset"),
    ({"events_before_id": 1, "events_cursor": 2}, "events_cursor"),
])
def test_detail_event_validation_has_consistent_fields_in_both_views(client, view, arguments, field):
    task = muse(client, "create_task", title="preserve history", draft=True)
    before = client.app.state.engine.task_detail(task["id"])
    err = failure(client, "get_task_detail", task_id=task["id"], view=view, **arguments)
    assert err["code"] == "invalid_arguments"
    assert err["fields"][0]["field"] == field
    assert client.app.state.engine.task_detail(task["id"]) == before


def test_push_diagnostics_report_configuration_and_subscription(client):
    task = muse(client, "create_task", title="Dot readonly", workflow_type="research",
                executor="dot", repo="agent-todo")
    info = task["eligibility"]
    assert info["state"] == "blocked" and info["available_worker_ids"] == []
    reasons = {r["code"] for r in info["reasons"]}
    assert {"dot_dispatch_disabled", "active_subscription_missing"} <= reasons
    assert "no_matching_worker" not in reasons
    assert client.app.state.engine.claim("pull", ["dot", "readonly", "adviser"]) is None
