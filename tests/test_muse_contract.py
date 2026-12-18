"""Muse HTTP contracts: invalid requests must not silently change task intent."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from server.main import create_app
from shared.models import TaskCreate

from test_mcp_and_api import call, rpc


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings)) as client:
        yield client


def error(client, tool, arguments):
    response = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": tool, "arguments": arguments,
    })
    assert response.status_code == 200
    result = response.json()["result"]
    assert result["isError"] is True
    return " ".join(item.get("text", "") for item in result["content"])


def muse(client, tool, arguments=None):
    return call(client, "/mcp/muse", "muse-tok", tool, arguments or {})


def stable_detail(client, task_id):
    detail = muse(client, "get_task_detail", {"task_id": task_id})
    # Diagnostics are live observations; all persisted fields/events must still
    # compare exactly when a rejected write leaves a task untouched.
    detail["eligibility"].pop("generated_at")
    return detail


def test_unknown_brief_rejected_before_creating_any_task(client):
    message = error(client, "create_task", {"title": "brief typo", "brief": "must survive"})
    assert "brief" in message and "description" in message
    assert client.app.state.db.list_tasks() == []

    created = muse(client, "create_task", {
        "title": "explicit description", "description": "中文🙂 task brief",
        "acceptance_criteria": "verify saved text", "executor": "codex", "draft": True,
    })
    detail = muse(client, "get_task_detail", {"task_id": created["id"]})["task"]
    assert detail["description"] == "中文🙂 task brief"
    assert detail["acceptance_criteria"] == "verify saved text"
    assert (detail["status"], detail["current_stage"], detail["stage_executor"]) == (
        created["status"], created["stage"], created["executor"],
    )


def test_create_task_accepts_optional_node_declarations_and_rejects_unknown_permissions(client):
    create_tool = next(
        tool for tool in rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
        if tool["name"] == "create_task"
    )

    def find_stage_schema(value):
        if isinstance(value, dict):
            properties = value.get("properties", {})
            if "pinned_agent_id" in properties:
                return value
            for child in value.values():
                found = find_stage_schema(child)
                if found is not None:
                    return found
        elif isinstance(value, list):
            for child in value:
                found = find_stage_schema(child)
                if found is not None:
                    return found
        return None

    stage_schema = find_stage_schema(create_tool["inputSchema"])
    assert stage_schema is not None
    declared_fields = {"required_permissions", "required_capabilities", "session_permissions_max"}
    assert declared_fields <= set(stage_schema["properties"])
    assert not declared_fields & set(stage_schema.get("required", []))

    legacy = muse(client, "create_task", {"title": "legacy caller", "repo": "agent-todo"})
    legacy_detail = muse(client, "get_task_detail", {"task_id": legacy["id"]})["task"]
    legacy_stage = legacy_detail["plan"]["stages"][0]
    assert legacy_stage["required_permissions"] == [
        "task.claim", "task.submit", "code.read", "code.write", "project.view",
    ]
    assert legacy_stage["session_permissions_max"] == [
        *legacy_stage["required_permissions"], "code.push",
    ]

    declared = muse(client, "create_task", {
        "title": "declared caller", "repo": "agent-todo",
        "stage_overrides": {"execute": {
            "required_permissions": ["code.read"],
            "required_capabilities": ["server-ops"],
        }},
    })
    declared_stage = muse(client, "get_task_detail", {"task_id": declared["id"]})[
        "task"]["plan"]["stages"][0]
    assert declared_stage["required_permissions"] == ["code.read"]
    assert declared_stage["session_permissions_max"] == ["code.read"]
    assert declared_stage["required_capabilities"] == ["server-ops"]

    task_count_before_invalid_request = len(client.app.state.db.list_tasks())
    message = error(client, "create_task", {
        "title": "invalid declaration", "repo": "agent-todo",
        "stage_overrides": {"execute": {"required_permissions": ["filesystem.admin"]}},
    })
    assert "unknown permission atom(s)" in message and "filesystem.admin" in message
    assert len(client.app.state.db.list_tasks()) == task_count_before_invalid_request


def test_every_muse_tool_rejects_unknown_arguments_and_advertises_it(client):
    tools = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    for tool in tools:
        assert tool["inputSchema"]["additionalProperties"] is False
        message = error(client, tool["name"], {"unexpected": "must not be ignored"})
        assert "Unknown arguments" in message and "unexpected" in message
    assert client.app.state.db.list_tasks() == []


@pytest.mark.parametrize("tool", ["cancel_task"])
def test_unknown_write_argument_cannot_change_an_existing_draft(client, tool):
    created = muse(client, "create_task", {"title": "preserve draft", "draft": True})
    before = stable_detail(client, created["id"])
    assert "unexpected" in error(client, tool, {"task_id": created["id"], "unexpected": True})
    assert stable_detail(client, created["id"]) == before


@pytest.mark.parametrize("title", ["", " \n\t"])
def test_blank_title_rejected_before_write(client, title):
    assert "title" in error(client, "create_task", {"title": title})
    assert client.app.state.db.list_tasks() == []


def test_invalid_approval_priority_preserves_draft_and_history(client):
    created = muse(client, "create_task", {"title": "keep draft", "draft": True})
    before = stable_detail(client, created["id"])
    headers = {"Authorization": "Bearer adm"}
    denied = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {
        "name": "approve_proposal", "arguments": {"task_id": created["id"], "priority": "P0"},
    }).json()["result"]
    assert denied["isError"] is True
    assert denied["structuredContent"]["error"]["code"] == "unknown_tool"
    invalid = client.post(f"/api/ui/tasks/{created['id']}/approve", headers=headers,
                          json={"priority": "P9"})
    assert invalid.status_code == 422 and "priority" in invalid.text
    assert stable_detail(client, created["id"]) == before
    approved = client.post(f"/api/ui/tasks/{created['id']}/approve", headers=headers,
                           json={"priority": "P0"})
    assert approved.status_code == 200
    body = approved.json()
    assert (body["status"], body["priority"], body["executor"]) == ("queued", "P0", "codex")


@pytest.mark.parametrize("arguments, field", [
    ({"status": "runnning"}, "status"),
    ({"status": ""}, "status"),
    ({"limit": -1}, "limit"),
    ({"limit": 0}, "limit"),
    ({"limit": 101}, "limit"),
    ({"offset": -1}, "offset"),
    ({"stage": "review"}, "stage"),
])
def test_unsupported_list_filters_and_windows_error(client, arguments, field):
    assert field in error(client, "list_tasks", arguments)


def test_list_filters_apply_before_window_and_keep_legacy_list_shape(client):
    engine = client.app.state.engine
    parent = engine.create_task(TaskCreate(title="parent", draft=True))
    expected = engine.create_task(TaskCreate(
        title="older matching child", parent_id=parent["id"], repo="app", draft=True,
    ))
    for i in range(35):
        engine.create_task(TaskCreate(title=f"newer nonmatching {i}", repo="other", draft=True))
    tasks = muse(client, "list_tasks", {
        "status": "draft", "parent_id": parent["id"], "repo": "app", "limit": 1,
    })
    assert isinstance(tasks, list) and [task["id"] for task in tasks] == [expected["id"]]
    assert len(muse(client, "list_tasks")) == 30
    assert len(muse(client, "list_tasks", {"limit": 100})) == 37
    assert muse(client, "list_tasks", {"repo": "missing"}) == []


@pytest.mark.parametrize("summary", ["", "短结果🙂", "中🙂" * 150, "中🙂" * 151])
def test_result_preview_marks_truncation_and_detail_keeps_unicode(client, summary):
    engine = client.app.state.engine
    parent = engine.create_task(TaskCreate(title="parent", draft=True))
    task = engine.create_task(TaskCreate(
        title="result preview", stage_executor="codex", parent_id=parent["id"],
    ))
    assert engine.claim("synthetic", ["codex"])["id"] == task["id"]
    engine.submit_stage_result(task["id"], summary)

    preview = muse(client, "list_tasks", {"status": "in_review"})[0]
    assert preview["result_summary"] == summary[:300]
    assert preview["result_summary_total_chars"] == len(summary)
    assert preview["result_summary_truncated"] is (len(summary) > 300)
    detail = muse(client, "get_task_detail", {"task_id": task["id"]})
    assert detail["task"]["result_summary"] == summary
    child = muse(client, "get_task_detail", {"task_id": parent["id"]})["children"][0]
    assert child["result_summary"] == preview["result_summary"]
    assert child["result_summary_total_chars"] == len(summary)
    assert child["result_summary_truncated"] == preview["result_summary_truncated"]
    completed = client.post(f"/api/ui/tasks/{task['id']}/complete", json={},
                            headers={"Authorization": "Bearer adm"})
    assert completed.status_code == 200
    assert completed.json()["result_summary_total_chars"] == len(summary)
    assert completed.json()["result_summary_truncated"] == preview["result_summary_truncated"]


def test_schema_explains_limits_and_enum_choices(client):
    tools = rpc(client, "/mcp/muse", "muse-tok", "tools/list").json()["result"]["tools"]
    tools = {tool["name"]: tool for tool in tools}
    listing = tools["list_tasks"]
    assert listing["inputSchema"]["properties"]["limit"]["minimum"] == 1
    assert listing["inputSchema"]["properties"]["limit"]["maximum"] == 100
    assert "paginated=true" in listing["description"] and "next_offset" in listing["description"]
    assert "300-character preview" in listing["description"]
    assert "approve_proposal" not in tools and "complete_task" not in tools
    schema = tools["create_task"]["inputSchema"]
    assert schema["$defs"]["Priority"]["enum"] == ["P0", "P1", "P2"]
    assert "result_offset/result_length require view=summary" in tools["get_task_detail"]["description"]
