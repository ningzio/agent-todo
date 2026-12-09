from __future__ import annotations

import base64
import hashlib

import pytest
from fastapi.testclient import TestClient

from server.main import create_app
from shared.models import AttachmentUpload, TaskCreate, WorkflowType

from test_mcp_and_api import call, rpc

AGENT = ("/mcp/agent", "agent-tok")


@pytest.fixture
def query_client(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        yield client
    app.state.db.close()


def query(client, tool, **args):
    return call(client, *AGENT, tool, args)


def error(client, tool, **args):
    result = rpc(client, *AGENT, "tools/call", {"name": tool, "arguments": args}).json()["result"]
    assert result["isError"] is True
    return str(result["content"])


def test_cross_task_result_and_old_decisions_are_lossless_and_read_only(query_client):
    client = query_client
    engine, db = client.app.state.engine, client.app.state.db
    source = engine.create_task(TaskCreate(
        title="Google 调研", description="跨机器可引用的完整报告",
        acceptance_criteria="完整报告与验收记录可读", workflow_type=WorkflowType.DEV_REVIEW,
    ))
    source_id = source["id"]
    engine.claim("mac", ["codex"])
    report = ("Google 主力 / 三表 / 白名单硬拦截 🐙\n" * 4000) + "报告最后一行"
    attachment = engine.upload_attachment(source_id, AttachmentUpload(
        filename="report.txt", content_base64=base64.b64encode(report.encode()).decode(),
    ))
    engine.submit_stage_result(source_id, "开发报告")
    engine.claim("mac", ["antigravity"])
    engine.submit_stage_result(source_id, report, verdict="approved")
    note = "验收通过 🧪\n" * 3500
    engine.complete_task(source_id, note)
    for i in range(65):
        db.add_event(source_id, "system", "finalized", f"later activity {i}")
    consumer = engine.create_task(TaskCreate(title="参考报告", description=f"依据见 {source_id}"))
    engine.claim("osaka", ["codex"])
    before = db.get_task(source_id), db.get_task(consumer["id"]), db.list_events(source_id, 1000), db.list_outbox()
    changes_before = db._conn.total_changes

    detail = query(client, "get_task_detail", task_id=source_id, events_limit=2)
    assert detail["task"] == {key: db.get_task(source_id)[key] for key in detail["task"]}
    assert detail["task"]["workflow_type"] == "dev_review"
    assert detail["task"]["current_stage"] == "review"
    assert detail["task"]["description"] == source["description"]
    assert detail["task"]["status"] == "done"
    assert detail["result"]["length"] == 12000
    assert detail["result"]["truncated"] is True
    assert detail["result"]["total_chars"] == len(report)
    chunks = []
    page = detail["result"]
    while True:
        assert page["sha256"] == hashlib.sha256(report.encode()).hexdigest()
        assert page["returned_chars"] == len(page["text"])
        chunks.append(page["text"])
        if page["next_offset"] is None:
            break
        page = query(client, "get_task_detail", task_id=source_id,
                     result_offset=page["next_offset"], result_length=20000, events_limit=0)["result"]
    assert "".join(chunks) == report
    assert page["truncated"] is True  # Final page is still only a slice of the full report.
    assert len(detail["events"]) == 2 and detail["events_window"]["has_older"] is True
    assert detail["events"][0]["id"] > detail["events"][1]["id"]
    assert detail["events_window"]["payloads_included"] is False
    assert all("payload" not in event for event in detail["events"])
    assert detail["acceptance"]["accepted"] is True
    accepted = detail["acceptance"]["latest_decision"]
    reviewed = detail["acceptance"]["latest_review"]
    assert accepted["event_type"] == "completed" and accepted["content_truncated"] is True
    assert accepted["content_total_chars"] == len(note)
    assert reviewed["verdict"] == "approved" and reviewed["content_truncated"] is True
    assert accepted["id"] < detail["events"][0]["id"]
    for event, full in ((accepted, note), (reviewed, "[review] " + report)):
        offset, chunks = 0, []
        while offset is not None:
            content = query(client, "get_task_event", task_id=source_id, event_id=event["id"],
                            offset=offset, length=20000)["content"]
            chunks.append(content["text"])
            offset = content["next_offset"]
        assert "".join(chunks) == full

    assert detail["attachments"] == [attachment]
    assert detail["attachment_content"]["tool"] == "get_attachment"
    assert "worker-local" in detail["attachment_content"]["scope"]
    # Reuse the existing authenticated chunk reader; no new download capability.
    data = query(client, "get_attachment", task_id=source_id, attachment_id=attachment["id"], length=3)
    assert base64.b64decode(data["content_base64"]) == report.encode()[:3]
    assert "not found" in error(client, "get_attachment", task_id=consumer["id"], attachment_id=attachment["id"])
    assert "not found" in error(client, "get_task_event", task_id=consumer["id"], event_id=accepted["id"])
    assert db._conn.total_changes == changes_before
    assert before == (db.get_task(source_id), db.get_task(consumer["id"]), db.list_events(source_id, 1000), db.list_outbox())


def test_search_title_status_and_pagination_are_literal_and_compact(query_client):
    client = query_client
    engine, db = client.app.state.engine, client.app.state.db
    older = engine.create_task(TaskCreate(title="Google 调研 A", draft=True))
    engine.create_task(TaskCreate(title="Google queued"))
    newer = engine.create_task(TaskCreate(title="google 调研 B", draft=True))
    literal = engine.create_task(TaskCreate(title=r"100%_\ title's", draft=True))
    engine.create_task(TaskCreate(title="100XX title", description="Google"))
    changes_before = db._conn.total_changes
    page = query(client, "search_tasks", keyword="GOOGLE", status="draft", limit=1)
    assert page["has_more"] is True and page["next_offset"] == 1
    assert [t["id"] for t in page["tasks"]] == [newer["id"]]
    assert "description" not in page["tasks"][0] and "result_summary" not in page["tasks"][0]
    page = query(client, "search_tasks", keyword="GOOGLE", status="draft", limit=1, offset=page["next_offset"])
    assert [t["id"] for t in page["tasks"]] == [older["id"]]
    assert page["has_more"] is False and page["next_offset"] is None
    for keyword in ("%_\\", "title's"):
        assert [t["id"] for t in query(client, "search_tasks", keyword=keyword)["tasks"]] == [literal["id"]]
    assert query(client, "search_tasks", keyword="' OR 1=1 --")["tasks"] == []
    assert len(query(client, "search_tasks")["tasks"]) == 5
    assert query(client, "search_tasks", offset=1000)["tasks"] == []
    assert db._conn.total_changes == changes_before


def test_empty_results_exact_boundary_and_unaccepted_review(query_client):
    client = query_client
    engine = client.app.state.engine
    task = engine.create_task(TaskCreate(title="empty result"))
    detail = query(client, "get_task_detail", task_id=task["id"], events_limit=0)
    assert detail["result"]["text"] is None and detail["result"]["sha256"] is None
    assert detail["events"] == [] and detail["events_window"]["has_older"] is True
    assert detail["acceptance"] == {"accepted": False, "latest_decision": None, "latest_review": None}
    engine.claim("mac", ["codex"])
    engine.submit_stage_result(task["id"], "")
    detail = query(client, "get_task_detail", task_id=task["id"], events_limit=50)
    assert detail["result"]["text"] == "" and detail["result"]["truncated"] is False
    assert detail["result"]["sha256"] == hashlib.sha256(b"").hexdigest()
    assert detail["events_window"]["has_older"] is False
    assert detail["acceptance"]["accepted"] is False  # in_review still awaits human acceptance.
    reviewed = engine.create_task(TaskCreate(title="review pending", workflow_type=WorkflowType.DEV_REVIEW))
    engine.claim("mac", ["codex"])
    engine.submit_stage_result(reviewed["id"], "development")
    engine.claim("reviewer", ["antigravity"])
    engine.submit_stage_result(reviewed["id"], "looks good", verdict="approved")
    detail = query(client, "get_task_detail", task_id=reviewed["id"], result_length=10)
    assert detail["result"]["text"] == "looks good" and detail["result"]["next_offset"] is None
    assert detail["result"]["truncated"] is False
    assert detail["acceptance"]["latest_review"]["verdict"] == "approved"
    assert detail["acceptance"]["accepted"] is False
    assert query(client, "get_task_detail", task_id=reviewed["id"], result_offset=10)["result"]["text"] == ""
    assert "exceeds text length" in error(client, "get_task_detail", task_id=reviewed["id"], result_offset=11)


@pytest.mark.parametrize("events_order", [None, "asc", "desc"])
def test_task_query_events_expose_total_and_id_cursor(query_client, events_order):
    client = query_client
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="query event pagination"))
    for i in range(120):
        db.add_event(task["id"], "system", "progress", f"event {i + 1}")

    params = {"events_order": events_order} if events_order is not None else {}
    descending = events_order != "asc"
    first = query(client, "get_task_detail", task_id=task["id"], events_limit=50, **params)
    assert first["events_total"] == 121
    assert first["has_more"] is True
    assert len(first["events"]) == 50
    assert [e["id"] for e in first["events"]] == sorted(range(72, 122), reverse=descending)
    assert first["next_cursor"] == 72
    assert first["events_window"]["order"] == ("newest_first" if descending else "oldest_first")
    offset_page = query(client, "get_task_detail", task_id=task["id"], events_limit=50,
                        events_offset=50, **params)
    db.add_event(task["id"], "system", "progress", "new event between pages")
    second = query(
        client,
        "get_task_detail",
        task_id=task["id"],
        events_limit=50,
        events_before_id=first["next_cursor"],
        events_offset=1000,
        **params,
    )
    third = query(
        client,
        "get_task_detail",
        task_id=task["id"],
        events_limit=50,
        events_cursor=second["next_cursor"],
        **params,
    )
    ids = [event["id"] for page in (first, second, third) for event in page["events"]]
    assert len(ids) == 121 and len(set(ids)) == 121
    assert sorted(ids) == list(range(1, len(ids) + 1))
    assert second["events"] == offset_page["events"]
    ordered_ids = [event["id"] for page in (first, second, third)
                   for event in (page["events"] if descending else reversed(page["events"]))]
    assert ordered_ids == list(range(121, 0, -1))
    assert third["events_total"] == 122
    assert third["has_more"] is False and third["next_cursor"] is None


@pytest.mark.parametrize("endpoint,token,default_limit", [
    ("/mcp/agent", "agent-tok", 10), ("/mcp/muse", "muse-tok", 20),
])
def test_detail_default_order_and_counts_on_empty_pages(query_client, endpoint, token, default_limit):
    client = query_client
    engine, db = client.app.state.engine, client.app.state.db
    task = engine.create_task(TaskCreate(title="ordering defaults"))
    for i in range(25):
        db.add_event(task["id"], "system", "progress", f"recent event {i}")
    before = db._conn.total_changes

    def detail(**params):
        return call(client, endpoint, token, "get_task_detail", {"task_id": task["id"], **params})

    default = detail()
    asc = detail(events_order="asc")
    assert default["events_total"] == asc["events_total"] == 26
    assert len(default["events"]) == default_limit
    assert default["events"][0]["id"] == db.last_event_id(task["id"])
    assert asc["events"] == list(reversed(default["events"]))
    assert default["next_cursor"] == asc["next_cursor"]
    for order in ("asc", "desc"):
        for params in ({"events_limit": 0}, {"events_offset": 26},
                       {"events_offset": 1000}, {"events_before_id": 1}):
            page = detail(events_order=order, **params)
            assert page["events"] == [] and page["events_total"] == 26
            assert page["events_window"]["total"] == 26
            assert page["next_cursor"] is None
            assert page["has_more"] == (params == {"events_limit": 0})
    assert db._conn.total_changes == before
    result = rpc(client, endpoint, token, "tools/call", {
        "name": "get_task_detail", "arguments": {"task_id": task["id"], "events_order": "typo"},
    }).json()["result"]
    assert result["isError"] is True


@pytest.mark.parametrize("tool,args", [
    ("get_task_detail", {"result_offset": -1}),
    ("get_task_detail", {"result_length": 0}),
    ("get_task_detail", {"events_before_id": 0}),
    ("get_task_detail", {"events_cursor": -1}),
    ("get_task_detail", {"events_offset": -1}),
    ("get_task_detail", {"events_before_id": 2, "events_cursor": 3}),
    ("get_task_detail", {"result_length": 20001}),
    ("get_task_detail", {"events_limit": -1}),
    ("get_task_detail", {"events_limit": 51}),
    ("get_task_detail", {"events_order": "typo"}),
    ("get_task_event", {"event_id": 1, "offset": -1}),
    ("get_task_event", {"event_id": 1, "length": 0}),
    ("get_task_event", {"event_id": 1, "length": 20001}),
    ("search_tasks", {"offset": -1}),
    ("search_tasks", {"limit": 0}),
    ("search_tasks", {"limit": 101}),
    ("search_tasks", {"status": "typo"}),
])
def test_query_limits_fail_explicitly(query_client, tool, args):
    tid = query_client.app.state.engine.create_task(TaskCreate(title="bounds"))["id"]
    if tool != "search_tasks":
        args = {"task_id": tid, **args}
    error(query_client, tool, **args)


def test_query_missing_task_and_event_errors_are_explicit(query_client):
    client = query_client
    for tool, args in (("get_task_detail", {}), ("get_task_event", {"event_id": 1})):
        assert "task T-999999 not found" in error(client, tool, task_id="T-999999", **args)
    tid = client.app.state.engine.create_task(TaskCreate(title="events"))["id"]
    assert "event 999999 not found" in error(client, "get_task_event", task_id=tid, event_id=999999)


def test_query_annotations_and_bearer_isolation(query_client):
    client = query_client
    tools = rpc(client, *AGENT, "tools/list").json()["result"]["tools"]
    for tool in tools:
        if tool["name"] in {"get_task_detail", "get_task_event", "search_tasks"}:
            assert tool["annotations"]["readOnlyHint"] is True
            assert tool["annotations"]["destructiveHint"] is False
            assert tool["annotations"]["idempotentHint"] is True
            assert not {"summary", "verdict", "artifacts", "note", "feedback"} & tool["inputSchema"]["properties"].keys()
            assert rpc(client, "/mcp/agent", "muse-tok", "tools/call", {
                "name": tool["name"], "arguments": {},
            }).status_code == 401
    # Orchestration writes remain unavailable on the executor endpoint.
    assert "Unknown tool" in error(client, "complete_task", task_id="T-1")
