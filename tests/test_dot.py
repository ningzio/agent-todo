"""Local Dot control-plane contract, with isolated DB and simulated delivery."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import timedelta

import httpx
import pytest
from pydantic import ValidationError

from server.config import Settings
from server.db import Database, iso, now_dt
from server.engine import EngineError
from server.main import create_app
from server.dot.dispatcher import MAX_ATTEMPTS
from server.dot.store import DotStore, init_schema as init_dot_schema
from server.dot.webhook import DotWebhookClient, WebhookError, WebhookResponse
from shared.models import AttachmentUpload, TaskCreate, WorkerFinalizeRequest, WorkerHeartbeatRequest
from shared.requirement_graph import graph_attempt_branch


@pytest.fixture
def dot_app(settings):
    s = Settings(**{**settings.model_dump(), "dot_enabled": True, "dot_mcp_token": "dot-tok"}, _env_file=None)
    app = create_app(s)
    yield app
    app.state.db.close()


@asynccontextmanager
async def connected(app):
    # Enter FastMCP lifespans in the test's own task, not an async fixture.
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as client:
            yield client


async def rpc(client, method, params=None, *, token="dot-tok", path="/mcp/dot"):
    return await client.post(path, headers={"Authorization": f"Bearer {token}",
                                           "Accept": "application/json, text/event-stream"},
                             json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}})


async def call(client, name, args=None):
    r = await rpc(client, "tools/call", {"name": name, "arguments": args or {}})
    assert r.status_code == 200, r.text
    data = r.json()
    assert "error" not in data, data
    assert not data["result"]["isError"], data
    return data["result"]["structuredContent"]


async def error(client, name, args, message):
    r = await rpc(client, "tools/call", {"name": name, "arguments": args})
    assert message in r.json()["error"]["message"], r.text
    return r.json()["error"]


def add_attachment(app, task_id: str, filename: str, data: bytes) -> dict:
    upload = AttachmentUpload(
        filename=filename,
        media_type="application/json" if filename.endswith(".json") else "text/html",
        content_base64=base64.b64encode(data).decode("ascii"),
    )
    with app.state.db.transaction():
        with app.state.engine.attachments.add_many(task_id, [upload]) as records:
            return records[0]


async def subscribe(client, name="task.assigned", project="public"):
    r = await rpc(client, "events/subscribe", {"name": name, "arguments": {"project_key": project},
                                                "delivery": {"mode": "local"}})
    assert "error" not in r.json(), r.text
    return r.json()["result"]


def signing_secret(seed: bytes) -> str:
    return "whsec_" + base64.b64encode(seed).decode("ascii")


class InProcessWebhookReceiver:
    def __init__(self, secrets):
        self.secrets = secrets
        self.requests = []
        self.fail_next_event = True
        self.next_event_status = None
        self.wrong_challenge = False

    async def __call__(self, url, body, headers):
        request = {key.lower(): value for key, value in headers.items()}
        event = json.loads(body)
        signing_input = (request["webhook-id"] + "." + request["webhook-timestamp"] + ".").encode() + body
        supplied_signatures = request["webhook-signature"].split()
        expected = []
        for secret in self.secrets:
            key = base64.b64decode(secret[6:], validate=True)
            expected.append("v1," + base64.b64encode(hmac.digest(key, signing_input, hashlib.sha256)).decode())
        assert any(hmac.compare_digest(value, candidate)
                   for value in supplied_signatures for candidate in expected)
        self.requests.append((url, event, request))
        if event.get("type") == "verification":
            challenge = "invalid" if self.wrong_challenge else event["challenge"]
            return WebhookResponse(200, json.dumps({"challenge": challenge}).encode())
        if self.next_event_status is not None:
            status = self.next_event_status
            self.next_event_status = None
            return WebhookResponse(status)
        if self.fail_next_event:
            self.fail_next_event = False
            return WebhookResponse(503)
        return WebhookResponse(204)


def task(app, **kwargs):
    return app.state.engine.create_task(TaskCreate(**{
        "title": "advice", "description": "private task body", "workflow_type": "research",
        "stage_executor": "dot", "repo": "public", **kwargs,
    }))


async def assigned(app, client, **kwargs):
    app.state.engine.grant_dot_project("public")
    await subscribe(client)
    await subscribe(client, "task.resumed")
    t = task(app, **kwargs)
    events = []

    async def deliver(sub, event):
        events.append(event)
        return True

    app.state.dot_dispatcher.deliver = deliver
    await app.state.dot_dispatcher.tick()
    assert len(events) == 1
    return t, events[0]["data"]["dispatch_id"], events


def test_dot_is_opt_in_and_requires_independent_credentials(settings):
    assert not settings.dot_enabled
    for token in ("", " ", settings.admin_token, settings.muse_mcp_token,
                  settings.agent_mcp_token, settings.worker_token, "named-tok"):
        with pytest.raises(ValidationError, match="independent credential"):
            Settings(**{**settings.model_dump(), "dot_enabled": True,
                        "dot_mcp_token": token, "agent_mcp_tokens": "named=named-tok"}, _env_file=None)
    with pytest.raises(ValidationError) as exc:
        Settings(dot_enabled=True, dot_mcp_token="synthetic-secret", admin_token="synthetic-secret", _env_file=None)
    assert "synthetic-secret" not in str(exc.value)


async def test_disabled_endpoint_and_auth_separation(settings, dot_app):
    disabled = create_app(Settings(**{**settings.model_dump(), "db_path": settings.db_path + ".disabled"}, _env_file=None))
    try:
        async with connected(disabled) as c:
            assert (await rpc(c, "initialize")).status_code == 404
            assert not any(w["node_kind"] == "push_mcp" for w in disabled.state.db.list_workers())
        async with connected(dot_app) as c:
            for token in ("", "muse-tok", "agent-tok", "adm", "work-tok"):
                assert (await rpc(c, "tools/list", token=token)).status_code == 401
            for path in ("/mcp/muse", "/mcp/agent"):
                assert (await rpc(c, "tools/list", path=path)).status_code == 401
            for path in ("/api/workers/heartbeat", "/api/ui/tasks"):
                assert (await c.post(path, headers={"Authorization": "Bearer dot-tok"}, json={})).status_code in (401, 405)
            assert (await c.get("/api/ui/overview", headers={"Authorization": "Bearer dot-tok"})).status_code == 401
            for path in ("/mcp/dot", "/mcp/dot/"):
                r = await rpc(c, "initialize", path=path)
                assert r.status_code == 200
                assert r.json()["result"]["protocolVersion"] == "2025-03-26"
                assert "events" in r.json()["result"]["capabilities"]
            grant = "/api/ui/dot/projects/public"
            assert (await c.put(grant, json={"enabled": True}, headers={"Authorization": "Bearer dot-tok"})).status_code == 401
            assert (await c.put(grant, json={"enabled": True}, headers={"Authorization": "Bearer adm"})).status_code == 200
            # Invalid webhook secrets are rejected without echoing credentials.
            r = await rpc(c, "events/subscribe", {"name": "task.assigned", "arguments": {"project_key": "public"},
                                                 "delivery": {"mode": "webhook", "url": "https://example.com", "secret": "never-echo"}})
            assert r.json()["error"]["code"] == -32602
            assert "never-echo" not in r.text
    finally:
        disabled.state.db.close()


@pytest.mark.parametrize("payload", [[], {}, {"jsonrpc": "1.0", "method": "initialize"},
    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": []},
    {"jsonrpc": "2.0", "id": {}, "method": "initialize"},
    {"jsonrpc": "2.0", "id": True, "method": "initialize"}])
async def test_invalid_rpc_rejected(dot_app, payload):
    async with connected(dot_app) as c:
        r = await c.post("/mcp/dot", headers={"Authorization": "Bearer dot-tok"}, json=payload)
        assert r.json()["error"]["code"] == -32600


async def test_tools_have_honest_annotations_and_no_write_surface(dot_app):
    async with connected(dot_app) as c:
        tools = (await rpc(c, "tools/list")).json()["result"]["tools"]
        by_name = {t["name"]: t for t in tools}
        assert set(by_name) == {"create_task", "get_task_detail", "get_task_event", "list_attachments", "get_attachment", "search_tasks", "get_review_context",
                                "list_assigned_tasks", "fetch_assigned_task", "report_progress",
                                "request_clarification", "submit_stage_result"}
        for name, tool in by_name.items():
            assert tool["annotations"]["readOnlyHint"] == (name in {
                "get_task_detail", "get_task_event", "list_attachments", "get_attachment", "search_tasks", "get_review_context"})
        assert not by_name["create_task"]["annotations"]["readOnlyHint"]
        assert by_name["create_task"]["annotations"]["idempotentHint"]
        assert by_name["list_assigned_tasks"]["annotations"]["idempotentHint"]
        forbidden = await rpc(c, "tools/call", {
            "name": "decide_requirement_graph_approval",
            "arguments": {"task_id": "T-714", "node_id": "node:T-714:approval",
                          "decision": "approved"},
        })
        assert forbidden.json()["error"]["code"] == -32003
        delegated_acceptance = await rpc(c, "tools/call", {
            "name": "delegated_acceptance",
            "arguments": {"task_id": "T-715", "decision": "accept"},
        })
        assert delegated_acceptance.json()["error"]["code"] == -32003
        delegated_context = await rpc(c, "tools/call", {
            "name": "get_delegated_acceptance_context",
            "arguments": {"task_ids": ["T-715"]},
        })
        assert delegated_context.json()["error"]["code"] == -32003
        for name in ("workspace_apply_patch", "workspace_run_check", "create_subtask",
                     "complete_task", "propose_followup_task", "upload_attachment"):
            assert (await error(c, name, {}, "forbidden"))["code"] == -32003
        for field in ("branch_name", "commit_sha", "output_files", "artifacts", "attachments", "worker_id", "principal_id"):
            await error(c, "submit_stage_result", {"task_id": "T-1", "attempt_id": "a", "summary": "x", field: "bad"}, "Invalid params")
        await error(c, "submit_stage_result", {"task_id": "T-1", "summary": "x"}, "Invalid params")


async def test_dot_reads_authorized_attachments_in_bounded_chunks(dot_app):
    engine = dot_app.state.engine
    engine.grant_dot_project("agent-todo")
    html_task = task(dot_app, repo="agent-todo", title="Synthetic T-494 design fixture")
    # Keep this fixture independent of production credentials and the live Hub;
    # it exercises the same registered-metadata and on-disk upload contract.
    html = (b"<!doctype html><meta charset=utf-8><title>Signal design fixture</title>\n" * 6000)[:400857]
    html_record = add_attachment(dot_app, html_task["id"], "mandu-signal-design.html", html)
    verification = json.dumps({"views": 58, "viewport_widths": [1440, 1024, 768, 390]}, separators=(",", ":")).encode()
    json_record = add_attachment(dot_app, html_task["id"], "verification.json", verification)

    async with connected(dot_app) as c:
        detail = await call(c, "get_task_detail", {"task_id": html_task["id"]})
        listed = await call(c, "list_attachments", {"task_id": html_task["id"]})
        assert {item["id"] for item in listed} == {item["id"] for item in detail["attachments"]}
        metadata = {item["id"]: item for item in detail["attachments"]}
        assert metadata[html_record["id"]]["sha256"] == hashlib.sha256(html).hexdigest()
        assert metadata[json_record["id"]]["name"] == "verification.json"
        assert set(metadata[html_record["id"]]) == {
            "id", "task_id", "name", "media_type", "size_bytes", "sha256", "created_at",
        }
        assert detail["attachment_content"]["max_chunk_bytes"] == 1024 * 1024

        offset, chunks = 0, []
        while True:
            result = await call(c, "get_attachment", {
                "task_id": html_task["id"], "attachment_id": html_record["id"],
                "offset": offset, "length": 65536,
            })
            assert result["offset"] == offset
            assert result["sha256"] == html_record["sha256"]
            assert "path" not in result and "url" not in result
            chunks.append(base64.b64decode(result["content_base64"], validate=True))
            offset = result["next_offset"]
            if offset is None:
                break
        restored = b"".join(chunks)
        assert restored == html
        assert hashlib.sha256(restored).hexdigest() == html_record["sha256"]

        json_chunk = await call(c, "get_attachment", {
            "task_id": html_task["id"], "attachment_id": json_record["id"],
        })
        assert base64.b64decode(json_chunk["content_base64"], validate=True) == verification
        assert json_chunk["next_offset"] is None

        # The 1 MiB maximum is accepted; an offset at/past EOF follows the
        # existing engine contract and returns an empty terminal chunk.
        max_chunk = await call(c, "get_attachment", {
            "task_id": html_task["id"], "attachment_id": html_record["id"], "length": 1024 * 1024,
        })
        assert base64.b64decode(max_chunk["content_base64"], validate=True) == html
        for eof_offset in (len(html), len(html) + 1):
            end = await call(c, "get_attachment", {
                "task_id": html_task["id"], "attachment_id": html_record["id"],
                "offset": eof_offset, "length": 1,
            })
            assert end["content_base64"] == "" and end["next_offset"] is None
        for args in (
            {"task_id": html_task["id"], "attachment_id": html_record["id"], "offset": -1},
            {"task_id": html_task["id"], "attachment_id": html_record["id"], "length": 0},
            {"task_id": html_task["id"], "attachment_id": html_record["id"], "length": 1024 * 1024 + 1},
        ):
            await error(c, "get_attachment", args, "Invalid params")


async def test_dot_attachment_reads_enforce_project_and_task_binding(dot_app):
    engine = dot_app.state.engine
    engine.grant_dot_project("agent-todo")
    engine.grant_dot_project("rss-pipeline")
    allowed = task(dot_app, repo="agent-todo", title="allowed")
    other_allowed = task(dot_app, repo="rss-pipeline", title="other allowed")
    private = task(dot_app, repo="private-project", title="private")
    record = add_attachment(dot_app, allowed["id"], "private.html", b"same-task-only")
    private_record = add_attachment(dot_app, private["id"], "private.html", b"not-for-dot")

    async with connected(dot_app) as c:
        await error(c, "get_attachment", {"task_id": private["id"], "attachment_id": private_record["id"]}, "not_found")
        await error(c, "get_task_detail", {"task_id": private["id"]}, "not_found")
        await error(c, "get_attachment", {"task_id": other_allowed["id"], "attachment_id": record["id"]}, "attachment not found")
        engine.grant_dot_project("agent-todo", False)
        await error(c, "get_attachment", {"task_id": allowed["id"], "attachment_id": record["id"]}, "not_found")


async def test_dot_create_task_authorized_audited_deduplicated_and_bounded(dot_app):
    engine = dot_app.state.engine
    engine.grant_dot_project("agent-todo")
    args = {"title": "Review Dot task creation", "description": "Check the complete task contract.",
            "project_key": "agent-todo"}
    async with connected(dot_app) as c:
        created = await call(c, "create_task", args)
        assert created["status"] == "queued"
        assert created["priority"] == "P2"
        assert created["repo"] == "agent-todo"
        assert created["created_by"] == "dot"
        assert created["idempotent_replay"] is False

        task = engine.db.get_task(created["id"])
        assert task["created_by"] == "dot"
        assert engine.db.list_events(created["id"])[0]["actor"] == "dot"
        assert engine.task_detail(created["id"])["task"]["created_by"] == "dot"
        assert (await call(c, "get_task_detail", {"task_id": created["id"]}))["task"]["created_by"] == "dot"
        panel_detail = await c.get(f"/api/ui/tasks/{created['id']}", headers={"Authorization": "Bearer adm"})
        assert panel_detail.status_code == 200
        assert panel_detail.json()["task"]["created_by"] == "dot"

        replay = await call(c, "create_task", {**args, "title": f"  {args['title']}  ",
                                                  "description": f"\n{args['description']}  "})
        assert replay["id"] == created["id"]
        assert replay["status"] == created["status"]
        assert replay["idempotent_replay"] is True
        assert len(dot_app.state.db.list_tasks()) == 1

        await error(c, "create_task", {**args, "priority": "P0"}, "P0 is not available")
        await error(c, "create_task", {**args, "title": "Try routing Dot to a write stage", "executor": "dot"}, "readonly adviser")


async def test_dot_create_task_rejects_ungranted_projects_and_empty_briefs(dot_app):
    async with connected(dot_app) as c:
        base = {"title": "Create a task", "description": "A useful task brief."}
        await error(c, "create_task", {**base, "repo": "private-project"}, "only in agent-todo and rss-pipeline")
        await error(c, "create_task", {**base, "repo": "agent-todo"}, "not authorized")
        assert dot_app.state.db.list_tasks() == []
        dot_app.state.engine.grant_dot_project("rss-pipeline")
        await error(c, "create_task", {**base, "repo": "rss-pipeline", "description": " \n\t "}, "description must not be blank")
        assert dot_app.state.db.list_tasks() == []
        valid = await call(c, "create_task", {**base, "repo": "rss-pipeline"})
        assert valid["repo"] == "rss-pipeline" and valid["created_by"] == "dot"


async def test_project_default_deny_sql_filter_and_pure_reads(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    allowed = [task(dot_app, title=f"literal %_ {i}") for i in range(3)]
    private = task(dot_app, repo="secret", title="private %_")
    none = task(dot_app, repo=None)
    async with connected(dot_app) as c:
        assert (await call(c, "search_tasks"))["tasks"] == []
        e1 = await error(c, "get_task_detail", {"task_id": private["id"]}, "not_found")
        e2 = await error(c, "get_task_detail", {"task_id": "T-999999"}, "not_found")
        assert e1 == e2
        r = await rpc(c, "events/subscribe", {"name": "task.assigned", "arguments": {"project_key": "public"}, "delivery": {"mode": "local"}})
        assert r.json()["error"]["message"] == "not_found"
        engine.grant_dot_project("public")
        before = db.get_task(allowed[0]["id"])
        page = await call(c, "search_tasks", {"keyword": "%_", "limit": 2})
        assert [t["id"] for t in page["tasks"]] == [t["id"] for t in reversed(allowed[1:])]
        assert page["next_offset"] == 2
        assert len((await call(c, "search_tasks", {"keyword": "%_", "limit": 2, "offset": 2}))["tasks"]) == 1
        detail = await call(c, "get_task_detail", {"task_id": allowed[0]["id"]})
        await call(c, "get_task_event", {"task_id": allowed[0]["id"], "event_id": detail["events"][0]["id"]})
        assert db.get_task(allowed[0]["id"]) == before
        await error(c, "get_task_detail", {"task_id": none["id"]}, "not_found")
        engine.grant_dot_project("_none")
        assert (await call(c, "get_task_detail", {"task_id": none["id"]}))["task"]["repo"] is None
        engine.dot.grant("other-principal", "secret", True)
        await error(c, "get_task_detail", {"task_id": private["id"]}, "not_found")


@pytest.fixture
def assignment_webhook(dot_app):
    engine = dot_app.state.engine
    engine.grant_dot_project("agent-todo")
    key = signing_secret(bytes(range(32)))
    receiver = InProcessWebhookReceiver([key])
    receiver.fail_next_event = False
    dot_app.state.dot_webhook_client.transport = receiver
    engine.dot.subscribe(
        "dot", "dot", "agent-todo", "task.assigned", iso(now_dt() + timedelta(hours=1)),
        delivery_mode="webhook", callback_url="https://receiver.example.test/assigned", signing_secret=key,
    )
    return receiver


def _assign_graph_review(engine, *, after_writer=False):
    tid = engine.create_task(TaskCreate(title="Dot review", repo="agent-todo", draft=True))["id"]
    engine.create_requirement_graph_draft(tid)
    read = ["task.claim", "task.submit", "project.view"]
    nodes = []
    if after_writer:
        worker = "osaka-a1-01"
        engine.heartbeat(WorkerHeartbeatRequest(
            worker_id=worker, name=worker, capabilities=["codex", "linux", "server-ops"],
        ))
        nodes.append(dict(
            node_key="write_marker", permission_mode="workspace-write", require_code_delivery=True,
            required_permissions=[*read, "code.read", "code.write"], required_capabilities=["server-ops"],
        ))
    nodes.append(dict(
        node_key="dot_review", depends_on=["write_marker"] if after_writer else [], require_verdict=True,
        required_permissions=read, required_capabilities=["dot"], legacy_stage_config={"default_executor": "dot"},
        workspace_policy="none", code_input="none",
    ))
    engine.edit_requirement_graph_draft(tid, 0, nodes)
    engine.approve_proposal(tid)
    engine.seal_requirement_graph(tid, 1)
    if after_writer:
        writer = engine.claim_next_requirement_graph_node(worker, available_executors=["codex"])
        args = (tid, writer["node_id"], writer["attempt_id"])
        engine.finish_requirement_graph_node(
            *args, writer["fence"], worker, "Published marker",
            session_ref={"published_branch": graph_attempt_branch(*args), "commit_sha": "a" * 40},
        )
    assert engine.db.get_task(tid)["status"] == ("running" if after_writer else "queued")
    assert engine.prepare_dot_dispatches() == 1
    row, = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (tid,))
    return row


@pytest.mark.parametrize("recover", [False, True], ids=["running-root", "assigned-skipped"])
async def test_graph_assignment_webhook_after_writer(dot_app, assignment_webhook, recover):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    row = _assign_graph_review(engine, after_writer=True)
    tid, did = row["task_id"], row["dispatch_id"]
    before = engine.get_requirement_graph_state(tid)["graph"]
    assert before["deliverables"][0]["code_delivery"]["commit_sha"] == "a" * 40
    if recover:
        # The old queued-only check skipped the callback before any HTTP attempt.
        dispatcher._skip(row, "subscription_or_event_stale")
        assert engine.dot.dispatch(did)["status"] == "assigned"
        restarted = create_app(dot_app.state.settings)
        restarted.state.dot_webhook_client.transport = assignment_webhook
        try:
            assert await restarted.state.dot_dispatcher.tick() == 1
        finally:
            restarted.state.db.close()
    else:
        assert await dispatcher.tick() == 1
    assert await dispatcher.tick() == 0
    (_, event, headers), = assignment_webhook.requests
    assert headers["webhook-id"] == event["eventId"] == row["event_id"]
    dispatch, = engine.dot.rows("SELECT * FROM dot_dispatches WHERE task_id=?", (tid,))
    assert event["data"]["dispatch_id"] == dispatch["dispatch_id"] == did
    assert event["data"]["node_id"] == dispatch["node_id"] and dispatch["status"] == "wake_accepted"
    delivered, = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (tid,))
    assert delivered["id"] == row["id"] and delivered["status"] == "accepted"
    assert delivered["attempt_count"] == 1 and delivered["last_error"] is None
    assert engine.get_requirement_graph_state(tid)["graph"] == before
    first = engine.claim_for_push_node(tid, did, "dot")
    replay = engine.claim_for_push_node(tid, did, "dot")
    assert not first["idempotent_replay"] and replay["idempotent_replay"]
    assert first["graph_attempt_id"] == replay["graph_attempt_id"]
    assert len(engine.get_requirement_graph_state(tid)["graph"]["attempt_history"]) == 2
    with pytest.raises(EngineError):
        engine.accept_requirement_graph(tid, actor="admin")


async def test_dot_mcp_graph_fetch_and_replay_preserve_sealed_rework_contract(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    engine.grant_dot_project("agent-todo")
    task = engine.create_task(TaskCreate(
        title="Sealed Dot review fixture", repo="agent-todo", draft=True,
    ))
    tid = task["id"]
    engine.create_requirement_graph_draft(tid)
    readonly_permissions = ["task.claim", "task.submit", "project.view"]
    engine.edit_requirement_graph_draft(tid, 0, [{
        "node_key": "dot_review",
        "instruction": "Inspect the sealed review input and report only this Node.",
        "acceptance": "Identify the required review findings and cite the supplied delivery.",
        "kind": "agent",
        "execution_mode": "auto",
        "permission_mode": "readonly",
        "workspace_policy": "none",
        "code_input": "none",
        "required_permissions": readonly_permissions,
        "session_permissions_max": readonly_permissions,
        "required_capabilities": ["dot"],
        "required_gate": True,
        "require_verdict": True,
        "on_reject": "dot_review",
        "max_reject_rounds": 1,
        "legacy_stage_config": {"default_executor": "dot"},
    }])
    engine.approve_proposal(tid)
    engine.seal_requirement_graph(tid, 1)

    async with connected(dot_app) as client:
        assigned = (await call(client, "list_assigned_tasks"))["tasks"]
        assert len(assigned) == 1 and assigned[0]["task_id"] == tid
        old_dispatch_id = assigned[0]["dispatch_id"]
        first = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": old_dispatch_id,
        })
        assert first["node"]["instruction"].startswith("Inspect the sealed review input")
        assert first["node"]["acceptance"].startswith("Identify the required review findings")
        assert first["rework_feedback"] is None
        assert first["input_digest"] and first["graph_contract"]["input_digest"] == first["input_digest"]
        assert first["permission_mode"] == "readonly"
        assert not {"attachments", "stage_history", "merge_job", "pr_url", "artifacts"} & set(first)

        # Seed one already-owned Node artifact to verify the ref contract. Dot's
        # public MCP surface remains submit-only and does not gain an upload tool.
        node_id = first["graph_node_id"]
        artifact_id = "sealed-dot-review-artifact"
        artifact_sha = "ab" * 32
        created_at = iso(now_dt())
        with db.transaction() as conn:
            conn.execute(
                "INSERT INTO artifacts(artifact_id,task_id,requirement_id,node_id,attempt_id,"
                "name,media_type,size_bytes,sha256,uri,legacy,created_at) "
                "VALUES (?,?,?,?,?,'review-source.md','text/markdown',12,?,'/fixture',0,?)",
                (artifact_id, tid, first["graph_contract"]["requirement"]["requirement_id"],
                 node_id, first["graph_attempt_id"], artifact_sha, created_at),
            )
        rejected = await call(client, "submit_stage_result", {
            "task_id": tid,
            "attempt_id": old_dispatch_id,
            "summary": "The review needs one more concrete example.",
            "verdict": "changes_requested",
        })
        assert rejected["node_status"] == "ready"

        await error(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": old_dispatch_id,
        }, "stale_dispatch")
        assigned_again = (await call(client, "list_assigned_tasks"))["tasks"]
        assert len(assigned_again) == 1 and assigned_again[0]["task_id"] == tid
        new_dispatch_id = assigned_again[0]["dispatch_id"]
        assert new_dispatch_id != old_dispatch_id
        retried = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": new_dispatch_id,
        })
        replay = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": new_dispatch_id,
        })

    feedback = retried["node"]["rework_feedback"]
    assert feedback["source"] == "on_reject"
    assert feedback["reason"] == "The review needs one more concrete example."
    assert feedback["previous_attempt_id"] == first["graph_attempt_id"]
    assert feedback["previous_attempt_resolution"] == "verified"
    assert feedback["rework_trigger_status"] == "verified_triggered"
    assert feedback["rejected_artifacts"] == [{
        "id": artifact_id, "sha256": artifact_sha, "name": "review-source.md",
        "node_id": node_id, "attempt_id": first["graph_attempt_id"],
    }]
    assert retried["input_digest"] != first["input_digest"]
    assert retried["rework_feedback"] == feedback
    sealed_view = engine.get_my_requirement_graph_node(
        tid, retried["graph_node_id"], retried["graph_attempt_id"],
        retried["graph_fence"], "dot", actor="executor:dot", allow_push_node=True,
    )
    assert retried["node"] == sealed_view["node"]
    assert retried["input_digest"] == sealed_view["attempt"]["input_digest"]
    assert retried["upstream_artifacts"] == sealed_view["upstream_artifacts"]
    assert retried["node"]["instruction"].startswith("Inspect the sealed review input")
    assert retried["node"]["acceptance"].startswith("Identify the required review findings")
    assert replay["idempotent_replay"] is True
    assert replay["graph_attempt_id"] == retried["graph_attempt_id"]
    assert replay["graph_fence"] == retried["graph_fence"]
    assert replay["node"] == retried["node"]
    assert replay["rework_feedback"] == retried["rework_feedback"]
    assert replay["input_digest"] == retried["input_digest"]
    assert replay["upstream_artifacts"] == retried["upstream_artifacts"]


async def test_dot_mcp_cross_node_rework_fetch_and_replay_preserve_target_refs(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    engine.grant_dot_project("agent-todo")
    task = engine.create_task(TaskCreate(
        title="Cross-node Dot rework fixture", repo="agent-todo", draft=True,
    ))
    tid = task["id"]
    engine.create_requirement_graph_draft(tid)
    readonly_permissions = ["task.claim", "task.submit", "project.view"]
    engine.edit_requirement_graph_draft(tid, 0, [
        {
            "node_key": "dot_design",
            "instruction": "Produce the initial design evidence for this Node.",
            "acceptance": "Give the downstream approval enough detail to decide whether this design is complete.",
            "kind": "agent",
            "execution_mode": "auto",
            "permission_mode": "readonly",
            "workspace_policy": "none",
            "code_input": "none",
            "required_permissions": readonly_permissions,
            "session_permissions_max": readonly_permissions,
            "required_capabilities": ["dot"],
            "legacy_stage_config": {"default_executor": "dot"},
        },
        {
            "node_key": "human_approval",
            "instruction": "Review the Dot design delivery.",
            "acceptance": "Approve the delivery or provide rework feedback.",
            "kind": "approval",
            "execution_mode": "interactive",
            "permission_mode": "readonly",
            "workspace_policy": "none",
            "code_input": "none",
            "required_gate": True,
            "require_verdict": True,
            "depends_on": ["dot_design"],
            "on_reject": "dot_design",
            "max_reject_rounds": 1,
        },
    ])
    engine.approve_proposal(tid)
    engine.seal_requirement_graph(tid, 1)

    async with connected(dot_app) as client:
        assigned = (await call(client, "list_assigned_tasks"))["tasks"]
        assert len(assigned) == 1 and assigned[0]["task_id"] == tid
        first_dispatch_id = assigned[0]["dispatch_id"]
        first = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": first_dispatch_id,
        })
        assert first["stage"] == "dot_design"
        target_node_id = first["graph_node_id"]

        artifact_id = "cross-node-dot-design-artifact"
        artifact_sha = "cd" * 32
        with db.transaction() as conn:
            conn.execute(
                "INSERT INTO artifacts(artifact_id,task_id,requirement_id,node_id,attempt_id,"
                "name,media_type,size_bytes,sha256,uri,legacy,created_at) "
                "VALUES (?,?,?,?,?,'dot-design.md','text/markdown',8,?,'/fixture',0,?)",
                (artifact_id, tid, first["graph_contract"]["requirement"]["requirement_id"],
                 target_node_id, first["graph_attempt_id"], artifact_sha, iso(now_dt())),
            )
        submitted = await call(client, "submit_stage_result", {
            "task_id": tid, "attempt_id": first_dispatch_id,
            "summary": "Initial Dot design submitted.\nAgentTodo acceptance: satisfied",
        })
        assert submitted["node_status"] == "succeeded", submitted

        state = engine.get_requirement_graph_state(tid)
        approval = next(node for node in state["graph"]["nodes"]
                        if node["node_key"] == "human_approval")
        approval_node_id = approval["node_id"]
        approval_context = state["approval_contexts"][approval_node_id]
        authorization_at = iso(now_dt())
        decision = engine.decide_requirement_graph_approval(
            tid, approval_node_id, approved=False,
            actor="muse",
            note="Add the missing responsive state before approval.",
            authorized_by="Ning",
            authorization_quote="Please revise the design before approval.",
            authorization_at=authorization_at,
            authorization_id="T-714-dot-cross-node-rework-once",
            expected_context_digest=approval_context["context_digest"],
        )
        assert decision["verdict"] == "changes_requested"

        await error(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": first_dispatch_id,
        }, "stale_dispatch")
        reassigned = (await call(client, "list_assigned_tasks"))["tasks"]
        assert len(reassigned) == 1 and reassigned[0]["task_id"] == tid
        retry_dispatch_id = reassigned[0]["dispatch_id"]
        retried = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": retry_dispatch_id,
        })
        replay = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": retry_dispatch_id,
        })

    feedback = retried["rework_feedback"]
    assert feedback["source"] == "on_reject"
    assert feedback["reason"] == "Add the missing responsive state before approval."
    assert feedback["review_node_id"] == approval_node_id
    assert feedback["previous_attempt_id"] == first["graph_attempt_id"]
    assert feedback["previous_fence"] == first["graph_fence"]
    assert feedback["rework_trigger_status"] == "verified_triggered"
    assert feedback["rejected_artifacts"] == [{
        "id": artifact_id, "sha256": artifact_sha, "name": "dot-design.md",
        "node_id": target_node_id, "attempt_id": first["graph_attempt_id"],
    }]
    assert retried["input_digest"] != first["input_digest"]
    rejection = db.query_one(
        "SELECT actor,event_type,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_approval_rejected'", (tid,),
    )
    payload = json.loads(rejection["payload_json"])
    assert rejection["actor"] == "muse"
    assert payload["delegated"] is True
    assert payload["authorization_id"] == "T-714-dot-cross-node-rework-once"
    assert payload["context_digest"] == approval_context["context_digest"]
    assert payload["on_reject"] == target_node_id
    sealed_view = engine.get_my_requirement_graph_node(
        tid, retried["graph_node_id"], retried["graph_attempt_id"],
        retried["graph_fence"], "dot", actor="executor:dot", allow_push_node=True,
    )
    assert retried["node"] == sealed_view["node"]
    assert retried["input_digest"] == sealed_view["attempt"]["input_digest"]
    assert replay["idempotent_replay"] is True
    assert replay["rework_feedback"] == feedback
    assert replay["input_digest"] == retried["input_digest"]
    assert replay["node"] == retried["node"]


async def test_dot_mcp_fetch_and_replay_include_delegated_approval_conditions(dot_app):
    engine = dot_app.state.engine
    engine.grant_dot_project("agent-todo")
    task = engine.create_task(TaskCreate(
        title="Dot receives delegated approval condition", repo="agent-todo", draft=True,
    ))
    tid = task["id"]
    engine.create_requirement_graph_draft(tid)
    readonly_permissions = ["task.claim", "task.submit", "project.view"]
    engine.edit_requirement_graph_draft(tid, 0, [
        {
            "node_key": "dot_design",
            "instruction": "Produce the design delivery for this Node.",
            "acceptance": "Submit the first design delivery.",
            "kind": "agent",
            "execution_mode": "auto",
            "permission_mode": "readonly",
            "workspace_policy": "none",
            "code_input": "none",
            "required_permissions": readonly_permissions,
            "session_permissions_max": readonly_permissions,
            "required_capabilities": ["dot"],
            "legacy_stage_config": {"default_executor": "dot"},
        },
        {
            "node_key": "human_approval",
            "instruction": "Review the Dot design delivery.",
            "acceptance": "Approve the delivery or provide rework feedback.",
            "kind": "approval",
            "execution_mode": "interactive",
            "permission_mode": "readonly",
            "workspace_policy": "none",
            "code_input": "none",
            "required_gate": True,
            "require_verdict": True,
            "depends_on": ["dot_design"],
            "on_reject": "dot_design",
            "max_reject_rounds": 1,
        },
        {
            "node_key": "dot_followup",
            "instruction": "Continue from the approved design and preserve its conditions.",
            "acceptance": "Report how the approval condition was applied.",
            "kind": "agent",
            "execution_mode": "auto",
            "permission_mode": "readonly",
            "workspace_policy": "none",
            "code_input": "none",
            "required_permissions": readonly_permissions,
            "session_permissions_max": readonly_permissions,
            "required_capabilities": ["dot"],
            "depends_on": ["human_approval"],
            "legacy_stage_config": {"default_executor": "dot"},
        },
    ])
    engine.approve_proposal(tid)
    engine.seal_requirement_graph(tid, 1)

    note = "六视图统一加本地今天，通知不例外"
    authorization_at = iso(now_dt())
    async with connected(dot_app) as client:
        assigned = (await call(client, "list_assigned_tasks"))["tasks"]
        assert len(assigned) == 1 and assigned[0]["task_id"] == tid
        first = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": assigned[0]["dispatch_id"],
        })
        submitted = await call(client, "submit_stage_result", {
            "task_id": tid,
            "attempt_id": first["dispatch_id"],
            "summary": "Initial Dot design submitted.\nAgentTodo acceptance: satisfied",
        })
        assert submitted["node_status"] == "succeeded", submitted

        state = engine.get_requirement_graph_state(tid)
        approval = next(node for node in state["graph"]["nodes"]
                        if node["node_key"] == "human_approval")
        approval_context = state["approval_contexts"][approval["node_id"]]
        decision = engine.decide_requirement_graph_approval(
            tid, approval["node_id"], approved=True, actor="muse", note=note,
            authorized_by="Ning",
            authorization_quote="统一加上今天吧；ah 页面还没改版，你替我批准吧",
            authorization_at=authorization_at,
            authorization_id="T-714-dot-approval-condition-once",
            expected_context_digest=approval_context["context_digest"],
        )

        followup_assignment = (await call(client, "list_assigned_tasks"))["tasks"]
        assert len(followup_assignment) == 1 and followup_assignment[0]["task_id"] == tid
        dispatch_id = followup_assignment[0]["dispatch_id"]
        first_followup = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": dispatch_id,
        })
        replay = await call(client, "fetch_assigned_task", {
            "task_id": tid, "dispatch_id": dispatch_id,
        })

    condition, = first_followup["upstream_approval_conditions"]
    assert condition["node_id"] == approval["node_id"]
    assert condition["node_key"] == "human_approval"
    assert condition["attempt_id"] == decision["attempt_id"]
    assert condition["note"] == note
    assert condition["delegated"] is True
    assert condition["authorized_by"] == "Ning"
    assert condition["authorization_at"] == authorization_at
    assert "authorization_quote" not in condition and "authorization_id" not in condition
    assert first_followup["graph_contract"]["upstream_approval_conditions"] == [condition]

    graph_view = engine.get_my_requirement_graph_node(
        tid, first_followup["graph_node_id"], first_followup["graph_attempt_id"],
        first_followup["graph_fence"], "dot", actor="executor:dot", allow_push_node=True,
    )
    assert graph_view["upstream_approval_conditions"] == [condition]
    assert first_followup["input_digest"] == graph_view["attempt"]["input_digest"]
    assert first_followup["graph_contract"]["input_digest"] == first_followup["input_digest"]
    assert replay["idempotent_replay"] is True
    assert replay["graph_attempt_id"] == first_followup["graph_attempt_id"]
    assert replay["upstream_approval_conditions"] == [condition]
    assert replay["graph_contract"]["upstream_approval_conditions"] == [condition]
    assert replay["input_digest"] == first_followup["input_digest"]


@pytest.mark.parametrize("reason", [
    "claimed", "blocked", "pending", "root-human", "grant", "project", "expired", "unsubscribed", "unrelated-skip",
])
async def test_graph_assignment_webhook_stays_skipped(dot_app, assignment_webhook, reason):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    row = _assign_graph_review(engine)
    tid = row["task_id"]
    node_id = engine.dot.dispatch(row["dispatch_id"])["node_id"]
    if reason == "claimed":
        # Independently claim the Node so that the dispatch still says assigned.
        engine.claim_requirement_graph_node(tid, node_id, "dot", executor="dot", allow_push_node=True)
    elif reason == "project":
        engine.grant_dot_project("agent-todo", False)
    elif reason == "unsubscribed":
        engine.dot.unsubscribe("dot", row["subscription_id"])
    elif reason == "unrelated-skip":
        dispatcher._skip(row, "subscription_superseded")
    else:
        with engine.db.transaction() as conn:
            if reason == "root-human":
                # Preserve a root human hold even when a Node still looks ready.
                conn.execute("UPDATE tasks SET status='blocked',needs_human=1 WHERE id=?", (tid,))
                conn.execute("UPDATE requirements SET status='needs_review' WHERE task_id=?", (tid,))
            elif reason in {"blocked", "pending"}:
                conn.execute("UPDATE nodes SET status=? WHERE node_id=?", (reason, node_id))
            elif reason == "grant":
                conn.execute("UPDATE project_agent_grants SET enabled=0 "
                             "WHERE project_id='agent-todo' AND agent_id='dot'")
            else:
                conn.execute("UPDATE dot_subscriptions SET expires_at=? WHERE id=?",
                             (iso(now_dt() - timedelta(seconds=1)), row["subscription_id"]))
    for _ in range(2):
        assert await dispatcher.tick() == 0
    assert not assignment_webhook.requests
    skipped, = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (tid,))
    assert skipped["status"] == "skipped" and skipped["attempt_count"] == 0
    assert sum(e["event_type"] == "dot_delivery_skipped" for e in engine.db.list_events(tid)) == 1
    if reason == "root-human":
        assert engine.db.get_task(tid)["status"] == "blocked"
        assert engine.db.get_task(tid)["needs_human"]


async def test_graph_assignment_webhook_recovery_respects_backoff(dot_app, assignment_webhook):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    row = _assign_graph_review(engine)
    dispatcher._skip(row, "subscription_or_event_stale")
    assignment_webhook.fail_next_event = True
    assert await dispatcher.tick() == 0
    retry, = engine.dot.rows("SELECT * FROM dot_event_outbox")
    assert retry["status"] == "pending" and retry["next_attempt_at"] and retry["attempt_count"] == 1
    assert await dispatcher.tick() == 0
    assert len(assignment_webhook.requests) == 1
    with engine.db.transaction() as conn:
        conn.execute("UPDATE dot_event_outbox SET next_attempt_at=NULL WHERE id=?", (row["id"],))
    assert await dispatcher.tick() == 1
    assert [e["eventId"] for _, e, _ in assignment_webhook.requests] == [row["event_id"]] * 2


async def test_graph_assignment_webhook_recovery_stops_at_retry_limit(dot_app, assignment_webhook):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    row = _assign_graph_review(engine, after_writer=True)
    before = engine.get_requirement_graph_state(row["task_id"])["graph"]
    dispatcher._skip(row, "subscription_or_event_stale")
    for attempt in range(MAX_ATTEMPTS):
        assignment_webhook.fail_next_event = True
        assert await dispatcher.tick() == 0
        retry, = engine.dot.rows("SELECT * FROM dot_event_outbox")
        assert retry["attempt_count"] == attempt + 1
        assert retry["status"] == ("failed" if attempt + 1 == MAX_ATTEMPTS else "pending")
        with engine.db.transaction() as conn:
            conn.execute("UPDATE dot_event_outbox SET next_attempt_at=NULL WHERE id=?", (row["id"],))
    for _ in range(5):
        assert await dispatcher.tick() == 0
    assert len(assignment_webhook.requests) == MAX_ATTEMPTS
    assert {event["eventId"] for _, event, _ in assignment_webhook.requests} == {row["event_id"]}
    assert engine.get_requirement_graph_state(row["task_id"])["graph"] == before
    dispatch, = engine.dot.rows("SELECT * FROM dot_dispatches")
    assert dispatch["dispatch_id"] == row["dispatch_id"] and dispatch["status"] == "assigned"


async def test_graph_assignment_webhook_completion_still_needs_human(dot_app, assignment_webhook):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    row = _assign_graph_review(engine, after_writer=True)
    tid, did = row["task_id"], row["dispatch_id"]
    dispatcher._skip(row, "subscription_or_event_stale")
    assert await dispatcher.tick() == 1
    engine.claim_for_push_node(tid, did, "dot")
    result = engine.submit_dot_result(tid, did, "dot", "Reviewed marker", verdict="approved")
    assert result["node_status"] == "succeeded"
    state = engine.get_requirement_graph_state(tid)
    assert state["task_status"] == "in_review"
    assert state["root_acceptance"]["awaiting_human_acceptance"]
    with pytest.raises(EngineError):
        engine.accept_requirement_graph(tid, actor="dot:dot")
    assert engine.db.get_task(tid)["status"] == "in_review"
    assert engine.db.get_task(tid)["needs_human"]


@pytest.mark.parametrize("verdict", ["blocked", None], ids=["structured", "legacy-summary"])
async def test_graph_dot_explicit_blocker_waits_for_clarification(dot_app, assignment_webhook, verdict):
    engine, db = dot_app.state.engine, dot_app.state.db
    row = _assign_graph_review(engine)
    tid, did = row["task_id"], row["dispatch_id"]
    reason = "Cannot review because the referenced document is unavailable."
    summary = ("Verdict: blocked. " if verdict is None else "") + reason
    async with connected(dot_app) as client:
        await call(client, "fetch_assigned_task", {"task_id": tid, "dispatch_id": did})
        dispatch = engine.dot.dispatch(did)
        result = await call(client, "submit_stage_result", {
            "task_id": tid, "attempt_id": did, "summary": summary, "verdict": verdict,
        })
        assert result["node_status"] == "in_review" and result["status"] == "in_review"
        assert (await call(client, "submit_stage_result", {
            "task_id": tid, "attempt_id": did, "summary": summary, "verdict": verdict,
        }))["idempotent_replay"]
    for _ in range(2):
        engine.refresh_requirement_graph(tid)
        assert engine.prepare_dot_dispatches() == 0
    held = db.get_task(tid)
    assert held["needs_human"] and reason in held["blocking_question"]
    assert f"Node dot_review (blocked)\n{summary}" in held["result_summary"]
    assert db.query_one("SELECT outcome FROM attempt_history WHERE attempt_id=?", (dispatch["attempt_id"],))["outcome"] == "blocked"
    resumed = engine.answer_clarification(tid, "The document is now available.")
    assert resumed["status"] == "running" and not resumed["blocking_question"]
    assert engine.prepare_dot_dispatches() == 1


@pytest.mark.parametrize("stale", [False, True], ids=["queued", "stage-changed"])
async def test_legacy_assignment_webhook_requires_current_stage(dot_app, assignment_webhook, stale):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    tid = task(dot_app, repo="agent-todo")["id"]
    assert engine.prepare_dot_dispatches() == 1
    if stale:
        with engine.db.transaction() as conn:
            conn.execute("UPDATE dot_dispatches SET stage='previous' WHERE task_id=?", (tid,))
        assert await dispatcher.tick() == 0
        assert not assignment_webhook.requests
        assert engine.dot.rows("SELECT status FROM dot_event_outbox") == [{"status": "skipped"}]
        return
    assert await dispatcher.tick() == 1
    (_, event, _), = assignment_webhook.requests
    assert event["data"]["stage"] == "research" and "node_id" not in event["data"]
    assert engine.db.get_task(tid)["status"] == "queued"
    assert engine.dot.latest_dispatch(tid)["status"] == "wake_accepted"


async def test_local_wake_fetch_submit_and_duplicate_calls(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    async with connected(dot_app) as c:
        worker = db.list_workers()[0]
        assert worker["node_kind"] == "push_mcp" and worker["capability_profile"] == "readonly"
        assert worker["metadata"]["role"] == "adviser" and not worker["online"]
        assert worker["last_heartbeat_at"] is None
        t, did, events = await assigned(dot_app, c)
        assert db.get_task(t["id"])["status"] == "queued"  # L1 is not a claim.
        assert db.list_workers()[0]["online"]
        assert db.count_outbox_for_task(t["id"]) == 0
        assert set(events[0]["data"]) == {"project_key", "task_id", "stage", "dispatch_id"}
        assert "private task body" not in json.dumps(events)
        assert await dispatcher.tick() == 0
        assert len(events) == 1
        recovery = await call(c, "list_assigned_tasks")
        assert recovery["tasks"][0]["dispatch_id"] == did
        args = {"task_id": t["id"], "dispatch_id": did}
        first, second = await asyncio.gather(call(c, "fetch_assigned_task", args), call(c, "fetch_assigned_task", args))
        assert sorted([first["idempotent_replay"], second["idempotent_replay"]]) == [False, True]
        claimed = db.get_task(t["id"])
        assert claimed["status"] == "running" and claimed["locked_by_worker_id"] == "dot"
        assert len(claimed["stage_history"]) == 1
        assert claimed["session_refs"]["research"]["claim_id"] == did
        assert first["permission_mode"] == "readonly"
        assert db.list_workers()[0]["running_count"] == 1
        assert engine.claim("pretend-pull", ["dot", "readonly", "adviser"]) is None
        with pytest.raises(EngineError, match="heartbeats"):
            engine.heartbeat(WorkerHeartbeatRequest(worker_id="dot"))
        await call(c, "report_progress", {"task_id": t["id"], "attempt_id": did, "message": "Architecture checked"})
        submit = {"task_id": t["id"], "attempt_id": did, "summary": "Evidence-backed advice"}
        one = await call(c, "submit_stage_result", submit)
        two = await call(c, "submit_stage_result", submit)
        assert one["status"] == "in_review" and one["review_entry_id"]
        assert two == {"ok": True, "idempotent_replay": True}
        assert db.count_outbox_for_task(t["id"]) == 1
        assert db.list_workers()[0]["running_count"] == 0
        assert engine.dot.dispatch(did)["status"] == "submitted"
        assert len([e for e in db.list_events(t["id"]) if e["event_type"] == "stage_completed"]) == 1
        assert (await call(c, "list_assigned_tasks"))["tasks"] == []
        await dot_app.state.notifier.process_outbox_once()
        assert (await call(c, "get_review_context", {"task_id": t["id"], "review_entry_id": one["review_entry_id"]}))["result"]["text"] == submit["summary"]


async def test_clarification_resume_rehydrates_and_fences_old_attempt(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, did, events = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
        args = {"task_id": t["id"], "attempt_id": did, "question": "Which tradeoff?"}
        await call(c, "request_clarification", args)
        assert (await call(c, "request_clarification", args))["idempotent_replay"]
        assert db.get_task(t["id"])["status"] == "blocked"
        engine.answer_clarification(t["id"], "Prioritize consistency")
        await error(c, "request_clarification", args, "stale_dispatch")
        await dot_app.state.dot_dispatcher.tick()
        new = events[-1]["data"]["dispatch_id"]
        assert new != did and events[-1]["name"] == "task.resumed"
        context = await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": new})
        assert any(e["content"] == "Prioritize consistency" for e in context["history"])
        for name, args in (("fetch_assigned_task", {"dispatch_id": did}),
                           ("report_progress", {"attempt_id": did, "message": "late"}),
                           ("request_clarification", {"attempt_id": did, "question": "late"}),
                           ("submit_stage_result", {"attempt_id": did, "summary": "late"})):
            await error(c, name, {"task_id": t["id"], **args}, "stale_dispatch")
        assert db.get_task(t["id"])["result_summary"] is None


async def test_resume_wakes_dot_through_assigned_subscription_when_resumed_is_absent(dot_app):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    events = []
    engine.grant_dot_project("public")

    async def deliver(subscription, event):
        events.append(event)
        return True

    dispatcher.deliver = deliver
    async with connected(dot_app) as c:
        # This mirrors the currently deployed Dot subscription set.
        await subscribe(c, "task.assigned")
        created = task(dot_app)
        assert await dispatcher.tick() == 1
        first_dispatch = events[0]["data"]["dispatch_id"]
        assert events[0]["name"] == "task.assigned"
        await call(c, "fetch_assigned_task", {"task_id": created["id"], "dispatch_id": first_dispatch})
        await call(c, "request_clarification", {
            "task_id": created["id"], "attempt_id": first_dispatch, "question": "Which direction?",
        })
        engine.answer_clarification(created["id"], "Keep Signal.")
        assert engine.task_eligibility(created["id"])["state"] == "push_dispatchable"

        # task.resumed remains preferred when subscribed; otherwise the same
        # fresh dispatch is delivered once through the existing assignment sub.
        assert await dispatcher.tick() == 1
        assert events[-1]["name"] == "task.assigned"
        resumed_dispatch = events[-1]["data"]["dispatch_id"]
        assert resumed_dispatch != first_dispatch
        assert len((await call(c, "list_assigned_tasks"))["tasks"]) == 1
        assert await dispatcher.tick() == 0
        assert len(events) == 2
        context = await call(c, "fetch_assigned_task", {
            "task_id": created["id"], "dispatch_id": resumed_dispatch,
        })
        assert any(event["content"] == "Keep Signal." for event in context["history"])


async def test_revoke_default_deny_and_inflight_subscription_expiry(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, did, _ = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
        sid = engine.dot.dispatch(did)["subscription_id"]
        with db.transaction() as sql:
            sql.execute("UPDATE dot_subscriptions SET expires_at=? WHERE id=?", (iso(now_dt() - timedelta(seconds=1)), sid))
        engine.dot.expire_subscriptions()
        assert engine.dot.dispatch(did)["status"] == "claimed"  # Do not kill in-flight work.
        assert (await call(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "done"}))["ok"]
        engine.grant_dot_project("public", False)
        await error(c, "get_task_detail", {"task_id": t["id"]}, "not_found")
        await error(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "done"}, "not_found")
        assert not db.list_workers()[0]["online"]


async def test_expired_queued_subscription_releases_without_retry(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, did, _ = await assigned(dot_app, c)
        with db.transaction() as sql:
            sql.execute("UPDATE dot_subscriptions SET expires_at=?", (iso(now_dt() - timedelta(seconds=1)),))
        await dot_app.state.dot_dispatcher.tick()
        assert engine.dot.dispatch(did)["status"] == "aborted"
        assert not db.list_workers()[0]["online"]
        await error(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did}, "stale_dispatch")
        assert db.get_task(t["id"])["status"] == "queued"
        assert db.get_task(t["id"])["retry_count"] == 0
        await subscribe(c)
        await dot_app.state.dot_dispatcher.tick()
        assert engine.dot.latest_dispatch(t["id"])["dispatch_id"] != did


async def test_lease_cap_expiry_reclaim_and_late_submit(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, did, _ = await assigned(dot_app, c, timeout_sec=15)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
        touched = engine.touch_activity_lease(t["id"], did, "dot")
        from datetime import datetime
        deadline = datetime.fromisoformat(engine.dot.dispatch(did)["claimed_at"]) + timedelta(seconds=15)
        assert datetime.fromisoformat(touched["lease_expires_at"]) <= deadline
        db.update_task(t["id"], lease_expires_at=iso(now_dt() - timedelta(seconds=1)))
        await error(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "too late"}, "stale_dispatch")
        assert engine.reclaim_expired_leases() == 1
        assert db.get_task(t["id"])["retry_count"] == 1
        assert engine.dot.dispatch(did)["status"] == "timed_out"
        assert db.list_workers()[0]["running_count"] == 0
        await dot_app.state.dot_dispatcher.tick()
        assert engine.dot.latest_dispatch(t["id"])["dispatch_id"] != did


async def test_review_visit_identity_events_and_staleness(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    async with connected(dot_app) as c:
        t, did, events = await assigned(dot_app, c)
        await subscribe(c, "task.review_ready")
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
        old = (await call(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "first report"}))["review_entry_id"]
        await dispatcher.tick()
        review = events[-1]
        assert review["name"] == "task.review_ready"
        assert review["data"] == {"project_key": "public", "task_id": t["id"], "review_entry_id": old}
        engine.request_rework(t["id"], "Add evidence")
        assert db.get_task(t["id"])["review_entry_id"] is None
        await error(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "already superseded"}, "stale_dispatch")
        await error(c, "get_review_context", {"task_id": t["id"], "review_entry_id": old}, "stale_review")
        await dispatcher.tick()
        new = events[-1]["data"]["dispatch_id"]
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": new})
        fresh = await call(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": new, "summary": "second report"})
        assert fresh["review_entry_id"] != old
        await error(c, "get_review_context", {"task_id": t["id"], "review_entry_id": old}, "stale_review")
        await error(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "old"}, "stale_dispatch")
        engine.complete_task(t["id"])
        await error(c, "get_review_context", {"task_id": t["id"], "review_entry_id": fresh["review_entry_id"]}, "stale_review")


async def test_local_delivery_retry_preserves_event_and_does_not_touch_email(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        await subscribe(c)
        t = task(dot_app)
        seen = []

        async def fail(sub, event):
            seen.append(event)
            raise RuntimeError("fake callback unavailable")

        dispatcher.deliver = fail
        assert await dispatcher.tick() == 0
        assert await dispatcher.tick() == 0
        assert len(seen) == 1
        outbox = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (t["id"],))[0]
        assert outbox["attempt_count"] == 1 and outbox["last_error"] == "delivery_error"
        assert outbox["next_attempt_at"]
        with db.transaction() as sql:
            sql.execute("UPDATE dot_event_outbox SET next_attempt_at=? WHERE id=?",
                        (iso(now_dt() - timedelta(seconds=1)), outbox["id"]))
        assert await dispatcher.tick() == 0
        assert seen[0] == seen[1]
        assert db.get_task(t["id"])["status"] == "queued"
        assert len(engine.dot.rows("SELECT * FROM dot_dispatches")) == 1
        other = engine.create_task(TaskCreate(title="local executor"))
        engine.claim("local", ["codex"])
        engine.submit_stage_result(other["id"], "ordinary result")
        assert db.count_outbox_for_task(other["id"]) == 1
        await dot_app.state.notifier.process_outbox_once()
        assert db.get_task(other["id"])["status"] == "in_review"
        assert db.count_outbox_for_task(t["id"]) == 0

        async def accepted(sub, event):
            seen.append(event)
            return True

        dispatcher.deliver = accepted
        with db.transaction() as sql:
            sql.execute("UPDATE dot_event_outbox SET next_attempt_at=? WHERE id=?",
                        (iso(now_dt() - timedelta(seconds=1)), outbox["id"]))
        assert await dispatcher.tick() == 1
        assert seen[-1] == seen[0]
        assert await dispatcher.tick() == 0


@pytest.mark.parametrize("outcome,event_type", [
    ("accepted", "dot_delivery_accepted"),
    ("failed", "dot_delivery_failed"),
    ("retry", "dot_delivery_retry"),
    ("skipped", "dot_delivery_skipped"),
    ("consumed", "dot_delivery_ack_lost"),
])
async def test_delivery_result_rolls_back_when_audit_event_cannot_be_written(
    dot_app, monkeypatch, outcome, event_type,
):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    engine.grant_dot_project("public")
    engine.dot.subscribe("dot", "dot", "public", "task.assigned",
                         iso(now_dt() + timedelta(hours=1)))
    created = task(dot_app)
    engine.prepare_dot_dispatches()
    dispatch = engine.dot.latest_dispatch(created["id"])
    if outcome == "consumed":
        engine.claim_for_push_node(created["id"], dispatch["dispatch_id"], "dot")

    async def deliver(_subscription, _event):
        if outcome == "accepted":
            return True
        raise WebhookError("callback_unavailable", status_code=503, retryable=outcome == "retry")

    dispatcher.deliver = deliver
    add_event = db.add_event

    def fail_delivery_audit(task_id, actor, event_type, *args, **kwargs):
        if event_type == expected_event_type:
            raise sqlite3.OperationalError("fixture audit write failure")
        return add_event(task_id, actor, event_type, *args, **kwargs)

    expected_event_type = event_type
    monkeypatch.setattr(db, "add_event", fail_delivery_audit)
    with pytest.raises(sqlite3.OperationalError, match="fixture audit write failure"):
        if outcome in {"skipped", "consumed"}:
            row = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (created["id"],))[0]
            if outcome == "skipped":
                dispatcher._skip(row, "subscription_or_event_stale")
            else:
                dispatcher._record_failure(row, json.loads(row["payload_json"]), 1, WebhookError("delivery_error"))
        else:
            await dispatcher.tick()

    row = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (created["id"],))[0]
    assert row["status"] == ("consumed" if outcome == "consumed" else "pending")
    assert row["last_error"] is None and row["accepted_at"] is None
    assert row["next_attempt_at"] is None and row["finished_at"] is None
    assert engine.dot.dispatch(dispatch["dispatch_id"])["status"] == (
        "claimed" if outcome == "consumed" else "assigned"
    )
    assert not any(e["event_type"] == event_type for e in db.list_events(created["id"]))


@pytest.mark.parametrize("late_success", [True, False])
async def test_late_delivery_result_preserves_skipped_row_and_audit(dot_app, late_success):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    engine.grant_dot_project("public")
    engine.dot.subscribe("dot", "dot", "public", "task.assigned", iso(now_dt() + timedelta(hours=1)))
    created = task(dot_app)

    async def deliver(_subscription, _event):
        row = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (created["id"],))[0]
        dispatcher._skip(row, "subscription_or_event_stale")
        if late_success:
            return True
        raise WebhookError("callback_unavailable", status_code=503, retryable=True)

    dispatcher.deliver = deliver
    assert await dispatcher.tick() == 0
    row = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (created["id"],))[0]
    assert row["status"] == "skipped" and row["last_error"] == "subscription_or_event_stale"
    delivery_events = [e["event_type"] for e in db.list_events(created["id"])
                       if e["event_type"].startswith("dot_delivery_")]
    assert delivery_events == ["dot_delivery_skipped"]


async def test_webhook_subscription_signing_retry_and_secret_rotation(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    callback_url = "https://receiver.example.test/mcp-events/dot"
    old_secret = signing_secret(bytes(range(32)))
    new_secret = signing_secret(bytes(reversed(range(32))))
    receiver = InProcessWebhookReceiver([old_secret, new_secret])
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        params = {"name": "task.assigned", "arguments": {"project_key": "public"},
                  "delivery": {"mode": "webhook", "url": callback_url, "secret": old_secret}}
        result = await rpc(c, "events/subscribe", params)
        assert "error" not in result.json(), result.text
        subscription_id = result.json()["result"]["id"]
        assert result.json()["result"]["refreshBefore"]
        assert len(receiver.requests) == 1
        verification_url, verification, verification_headers = receiver.requests[0]
        assert verification_url == callback_url
        assert verification["type"] == "verification"
        assert verification_headers["x-mcp-subscription-id"] == subscription_id
        assert verification_headers["webhook-id"].startswith("msg_verification_")

        stored = engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (subscription_id,))[0]
        assert old_secret not in json.dumps(stored)
        assert callback_url not in json.dumps(stored)
        assert stored["delivery_mode"] == "webhook"

        task(dot_app)
        assert await dot_app.state.dot_dispatcher.tick() == 0
        outbox = engine.dot.rows("SELECT * FROM dot_event_outbox")[0]
        assert outbox["attempt_count"] == 1
        assert outbox["last_attempt_at"]
        assert outbox["last_error"] == "callback_http_error"
        assert outbox["last_status_code"] == 503
        assert outbox["next_attempt_at"]
        assert db.get_task(outbox["task_id"])["status"] == "queued"
        failure_events = [event for event in db.list_events(outbox["task_id"], 20)
                          if event["event_type"] == "dot_delivery_retry"]
        assert failure_events and failure_events[-1]["payload"]["reason"] == "callback_http_error"

        with db.transaction() as sql:
            sql.execute("UPDATE dot_event_outbox SET next_attempt_at=? WHERE id=?",
                        (iso(now_dt() - timedelta(seconds=1)), outbox["id"]))
        assert await dot_app.state.dot_dispatcher.tick() == 1
        first_url, first_event, first_headers = receiver.requests[1]
        second_url, second_event, second_headers = receiver.requests[2]
        assert first_url == second_url == callback_url
        assert first_event == second_event
        assert first_event["eventId"] == outbox["event_id"]
        assert set(first_event["data"]) == {"project_key", "task_id", "stage", "dispatch_id"}
        assert "private task body" not in json.dumps(first_event)
        assert "description" not in first_event["data"]
        assert first_headers["webhook-id"] == second_headers["webhook-id"] == first_event["eventId"]
        assert first_headers["x-mcp-subscription-id"] == second_headers["x-mcp-subscription-id"] == subscription_id
        accepted = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE id=?", (outbox["id"],))[0]
        assert accepted["status"] == "accepted" and accepted["accepted_at"]
        assert accepted["attempt_count"] == 2 and accepted["last_error"] is None
        assert accepted["last_status_code"] == 204

        params["delivery"]["secret"] = new_secret
        refreshed = await rpc(c, "events/subscribe", params)
        assert refreshed.json()["result"]["id"] == subscription_id
        assert len(receiver.requests) == 3  # The callback verification cache suppressed a second challenge.
        rotated = engine.dot.subscription(subscription_id)
        assert rotated["signing_secret"] == new_secret
        assert rotated["previous_signing_secret"] == old_secret
        await dot_app.state.dot_webhook_client.deliver(rotated, {
            "eventId": "evt_rotation_test", "name": "task.assigned", "timestamp": iso(now_dt()),
            "data": {"task_id": "T-test", "dispatch_id": "dispatch-test"}, "cursor": None,
        })
        assert len(receiver.requests[-1][2]["webhook-signature"].split()) == 2


async def test_webhook_callback_updates_reuse_id_and_route_pending_events_and_retries(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    secrets = [signing_secret(bytes([i]) * 24) for i in range(3)]
    urls = [f"https://receiver.example.test/callback-{i}" for i in range(3)]
    receiver = InProcessWebhookReceiver(secrets)
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        params = {"name": "task.assigned", "arguments": {"project_key": "public"}, "ttlMs": 60_000,
                  "delivery": {"mode": "webhook", "url": urls[0], "secret": secrets[0]}}
        first = (await rpc(c, "events/subscribe", params)).json()["result"]
        sid = first["id"]
        created_at = engine.dot.subscription(sid)["created_at"]
        assert (await rpc(c, "events/subscribe", params)).json()["result"]["id"] == sid
        task(dot_app)
        assert engine.prepare_dot_dispatches() == 1
        original_event = engine.dot.rows("SELECT * FROM dot_event_outbox")[0]

        for index in (1, 2):
            params["delivery"].update(url=urls[index], secret=secrets[index])
            params["ttlMs"] = 120_000
            refreshed = (await rpc(c, "events/subscribe", params)).json()["result"]
            assert refreshed["id"] == sid
            assert refreshed["refreshBefore"] > first["refreshBefore"]
            rows = engine.dot.rows("SELECT * FROM dot_subscriptions")
            assert len(rows) == 1 and rows[0]["status"] == "active"
            current = engine.dot.subscription(sid)
            assert current["created_at"] == created_at
            assert current["callback_url"] == urls[index] and current["signing_secret"] == secrets[index]
            assert current["previous_signing_secret"] is None  # Credentials never cross callback destinations.
            assert receiver.requests[-1][1]["type"] == "verification"
            assert receiver.requests[-1][2]["x-mcp-subscription-id"] == sid
            with db.transaction() as sql:
                sql.execute("UPDATE dot_event_outbox SET next_attempt_at=NULL WHERE id=?", (original_event["id"],))
            assert await dispatcher.tick() == (0 if index == 1 else 1)

        deliveries = [(url, event, headers) for url, event, headers in receiver.requests
                      if event.get("type") != "verification"]
        assert [url for url, _, _ in deliveries] == urls[1:]
        assert all(event["eventId"] == original_event["event_id"] for _, event, _ in deliveries)
        assert all(len(headers["webhook-signature"].split()) == 1 for _, _, headers in deliveries)
        assert len(engine.dot.rows("SELECT * FROM dot_event_outbox")) == 1
        assert await dispatcher.tick() == 0
        # A delayed uninstall for an old callback must not revoke its replacement.
        removed = await rpc(c, "events/unsubscribe", {
            "name": "task.assigned", "arguments": {"project_key": "public"},
            "delivery": {"mode": "webhook", "url": urls[0]},
        })
        assert removed.json()["error"]["message"] == "not_found"
        assert engine.dot.subscription(sid)["status"] == "active"


async def test_failed_callback_update_keeps_old_subscription_and_pending_event(dot_app):
    engine, dispatcher = dot_app.state.engine, dot_app.state.dot_dispatcher
    secrets = [signing_secret(bytes([i]) * 24) for i in (1, 2)]
    receiver = InProcessWebhookReceiver(secrets)
    receiver.fail_next_event = False
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        params = {"name": "task.assigned", "arguments": {"project_key": "public"}, "ttlMs": 60_000,
                  "delivery": {"mode": "webhook", "url": "https://receiver.example.test/valid", "secret": secrets[0]}}
        sid = (await rpc(c, "events/subscribe", params)).json()["result"]["id"]
        old = engine.dot.rows("SELECT * FROM dot_subscriptions")[0]
        task(dot_app)
        engine.prepare_dot_dispatches()
        pending = engine.dot.rows("SELECT * FROM dot_event_outbox")[0]
        receiver.wrong_challenge = True
        params["delivery"].update(url="https://receiver.example.test/rejected", secret=secrets[1])
        params["ttlMs"] = 120_000
        rejected = await rpc(c, "events/subscribe", params)
        assert rejected.json()["error"]["data"]["reason"] == "challenge_failed"
        assert engine.dot.rows("SELECT * FROM dot_subscriptions") == [old]
        assert engine.dot.rows("SELECT * FROM dot_event_outbox") == [pending]
        assert await dispatcher.tick() == 1
        assert receiver.requests[-1][0] == "https://receiver.example.test/valid"
        receiver.wrong_challenge = False
        assert (await rpc(c, "events/subscribe", params)).json()["result"]["id"] == sid
        assert receiver.requests[-1][1]["type"] == "verification"  # Failed challenges are not cached.


async def test_concurrent_webhook_registration_updates_one_row_after_challenges(dot_app):
    engine = dot_app.state.engine
    secret = signing_secret(b"c" * 24)
    receiver = InProcessWebhookReceiver([secret])
    entered, release = asyncio.Event(), asyncio.Event()
    challenges = 0

    async def transport(url, body, headers):
        nonlocal challenges
        if json.loads(body).get("type") == "verification":
            challenges += 1
            if challenges == 2:
                entered.set()
            await release.wait()
        return await receiver(url, body, headers)

    dot_app.state.dot_webhook_client.transport = transport
    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        registrations = [asyncio.create_task(rpc(c, "events/subscribe", {
            "name": "task.assigned", "arguments": {"project_key": "public"},
            "delivery": {"mode": "webhook", "url": f"https://receiver.example.test/concurrent-{i}", "secret": secret},
        })) for i in range(2)]
        try:
            await asyncio.wait_for(entered.wait(), 5)
            assert engine.dot.rows("SELECT * FROM dot_subscriptions") == []
        finally:
            release.set()
            results = await asyncio.gather(*registrations)
        ids = [r.json()["result"]["id"] for r in results]
        assert len(set(ids)) == 1
        rows = engine.dot.rows("SELECT * FROM dot_subscriptions")
        assert len(rows) == 1 and rows[0]["status"] == "active"
        assert {headers["x-mcp-subscription-id"] for _, _, headers in receiver.requests} == {ids[0]}


def test_subscription_key_is_atomic_across_database_connections(settings):
    databases = [Database(settings.db_path), Database(settings.db_path)]
    stores = [DotStore(db) for db in databases]
    try:
        expires = iso(now_dt() + timedelta(hours=1))
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda i: stores[i % 2].subscribe(
                "dot", f"worker-{i}", "public", "task.assigned", expires,
            ), range(8)))
        assert len({result["id"] for result in results}) == 1
        assert len(stores[0].rows("SELECT * FROM dot_subscriptions")) == 1
    finally:
        for db in databases:
            db.close()


@pytest.mark.parametrize("webhook_first", [False, True])
async def test_local_and_webhook_registrations_remain_separate(dot_app, webhook_first):
    engine = dot_app.state.engine
    secret = signing_secret(bytes(range(24)))
    receiver = InProcessWebhookReceiver([secret])
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        params = {"name": "task.assigned", "arguments": {"project_key": "public"},
                  "delivery": {"mode": "webhook", "url": "https://receiver.example.test/separate", "secret": secret}}
        modes = ["webhook", "local"] if webhook_first else ["local", "webhook"]
        ids = {}
        for mode in modes:
            result = (await rpc(c, "events/subscribe", params)).json()["result"] if mode == "webhook" else await subscribe(c)
            ids[mode] = result["id"]
        assert ids["local"] != ids["webhook"]
        webhook = engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (ids["webhook"],))[0]
        local_before = engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (ids["local"],))[0]
        assert (await subscribe(c))["id"] == ids["local"]
        assert engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (ids["webhook"],)) == [webhook]
        local = engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (ids["local"],))[0]
        params["delivery"]["url"] += "/new"
        assert (await rpc(c, "events/subscribe", params)).json()["result"]["id"] == ids["webhook"]
        assert engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (ids["local"],)) == [local]
        webhook = engine.dot.rows("SELECT * FROM dot_subscriptions WHERE id=?", (ids["webhook"],))[0]
        assert len(engine.dot.rows("SELECT * FROM dot_subscriptions WHERE status='active'")) == 2
        with engine.db.transaction() as sql:
            sql.execute("UPDATE dot_subscriptions SET expires_at=? WHERE id IN (?,?)",
                        (iso(now_dt() - timedelta(seconds=1)), ids["local"], ids["webhook"]))
        engine.prepare_dot_poll()
        renewed_rows = {row["id"]: row for row in engine.dot.rows(
            "SELECT * FROM dot_subscriptions WHERE status='active' AND event_name='task.assigned'"
        )}
        assert set(renewed_rows) == set(ids.values())
        assert renewed_rows[ids["local"]]["expires_at"] > local_before["expires_at"]
        assert renewed_rows[ids["webhook"]]["callback_url_hash"] == webhook["callback_url_hash"]


@pytest.mark.parametrize("status", ["expired", "revoked", "unsubscribed"])
@pytest.mark.parametrize("mode", ["local", "webhook"])
def test_registration_reuses_inactive_rows_and_worker_is_not_an_identity_key(dot_app, status, mode):
    store = dot_app.state.engine.dot
    expires = iso(now_dt() + timedelta(minutes=1))
    credentials = {"callback_url": "https://receiver.example.test/old", "signing_secret": signing_secret(b"a" * 24)} if mode == "webhook" else {}
    sid = store.subscribe("dot", "dot", "public", "task.assigned", expires,
                          delivery_mode=mode, **credentials)["id"]
    with store.db.transaction() as c:
        c.execute("UPDATE dot_subscriptions SET status=? WHERE id=?", (status, sid))
    if mode == "webhook":
        credentials.update(callback_url="https://receiver.example.test/new", signing_secret=signing_secret(b"b" * 24))
    result = store.subscribe("dot", "new-worker", "public", "task.assigned", iso(now_dt() + timedelta(hours=1)),
                             delivery_mode=mode, **credentials)
    assert result["id"] == sid
    rows = store.rows("SELECT * FROM dot_subscriptions")
    assert len(rows) == 1 and rows[0]["status"] == "active" and rows[0]["worker_id"] == "new-worker"
    if mode == "webhook":
        assert store.subscription(sid)["callback_url"] == credentials["callback_url"]


async def test_expired_webhook_subscription_is_skipped_and_poll_can_renew(dot_app):
    engine = dot_app.state.engine
    callback_url = "https://receiver.example.test/expiry"
    secret = signing_secret(bytes(range(24)))
    receiver = InProcessWebhookReceiver([secret])
    receiver.fail_next_event = False
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        result = await rpc(c, "events/subscribe", {
            "name": "task.assigned", "arguments": {"project_key": "public"},
            "delivery": {"mode": "webhook", "url": callback_url, "secret": secret},
        })
        subscription_id = result.json()["result"]["id"]
        task(dot_app)
        assert engine.prepare_dot_dispatches() == 1
        outbox = engine.dot.rows("SELECT * FROM dot_event_outbox")[0]
        with engine.db.transaction() as sql:
            sql.execute("UPDATE dot_subscriptions SET expires_at=? WHERE id=?",
                        (iso(now_dt() - timedelta(seconds=1)), subscription_id))
        assert await dot_app.state.dot_dispatcher.tick() == 0
        expired = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE id=?", (outbox["id"],))[0]
        assert expired["status"] == "skipped"
        assert expired["last_error"] == "subscription_expired"
        assert expired["attempt_count"] == 0
        assert len(receiver.requests) == 1  # Only the subscribe verification reached the receiver.

        engine.prepare_dot_poll()
        renewed = engine.dot.subscription(subscription_id)
        assert renewed["status"] == "active" and renewed["delivery_mode"] == "webhook"


async def test_list_assigned_tasks_renews_idempotent_webhook_subscription(dot_app):
    engine = dot_app.state.engine
    secrets = [signing_secret(bytes(range(24))), signing_secret(bytes(reversed(range(24))))]
    receiver = InProcessWebhookReceiver(secrets)
    receiver.fail_next_event = False
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        subscription_ids = []
        for index, secret in enumerate(secrets):
            response = await rpc(c, "events/subscribe", {
                "name": "task.assigned", "arguments": {"project_key": "public"},
                "delivery": {"mode": "webhook", "url": f"https://receiver.example.test/{index}",
                             "secret": secret},
            })
            assert "error" not in response.json(), response.text
            subscription_ids.append(response.json()["result"]["id"])

        assert len(set(subscription_ids)) == 1

        with engine.db.transaction() as sql:
            sql.execute("UPDATE dot_subscriptions SET expires_at=? WHERE id=?",
                        (iso(now_dt() - timedelta(seconds=1)), subscription_ids[1]))

        assert (await call(c, "list_assigned_tasks"))["tasks"] == []
        renewed = engine.dot.subscription(subscription_ids[0])
        assert renewed["status"] == "active" and renewed["expires_at"] > iso(now_dt())
        assert renewed["callback_url"] == "https://receiver.example.test/1"
        assert renewed["signing_secret"] == secrets[1]
        assert len(engine.dot.rows("SELECT * FROM dot_subscriptions WHERE status='active' AND event_name='task.assigned'")) == 1


async def test_webhook_url_validation_blocks_private_destinations_and_redirects(monkeypatch):
    from server.dot.webhook import _resolve_public_addresses, validate_callback_url

    with pytest.raises(WebhookError, match="invalid_callback_url"):
        validate_callback_url("http://127.0.0.1/callback")
    with pytest.raises(WebhookError, match="invalid_callback_url"):
        validate_callback_url("https://user:pass@example.com/callback")
    with pytest.raises(WebhookError, match="invalid_callback_url"):
        validate_callback_url("https://example.com/callback#fragment")

    monkeypatch.setattr("server.dot.webhook.socket.getaddrinfo", lambda *_args, **_kwargs: [
        (2, 1, 6, "", ("127.0.0.1", 443)),
    ])
    with pytest.raises(WebhookError, match="callback_destination_not_public"):
        _resolve_public_addresses("receiver.example.test", 443)

    client = DotWebhookClient(transport=lambda *_args: WebhookResponse(302))
    subscription = {"id": "sub_test", "delivery_mode": "webhook", "callback_url": "https://receiver.example.test/cb",
                    "signing_secret": signing_secret(bytes(range(24)))}
    with pytest.raises(WebhookError, match="callback_redirect_blocked"):
        await client.deliver(subscription, {"eventId": "evt_test", "name": "task.assigned",
                                           "timestamp": iso(now_dt()), "data": {"task_id": "T-test"},
                                           "cursor": None})


async def test_webhook_verification_failure_is_categorized_and_not_stored(dot_app):
    engine = dot_app.state.engine
    secret = signing_secret(bytes(range(24)))
    receiver = InProcessWebhookReceiver([secret])
    receiver.wrong_challenge = True
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        response = await rpc(c, "events/subscribe", {
            "name": "task.assigned", "arguments": {"project_key": "public"},
            "delivery": {"mode": "webhook", "url": "https://receiver.example.test/challenge", "secret": secret},
        })
        payload = response.json()
        assert payload["error"]["code"] == -32015
        assert payload["error"]["data"]["reason"] == "challenge_failed"
        assert secret not in response.text
        assert engine.dot.rows("SELECT * FROM dot_subscriptions WHERE delivery_mode='webhook'") == []


@pytest.mark.parametrize("status_code,reason", [(410, "callback_gone"), (413, "payload_too_large")])
async def test_permanent_webhook_responses_are_not_retried(dot_app, status_code, reason):
    engine = dot_app.state.engine
    secret = signing_secret(bytes(range(24)))
    receiver = InProcessWebhookReceiver([secret])
    receiver.fail_next_event = False
    receiver.next_event_status = status_code
    dot_app.state.dot_webhook_client.transport = receiver

    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        await rpc(c, "events/subscribe", {
            "name": "task.assigned", "arguments": {"project_key": "public"},
            "delivery": {"mode": "webhook", "url": "https://receiver.example.test/permanent", "secret": secret},
        })
        task(dot_app)
        assert await dot_app.state.dot_dispatcher.tick() == 0
        outbox = engine.dot.rows("SELECT * FROM dot_event_outbox")[0]
        assert outbox["status"] == "failed"
        assert outbox["last_error"] == reason
        assert outbox["last_status_code"] == status_code
        assert outbox["attempt_count"] == 1 and outbox["next_attempt_at"] is None
        assert await dot_app.state.dot_dispatcher.tick() == 0
        assert len(receiver.requests) == 2


def test_legacy_dot_schema_migrates_in_place():
    db = Database(":memory:")
    try:
        with db.transaction() as c:
            c.execute("DROP TABLE dot_callback_verifications")
            c.execute("DROP TABLE dot_event_outbox")
            c.execute("DROP TABLE dot_dispatches")
            c.execute("DROP TABLE dot_subscriptions")
            c.execute("DROP TABLE dot_project_grants")
            c.execute("CREATE TABLE dot_project_grants(principal_id TEXT NOT NULL,project_key TEXT NOT NULL,"
                      "max_profile TEXT NOT NULL DEFAULT 'readonly',enabled INTEGER NOT NULL DEFAULT 1,"
                      "updated_at TEXT NOT NULL,PRIMARY KEY(principal_id,project_key))")
            c.execute("CREATE TABLE dot_subscriptions(id TEXT PRIMARY KEY,principal_id TEXT NOT NULL,"
                      "worker_id TEXT NOT NULL,project_key TEXT NOT NULL,event_name TEXT NOT NULL,"
                      "status TEXT NOT NULL DEFAULT 'active',expires_at TEXT NOT NULL,created_at TEXT NOT NULL,"
                      "updated_at TEXT NOT NULL)")
            c.execute("CREATE TABLE dot_dispatches(dispatch_id TEXT PRIMARY KEY,task_id TEXT NOT NULL,stage TEXT NOT NULL,"
                      "worker_id TEXT NOT NULL,principal_id TEXT NOT NULL,subscription_id TEXT NOT NULL,"
                      "status TEXT NOT NULL DEFAULT 'assigned',assigned_at TEXT NOT NULL,claimed_at TEXT,"
                      "settled_at TEXT,updated_at TEXT NOT NULL)")
            c.execute("CREATE TABLE dot_event_outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT UNIQUE NOT NULL,"
                      "dedup_key TEXT UNIQUE NOT NULL,subscription_id TEXT NOT NULL,task_id TEXT NOT NULL,"
                      "dispatch_id TEXT,event_name TEXT NOT NULL,payload_json TEXT NOT NULL,"
                      "status TEXT NOT NULL DEFAULT 'pending',attempt_count INTEGER NOT NULL DEFAULT 0,"
                      "created_at TEXT NOT NULL,accepted_at TEXT)")
            c.execute("CREATE INDEX idx_dot_outbox_pending ON dot_event_outbox(status,id)")
            c.execute("INSERT INTO dot_subscriptions VALUES('sub_old','dot','dot','public','task.assigned',"
                      "'active','2030-01-01T00:00:00+00:00','2029-01-01T00:00:00+00:00',"
                      "'2029-01-01T00:00:00+00:00')")
            c.execute("INSERT INTO dot_event_outbox(event_id,dedup_key,subscription_id,task_id,event_name,"
                      "payload_json,status,attempt_count,created_at) VALUES('evt_old','old-key','sub_old','T-old',"
                      "'task.assigned','{}','pending',2,'2029-01-01T00:00:00+00:00')")
            init_dot_schema(c)
        sub = db._conn.execute("SELECT * FROM dot_subscriptions WHERE id='sub_old'").fetchone()
        outbox = db._conn.execute("SELECT * FROM dot_event_outbox WHERE event_id='evt_old'").fetchone()
        assert sub["delivery_mode"] == "local"
        assert outbox["status"] == "pending" and outbox["attempt_count"] == 2
        assert outbox["last_attempt_at"] is None and outbox["last_error"] is None
    finally:
        db.close()


def test_startup_migration_merges_duplicate_active_dot_subscriptions():
    db = Database(":memory:")
    try:
        with db.transaction() as c:
            c.execute("DROP INDEX idx_dot_active_subscription")
            for sid, worker, updated in (
                ("sub_duplicate_old", "old-worker", "2029-01-01T00:00:00+00:00"),
                ("sub_duplicate_new", "new-worker", "2029-02-01T00:00:00+00:00"),
                ("sub_webhook_old", "old-worker", "2029-01-01T00:00:00+00:00"),
                ("sub_webhook_new", "new-worker", "2029-03-01T00:00:00+00:00"),
            ):
                c.execute("INSERT INTO dot_subscriptions(id,principal_id,worker_id,project_key,event_name,status,"
                          "expires_at,created_at,updated_at,delivery_mode) VALUES(?,?,?,?,?,'active',?,?,?,?)",
                          (sid, "dot", worker, "agent-todo", "task.assigned", "2030-01-01T00:00:00+00:00",
                           "2028-01-01T00:00:00+00:00", updated,
                           "webhook" if sid.startswith("sub_webhook") else "local"))
            init_dot_schema(c)

        local_rows = db._conn.execute(
            "SELECT id,status,updated_at FROM dot_subscriptions WHERE delivery_mode='local' ORDER BY id"
        ).fetchall()
        assert [(row["id"], row["status"]) for row in local_rows] == [
            ("sub_duplicate_new", "active"), ("sub_duplicate_old", "revoked"),
        ]
        assert local_rows[0]["updated_at"] == "2029-02-01T00:00:00+00:00"
        webhook_rows = db._conn.execute(
            "SELECT id,status FROM dot_subscriptions WHERE delivery_mode='webhook' ORDER BY id"
        ).fetchall()
        assert [(row["id"], row["status"]) for row in webhook_rows] == [
            ("sub_webhook_new", "active"), ("sub_webhook_old", "revoked"),
        ]
        assert db._conn.execute("SELECT COUNT(*) FROM dot_subscriptions WHERE status='active'").fetchone()[0] == 2
        merges = db._conn.execute(
            "SELECT subscription_id,kept_subscription_id FROM dot_subscription_merges ORDER BY subscription_id"
        ).fetchall()
        assert [tuple(row) for row in merges] == [
            ("sub_duplicate_old", "sub_duplicate_new"), ("sub_webhook_old", "sub_webhook_new"),
        ]
        with db.transaction() as c:
            with pytest.raises(sqlite3.IntegrityError):
                c.execute("INSERT INTO dot_subscriptions(id,principal_id,worker_id,project_key,event_name,status,"
                          "expires_at,created_at,updated_at,delivery_mode) VALUES(?,?,?,?,?,'active',?,?,?,'local')",
                          ("sub_duplicate_third", "dot", "dot", "agent-todo", "task.assigned",
                           "2030-01-01T00:00:00+00:00", "2030-01-01T00:00:00+00:00",
                           "2030-01-01T00:00:00+00:00"))
    finally:
        db.close()


def test_startup_migration_retargets_pending_events_and_dispatches(dot_app):
    db, engine = dot_app.state.db, dot_app.state.engine
    assigned_task = task(dot_app)
    older, latest = "sub_legacy_older", "sub_legacy_latest"
    with db.transaction() as c:
        c.execute("DROP INDEX idx_dot_active_subscription")
        for sid, updated in ((older, "2029-01-01T00:00:00+00:00"),
                             (latest, "2029-02-01T00:00:00+00:00")):
            c.execute("INSERT INTO dot_subscriptions(id,principal_id,worker_id,project_key,event_name,status,"
                      "expires_at,created_at,updated_at,delivery_mode) VALUES(?,?,?,?,?,'active',?,?,?,'local')",
                      (sid, "dot", "dot", "public", "task.assigned", "2030-01-01T00:00:00+00:00",
                       "2028-01-01T00:00:00+00:00", updated))
        c.execute("INSERT INTO dot_dispatches(dispatch_id,task_id,stage,worker_id,principal_id,subscription_id,"
                  "assigned_at,updated_at) VALUES('legacy-dispatch',?,?,?,?,?,?,?)",
                  (assigned_task["id"], "research", "dot", "dot", older,
                   "2029-01-01T00:00:00+00:00", "2029-01-01T00:00:00+00:00"))
        event = {"eventId": "evt_legacy", "name": "task.assigned", "timestamp": "2029-01-01T00:00:00+00:00",
                 "data": {"project_key": "public", "task_id": assigned_task["id"], "dispatch_id": "legacy-dispatch"},
                 "cursor": None}
        c.execute("INSERT INTO dot_event_outbox(event_id,dedup_key,subscription_id,task_id,dispatch_id,event_name,"
                  "payload_json,created_at) VALUES(?,?,?,?,?,?,?,?)",
                  (event["eventId"], f"task.assigned:legacy-dispatch:{older}", older, assigned_task["id"],
                   "legacy-dispatch", "task.assigned", json.dumps(event), event["timestamp"]))
        init_dot_schema(c)

    dispatch = engine.dot.dispatch("legacy-dispatch")
    outbox = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE event_id='evt_legacy'")[0]
    assert dispatch["subscription_id"] == latest
    assert outbox["subscription_id"] == latest
    assert outbox["dedup_key"] == f"task.assigned:legacy-dispatch:{latest}"
    assert outbox["event_id"] == "evt_legacy" and outbox["status"] == "pending"


def test_writable_dot_routing_rejected_and_dependencies_enforced(dot_app):
    engine = dot_app.state.engine
    with pytest.raises(EngineError, match="readonly adviser"):
        engine.create_task(TaskCreate(title="write", stage_executor="dot"))
    writable = engine.create_task(TaskCreate(title="dev", max_retries=0))
    engine.claim("worker", ["codex"])
    engine.finalize_from_worker(writable["id"], WorkerFinalizeRequest(worker_id="worker", exit_code=1))
    with pytest.raises(EngineError, match="readonly adviser"):
        engine.retry_stage(writable["id"], executor="dot")
    assert engine.db.get_task(writable["id"])["stage_executor"] == "codex"


async def test_assignment_checks_dependencies_capabilities_and_capacity(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        engine.grant_dot_project("public")
        await subscribe(c)
        dep = engine.create_task(TaskCreate(title="dependency"))
        blocked = task(dot_app, depends_on=[dep["id"]])
        task(dot_app, required_capabilities=["server-ops"])
        assert engine.prepare_dot_dispatches() == 0
        engine.claim("worker", ["codex"])
        engine.submit_stage_result(dep["id"], "done")
        engine.complete_task(dep["id"])
        assert engine.prepare_dot_dispatches() == 1
        assert engine.dot.latest_dispatch(blocked["id"])
        task(dot_app)
        assert engine.prepare_dot_dispatches() == 0  # Assigned tasks reserve capacity.
        engine.cancel_task(blocked["id"])
        assert engine.prepare_dot_dispatches() == 1
        assert db.get_task(blocked["id"])["status"] == "cancelled"


async def test_submission_transaction_rolls_back_with_dispatch_and_outboxes(dot_app, monkeypatch):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, did, _ = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
        def fail(*args, **kwargs):
            raise RuntimeError("simulated transaction failure")
        with monkeypatch.context() as m:
            m.setattr(engine.notifier, "maybe_enqueue_for_task", fail)
            with pytest.raises(RuntimeError, match="simulated"):
                engine.submit_dot_result(t["id"], did, "dot", "must roll back")
        current = db.get_task(t["id"])
        assert current["status"] == "running" and current["result_summary"] is None
        assert current["review_entry_id"] is None
        assert engine.dot.dispatch(did)["status"] == "claimed"
        assert db.count_outbox_for_task(t["id"]) == 0
        assert not any(e["event_type"] == "stage_completed" for e in db.list_events(t["id"]))
        assert engine.submit_dot_result(t["id"], did, "dot", "retry")["ok"]


def test_legacy_schema_migration_preserves_rows(tmp_path):
    path = str(tmp_path / "legacy.db")
    db = Database(path)
    # Existing task/worker records are retained by the additive migration.
    db.heartbeat("old-worker", "old", ["codex"], 1, [], {}, 90)
    from shared.workflows import build_plan
    before = db.insert_task({
        "id": "T-41", "title": "existing research", "description": "preserve the original spec",
        "result_summary": "preserve the original report", "repo": "public",
        "workflow_type": "research", "current_stage": "research", "stage_executor": "antigravity",
        "permission_mode": "readonly", "status": "in_review",
        "created_at": iso(now_dt()), "updated_at": iso(now_dt()),
        "plan": build_plan(TaskCreate(title="existing research", workflow_type="research")),
    })
    db.close()
    with sqlite3.connect(path) as c:
        for table in ("dot_event_outbox", "dot_dispatches", "dot_subscriptions", "dot_project_grants"):
            c.execute(f"DROP TABLE {table}")
        c.execute("ALTER TABLE tasks DROP COLUMN review_entry_id")
        for column in ("node_kind", "liveness_until", "capability_profile", "last_seen_at", "connection_method"):
            c.execute(f"ALTER TABLE workers DROP COLUMN {column}")
    db = Database(path)
    try:
        old = db.list_workers()[0]
        assert old["id"] == "old-worker" and old["capabilities"] == ["codex"]
        assert old["node_kind"] == "pull_worker" and old["capability_profile"] is None
        assert old["last_seen_at"] is None and old["connection_method"] is None
        assert db.get_task("T-41") == before
    finally:
        db.close()


def test_human_gate_has_no_final_review_identity_or_dot_review_event(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    t = engine.create_task(TaskCreate(title="design gate", repo="public", workflow_type="design_first"))
    engine.claim("designer", ["codex"])
    engine.submit_stage_result(t["id"], "design")
    current = db.get_task(t["id"])
    assert current["status"] == "in_review" and current["current_stage"] == "design_review"
    assert current["review_entry_id"] is None
    assert not engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (t["id"],))


async def test_restart_recovers_assigned_and_running_work(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, did, _ = await assigned(dot_app, c)
    restarted = create_app(dot_app.state.settings)
    try:
        async with connected(restarted) as c:
            assert (await call(c, "list_assigned_tasks"))["tasks"][0]["dispatch_id"] == did
            assert restarted.state.engine.prepare_dot_dispatches() == 0
            await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
            await call(c, "report_progress", {"task_id": t["id"], "attempt_id": did, "message": "checkpoint survives restart"})
        again = create_app(dot_app.state.settings)
        try:
            async with connected(again) as c:
                restored = await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
                assert restored["idempotent_replay"]
                assert len(restored["stage_history"]) == 1
                assert again.state.db.get_task(t["id"])["last_progress_message"] == "checkpoint survives restart"
                assert again.state.db.list_workers()[0]["running_count"] == 1
                await call(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "recovered"})
        finally:
            again.state.db.close()
        assert db.get_task(t["id"])["result_summary"] == "recovered"
    finally:
        restarted.state.db.close()


async def test_muse_assigns_dot_review_and_requires_verdict(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    engine.grant_dot_project("public")
    async with connected(dot_app) as c:
        await subscribe(c)
        created = await rpc(c, "tools/call", {"name": "create_task", "arguments": {
            "title": "architecture review", "repo": "public", "workflow_type": "dev_review",
            "stage_overrides": {"review": {"executor": "dot"}},
        }}, token="muse-tok", path="/mcp/muse")
        assert "error" not in created.json(), created.text
        t = engine.claim("local-dev", ["codex"])
        engine.submit_stage_result(t["id"], "development result")
        events = []
        async def deliver(sub, event):
            events.append(event)
            return True
        dot_app.state.dot_dispatcher.deliver = deliver
        assert await dot_app.state.dot_dispatcher.tick() == 1
        did = events[0]["data"]["dispatch_id"]
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
        await error(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "reviewed"}, "verdict is required")
        assert engine.dot.dispatch(did)["status"] == "claimed"  # Failed submit is atomic.
        result = await call(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did,
                                                       "summary": "reviewed", "verdict": "approved"})
        assert result["review_entry_id"] and db.get_task(t["id"])["status"] == "in_review"
        assert db.get_task(t["id"])["stage_history"][-1]["verdict"] == "approved"
        listed = await rpc(c, "tools/call", {"name": "list_workers", "arguments": {}}, token="muse-tok", path="/mcp/muse")
        assert '"push_mcp"' in listed.text and '"readonly"' in listed.text


async def test_inline_agent_settlement_cannot_be_overwritten_by_late_delivery_ack(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    engine.grant_dot_project("public")
    async with connected(dot_app) as c:
        await subscribe(c)
        t = task(dot_app)
        async def deliver(sub, event):
            did = event["data"]["dispatch_id"]
            # Simulate a consumer that fetches and finishes before its sender
            # returns L1. No transaction may span the awaited consumer.
            await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did})
            await call(c, "submit_stage_result", {"task_id": t["id"], "attempt_id": did, "summary": "inline report"})
            return True
        dot_app.state.dot_dispatcher.deliver = deliver
        assert await dot_app.state.dot_dispatcher.tick() == 1
        dispatch = engine.dot.latest_dispatch(t["id"])
        assert dispatch["status"] == "submitted"
        assert db.get_task(t["id"])["status"] == "in_review"
        outbox = engine.dot.rows("SELECT * FROM dot_event_outbox")[0]
        assert outbox["status"] == "accepted" and outbox["accepted_at"]
        assert await dot_app.state.dot_dispatcher.tick() == 0


async def test_unsubscribe_revocation_cancellation_and_stale_review_stop_pending_deliveries(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    engine.grant_dot_project("public")
    async with connected(dot_app) as c:
        sub = await subscribe(c)
        assert (await subscribe(c))["id"] == sub["id"]  # same identity, refreshed expiration
        t = task(dot_app)
        assert engine.prepare_dot_dispatches() == 1
        did = engine.dot.latest_dispatch(t["id"])["dispatch_id"]
        assert (await rpc(c, "events/unsubscribe", {"id": sub["id"]})).json()["result"]["id"] == sub["id"]
        await error(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": did}, "stale_dispatch")
        assert db.get_task(t["id"])["retry_count"] == 0
        await subscribe(c)
        assert engine.prepare_dot_dispatches() == 1
        engine.cancel_task(t["id"])
        calls = []
        async def deliver(sub, event):
            calls.append(event)
            return True
        dispatcher.deliver = deliver
        assert await dispatcher.tick() == 0
        assert not calls
        # A final-review event left pending must not deliver after rework.
        await subscribe(c, "task.review_ready")
        other = engine.create_task(TaskCreate(title="another report", repo="public"))
        engine.claim("writer", ["codex"])
        engine.submit_stage_result(other["id"], "done")
        engine.request_rework(other["id"], "more evidence")
        assert await dispatcher.tick() == 0
        engine.grant_dot_project("public", False)
        assert not db.list_workers()[0]["online"]
        assert (await call(c, "list_assigned_tasks"))["tasks"] == []


def test_push_node_cannot_poll_write_tasks_or_finalize_without_mcp(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    writable = engine.create_task(TaskCreate(title="local development"))
    with pytest.raises(EngineError, match="assigned dispatch"):
        engine.claim("dot", ["codex"])
    assert db.get_task(writable["id"])["status"] == "queued"
    engine.grant_dot_project("public")
    engine.dot.subscribe("dot", "dot", "public", "task.assigned", iso(now_dt() + timedelta(hours=1)))
    t = task(dot_app, max_retries=0)
    engine.prepare_dot_dispatches()
    did = engine.dot.latest_dispatch(t["id"])["dispatch_id"]
    engine.claim_for_push_node(t["id"], did, "dot")
    engine.finalize_from_worker(t["id"], WorkerFinalizeRequest(worker_id="dot", stage_attempt_id=did, exit_code=0))
    assert db.get_task(t["id"])["status"] == "failed"
    assert not any(e["event_type"] == "stage_completed" for e in db.list_events(t["id"]))


async def test_foreign_dispatch_or_task_id_rejected_uniformly(dot_app):
    engine = dot_app.state.engine
    async with connected(dot_app) as c:
        t, did, _ = await assigned(dot_app, c)
        foreign = task(dot_app, repo="secret")
        for task_id, dispatch_id in ((foreign["id"], did), (t["id"], "unknown"), ("T-999999", did)):
            await error(c, "fetch_assigned_task", {"task_id": task_id, "dispatch_id": dispatch_id}, "not_found")
        with pytest.raises(EngineError, match="not_found"):
            engine.claim_for_push_node(t["id"], did, "other-principal")
        assert engine._get(t["id"])["status"] == "queued"


def test_final_human_gate_receives_identity_only_after_acceptance(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    t = engine.create_task(TaskCreate(title="human final gate", workflow_type="bug_ui", bug_ui_triage={"trivial": True}))
    engine.claim("local", ["codex"])
    engine.submit_stage_result(t["id"], "development complete")
    assert db.get_task(t["id"])["review_entry_id"] is None
    engine.approve_gate(t["id"], "human verified", actor="admin")
    assert db.get_task(t["id"])["review_entry_id"]


@pytest.mark.parametrize('entrypoint', ['muse-default', 'muse-explicit', 'dashboard'])
async def test_adviser_creation_poll_fetch_verdict_without_events_extension(dot_app, entrypoint):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        payload = {'title': 'Readonly architecture advice', 'repo': 'agent-todo', 'workflow_type': 'adviser'}
        if entrypoint == 'dashboard':
            created = await c.post('/api/ui/tasks', headers={'Authorization': 'Bearer adm'}, json=payload)
            assert created.status_code == 200, created.text
            tid = created.json()['id']
        else:
            if entrypoint == 'muse-explicit':
                payload['executor'] = 'dot'
            created = await rpc(c, 'tools/call', {'name': 'create_task', 'arguments': payload},
                                token='muse-tok', path='/mcp/muse')
            assert not created.json()['result'].get('isError'), created.text
            tid = created.json()['result']['structuredContent']['id']
        t = db.get_task(tid)
        stage = t['plan']['stages'][0]
        assert len(t['plan']['stages']) == 1
        assert stage['role'] == 'adviser' and stage['requires_verdict']
        assert t['stage_executor'] == 'dot' and t['permission_mode'] == 'readonly'
        assert engine.prepare_dot_dispatches() == 0
        assert (await call(c, 'list_assigned_tasks'))['tasks'] == []
        engine.grant_dot_project('agent-todo')
        engine.grant_dot_project('rss-pipeline')
        # No initialize/events/subscribe requirement: the normal tool poll is enough.
        dispatch = (await call(c, 'list_assigned_tasks'))['tasks'][0]
        assert dispatch['task_id'] == tid and dispatch['stage'] == 'advice'
        assert db.get_task(tid)['status'] == 'queued'
        subs = engine.dot.rows("SELECT project_key,event_name FROM dot_subscriptions WHERE status='active'")
        assert {(r['project_key'], r['event_name']) for r in subs} == {
            (project, name) for project in ('agent-todo', 'rss-pipeline') for name in ('task.assigned', 'task.resumed')}
        did = dispatch['dispatch_id']
        context = await call(c, 'fetch_assigned_task', {'task_id': tid, 'dispatch_id': did})
        assert context['permission_mode'] == 'readonly' and 'branch' not in context
        assert db.get_task(tid)['status'] == 'running'
        await error(c, 'submit_stage_result', {'task_id': tid, 'attempt_id': did, 'summary': 'Checked'}, 'verdict is required')
        assert engine.dot.dispatch(did)['status'] == 'claimed'
        result = await call(c, 'submit_stage_result', {
            'task_id': tid, 'attempt_id': did, 'summary': 'Architecture checked', 'verdict': 'approved'})
        assert result['status'] == 'in_review' and result['review_entry_id']
        assert engine.dot.dispatch(did)['status'] == 'submitted'
        assert db.get_task(tid)['stage_history'][-1]['verdict'] == 'approved'
        assert (await call(c, 'list_assigned_tasks'))['tasks'] == []


async def test_adviser_poll_expiry_resume_and_revocation(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    engine.grant_dot_project('public')
    t = engine.create_task(TaskCreate(title='advice', repo='public', workflow_type='adviser'))
    async with connected(dot_app) as c:
        first = (await call(c, 'list_assigned_tasks'))['tasks'][0]['dispatch_id']
        engine.dot.subscribe('dot', 'dot', 'public', 'task.assigned', iso(now_dt() - timedelta(seconds=1)))
        second = (await call(c, 'list_assigned_tasks'))['tasks'][0]['dispatch_id']
        assert engine.dot.dispatch(first)['status'] == 'aborted'
        assert second != first
        await call(c, 'fetch_assigned_task', {'task_id': t['id'], 'dispatch_id': second})
        await call(c, 'request_clarification', {'task_id': t['id'], 'attempt_id': second, 'question': 'Which design?'})
        engine.answer_clarification(t['id'], 'Use design A')
        third = (await call(c, 'list_assigned_tasks'))['tasks'][0]['dispatch_id']
        assert third not in (first, second) and db.get_task(t['id'])['status'] == 'queued'
        engine.grant_dot_project('public', False)
        assert (await call(c, 'list_assigned_tasks'))['tasks'] == []
        await error(c, 'fetch_assigned_task', {'task_id': t['id'], 'dispatch_id': third}, 'not_found')
        assert not engine.dot.rows("SELECT * FROM dot_subscriptions WHERE status='active'")


async def test_authenticated_mcp_activity_is_not_a_heartbeat_and_survives_restart(dot_app):
    db = dot_app.state.db
    assert db.list_workers()[0]['last_seen_at'] is None
    async with connected(dot_app) as c:
        assert (await rpc(c, 'ping', token='bad')).status_code == 401
        assert db.list_workers()[0]['last_seen_at'] is None
        # Even an authenticated parse failure is activity, but never a heartbeat.
        assert (await c.post('/mcp/dot/', headers={'Authorization': 'Bearer dot-tok'}, content='{')).status_code == 200
        w = db.list_workers()[0]
        assert w['last_seen_at'] and w['connection_method'] == 'MCP/Bearer'
        assert w['last_heartbeat_at'] is None and w['version'] is None and w['liveness_until'] is None
        overview = (await c.get('/api/ui/overview', headers={'Authorization': 'Bearer adm'})).json()
        assert overview['workers'][0]['version_mismatch'] is None
        listed = await rpc(c, 'tools/call', {'name': 'list_workers', 'arguments': {}}, token='muse-tok', path='/mcp/muse')
        exposed = listed.json()['result']['structuredContent']['result'][0]
        assert exposed['last_seen_at'] == w['last_seen_at'] and exposed['connection_method'] == 'MCP/Bearer'
        seen = db.list_workers()[0]['last_seen_at']
        assert (await rpc(c, 'ping', token='bad')).status_code == 401
        assert db.list_workers()[0]['last_seen_at'] == seen
    restarted = create_app(dot_app.state.settings)
    try:
        assert restarted.state.db.list_workers()[0]['last_seen_at'] == seen
    finally:
        restarted.state.db.close()


async def test_dot_write_stage_rejection_guides_to_adviser_preset(dot_app):
    async with connected(dot_app) as c:
        r = await rpc(c, 'tools/call', {'name': 'create_task', 'arguments': {'title': 'invalid write', 'executor': 'dot'}},
                      token='muse-tok', path='/mcp/muse')
        assert r.json()['result']['isError']
        assert "workflow_type='adviser'" in r.text and 'write stages cannot be assigned' in r.text
        assert dot_app.state.db.list_tasks() == []


async def test_dot_write_override_is_rejected(dot_app):
    with pytest.raises(EngineError, match='write stages cannot be assigned to dot'):
        dot_app.state.engine.create_task(TaskCreate(
            title='write override', workflow_type='dev_review', stage_overrides={'dev': {'executor': 'dot'}}))
    assert dot_app.state.db.list_tasks() == []


async def test_adviser_changes_requested_waits_for_human_retry(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    engine.grant_dot_project('public')
    t = engine.create_task(TaskCreate(title='architecture advice', repo='public', workflow_type='adviser'))
    async with connected(dot_app) as c:
        did = (await call(c, 'list_assigned_tasks'))['tasks'][0]['dispatch_id']
        await call(c, 'fetch_assigned_task', {'task_id': t['id'], 'dispatch_id': did})
        result = await call(c, 'submit_stage_result', {
            'task_id': t['id'], 'attempt_id': did, 'summary': 'Revise the architecture', 'verdict': 'changes_requested'})
        assert result['status'] == 'blocked'
        current = db.get_task(t['id'])
        assert current['needs_human'] and current['permission_mode'] == 'readonly'
        assert current['stage_history'][-1]['outcome'] == 'rejected'
        assert (await call(c, 'list_assigned_tasks'))['tasks'] == []
        engine.retry_stage(t['id'])
        assigned = (await call(c, 'list_assigned_tasks'))['tasks'][0]
        assert assigned['dispatch_id'] != did and assigned['stage'] == 'advice'
