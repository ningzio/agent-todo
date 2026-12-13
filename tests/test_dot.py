"""Local Dot control-plane contract, with isolated DB and simulated delivery."""
from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import asynccontextmanager
from datetime import timedelta

import httpx
import pytest
from pydantic import ValidationError

from server.config import Settings
from server.db import Database, iso, now_dt
from server.engine import EngineError
from server.main import create_app
from shared.models import TaskCreate, WorkerFinalizeRequest, WorkerHeartbeatRequest


@pytest.fixture
def dot_app(settings):
    s = Settings(**{**settings.model_dump(), "dot_enabled": True, "dot_mcp_token": "dot-tok",
                    "dot_status_probe_enabled": True}, _env_file=None)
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


async def subscribe(client, name="task.assigned", project="public"):
    r = await rpc(client, "events/subscribe", {"name": name, "arguments": {"project_key": project},
                                                "delivery": {"mode": "local"}})
    assert "error" not in r.json(), r.text
    return r.json()["result"]


async def status_probe(client, task_id, attempt_id):
    return await client.post("/api/admin/dot/status-probes", headers={"Authorization": "Bearer adm"},
                             json={"task_id": task_id, "attempt_id": attempt_id})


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


async def test_status_probe_is_separately_opt_in(settings):
    app = create_app(Settings(**{**settings.model_dump(), "db_path": settings.db_path + ".probe-disabled",
                                "dot_enabled": True, "dot_mcp_token": "dot-tok",
                                "dot_status_probe_enabled": False}, _env_file=None))
    try:
        async with connected(app) as c:
            events = (await rpc(c, "events/list")).json()["result"]["events"]
            assert "task.status_requested" not in {event["name"] for event in events}
            tools = (await rpc(c, "tools/list")).json()["result"]["tools"]
            assert "reply_status_query" not in {tool["name"] for tool in tools}
            assert (await c.post("/api/admin/dot/status-probes", headers={"Authorization": "Bearer adm"},
                                 json={"task_id": "T-1", "attempt_id": "a"})).status_code == 404
    finally:
        app.state.db.close()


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
            # No real callback or secret is accepted by this local-only skeleton.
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
        assert set(by_name) == {"get_task_detail", "get_task_event", "search_tasks", "get_review_context",
                                "list_assigned_tasks", "fetch_assigned_task", "report_progress",
                                "request_clarification", "submit_stage_result", "reply_status_query"}
        for name, tool in by_name.items():
            assert tool["annotations"]["readOnlyHint"] == (name in {
                "get_task_detail", "get_task_event", "search_tasks", "get_review_context", "list_assigned_tasks"})
        for name in ("workspace_apply_patch", "workspace_run_check", "create_subtask", "create_task",
                     "complete_task", "propose_followup_task", "upload_attachment", "get_attachment"):
            assert (await error(c, name, {}, "forbidden"))["code"] == -32003
        for field in ("branch_name", "commit_sha", "output_files", "artifacts", "attachments", "worker_id", "principal_id"):
            await error(c, "submit_stage_result", {"task_id": "T-1", "attempt_id": "a", "summary": "x", field: "bad"}, "Invalid params")
        await error(c, "submit_stage_result", {"task_id": "T-1", "summary": "x"}, "Invalid params")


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
        assert await dispatcher.tick() == 1
        assert seen[-1] == seen[0]
        assert await dispatcher.tick() == 0


async def test_status_query_positive_receipt_is_separate_and_does_not_touch_attempt(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    async with connected(dot_app) as c:
        t, attempt, _ = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": attempt})
        await subscribe(c, "task.status_requested")
        delivered = []

        async def accept(sub, event):
            delivered.append(event)
            return True

        dispatcher.deliver = accept
        before = db.get_task(t["id"])
        assert (await c.post("/api/admin/dot/status-probes", json={
            "task_id": t["id"], "attempt_id": attempt,
        })).status_code == 401
        created = await status_probe(
            c,
            t["id"],
            attempt,
        )
        # The protected endpoint requires the existing admin session/token.
        assert created.status_code == 200, created.text
        request = created.json()
        request_id = request["request_id"]
        assert request["delivery_result"] == "pending"
        with pytest.raises(EngineError, match="status_query_pending"):
            engine.create_status_query(t["id"], attempt)

        assert await dispatcher.tick() == 1
        assert len(delivered) == 1
        event = delivered[0]
        assert event["name"] == "task.status_requested"
        assert set(event["data"]) == {"task_id", "attempt_id", "request_id", "deadline_at"}
        assert event["data"] == {
            "task_id": t["id"], "attempt_id": attempt, "request_id": request_id,
            "deadline_at": request["deadline_at"],
        }
        assert "private task body" not in json.dumps(event)
        delivered_result = (await c.get(f"/api/admin/dot/status-probes/{request_id}",
                                         headers={"Authorization": "Bearer adm"})).json()
        assert delivered_result["delivery_result"] == "accepted"
        assert delivered_result["reply_result"] == "pending"
        assert delivered_result["delivery_delay_ms"] is not None

        receipt = await call(c, "reply_status_query", {
            "request_id": request_id, "attempt_id": attempt, "outcome": "progress",
            "evidence": "independent checkpoint evidence",
        })
        assert receipt["reply_result"] == "progress"
        assert receipt["reply_outcome"] == "progress"
        assert receipt["evidence"] == "independent checkpoint evidence"
        assert receipt["reply_received_at"] and receipt["reply_delay_ms"] is not None
        after = db.get_task(t["id"])
        for field in ("status", "locked_by_worker_id", "lease_expires_at", "last_progress_at",
                      "last_progress_message", "agent_seen_at", "last_agent_activity_at"):
            assert after[field] == before[field]
        assert not [e for e in db.list_events(t["id"]) if e["event_type"] == "progress"]
        assert len(engine.dot.rows("SELECT * FROM dot_status_queries WHERE request_id=?", (request_id,))) == 1


async def test_status_query_delivery_without_receipt_times_out_without_lease_change(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    async with connected(dot_app) as c:
        t, attempt, _ = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": attempt})
        await subscribe(c, "task.status_requested")
        dispatcher.deliver = lambda sub, event: asyncio.sleep(0, result=True)
        before = db.get_task(t["id"])
        request = (await status_probe(c, t["id"], attempt)).json()
        assert await dispatcher.tick() == 1
        now = iso(now_dt() - timedelta(seconds=1))
        with db.transaction() as sql:
            sql.execute("UPDATE dot_status_queries SET deadline_at=? WHERE request_id=?",
                        (now, request["request_id"]))
        timed_out = (await c.get(f"/api/admin/dot/status-probes/{request['request_id']}",
                                 headers={"Authorization": "Bearer adm"})).json()
        assert timed_out["delivery_result"] == "accepted"
        assert timed_out["reply_result"] == "timeout"
        assert timed_out["reply_received_at"] is None
        assert timed_out["timeout_at"] is not None
        after = db.get_task(t["id"])
        assert after["status"] == before["status"] == "running"
        assert after["lease_expires_at"] == before["lease_expires_at"]
        assert after["last_progress_at"] == before["last_progress_at"]


async def test_status_query_without_transport_is_explicitly_unavailable(dot_app):
    engine, db = dot_app.state.engine, dot_app.state.db
    async with connected(dot_app) as c:
        t, attempt, _ = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": attempt})
        await subscribe(c, "task.status_requested")
        dispatcher = dot_app.state.dot_dispatcher
        dispatcher.deliver = None
        request = (await status_probe(c, t["id"], attempt)).json()
        assert await dispatcher.tick() == 0
        result = (await c.get(f"/api/admin/dot/status-probes/{request['request_id']}",
                              headers={"Authorization": "Bearer adm"})).json()
        assert result["delivery_result"] == "failed"
        assert result["delivery_failed_at"] is not None
        assert result["transport_accepted_at"] is None
        assert result["reply_result"] == "pending"
        assert db.get_task(t["id"])["status"] == "running"


async def test_status_query_retry_identity_duplicate_and_stale_reply_fences(dot_app):
    engine, db, dispatcher = dot_app.state.engine, dot_app.state.db, dot_app.state.dot_dispatcher
    async with connected(dot_app) as c:
        t, attempt, _ = await assigned(dot_app, c)
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": attempt})
        await subscribe(c, "task.status_requested")
        seen = []

        async def fail_once(sub, event):
            seen.append(event)
            if len(seen) == 1:
                return False
            return True

        dispatcher.deliver = fail_once
        request = (await status_probe(c, t["id"], attempt)).json()
        request_id = request["request_id"]
        assert await dispatcher.tick() == 0
        assert await dispatcher.tick() == 1
        assert seen[0] == seen[1]
        assert seen[0]["eventId"] == seen[1]["eventId"]
        assert engine.dot.status_query(request_id)["delivery_attempts"] == 2

        with pytest.raises(EngineError, match="not_found"):
            engine.reply_status_query(request_id, "wrong-attempt", "dot", "progress")
        with pytest.raises(EngineError, match="not_found"):
            engine.reply_status_query(request_id, attempt, "other-project-principal", "progress")
        first = await call(c, "reply_status_query", {
            "request_id": request_id, "attempt_id": attempt, "outcome": "no_new_evidence",
        })
        duplicate = await call(c, "reply_status_query", {
            "request_id": request_id, "attempt_id": attempt, "outcome": "progress",
            "evidence": "duplicate must not replace the first receipt",
        })
        assert first["reply_result"] == "no_new_evidence"
        assert duplicate["reply_result"] == "no_new_evidence"
        assert duplicate["evidence"] is None
        assert engine.dot.rows("SELECT COUNT(*) AS n FROM dot_status_queries WHERE request_id=?", (request_id,))[0]["n"] == 1

        stale = (await status_probe(c, t["id"], attempt)).json()
        with db.transaction() as sql:
            sql.execute("UPDATE tasks SET lease_expires_at=? WHERE id=?", (iso(now_dt() - timedelta(seconds=1)), t["id"]))
        assert engine.reclaim_expired_leases() == 1
        assert engine.dot.status_query(stale["request_id"])["reply_status"] == "invalidated"
        assert await dispatcher.tick() == 1
        new_attempt = engine.dot.latest_dispatch(t["id"])["dispatch_id"]
        assert new_attempt != attempt
        await call(c, "fetch_assigned_task", {"task_id": t["id"], "dispatch_id": new_attempt})
        new_before = db.get_task(t["id"])
        stale_reply = await call(c, "reply_status_query", {
            "request_id": stale["request_id"], "attempt_id": attempt,
            "outcome": "progress", "evidence": "late response",
        })
        assert stale_reply["reply_result"] == "invalidated"
        new_after = db.get_task(t["id"])
        assert new_after["session_refs"][new_after["current_stage"]]["claim_id"] == new_attempt
        assert new_after["lease_expires_at"] == new_before["lease_expires_at"]
        assert new_after["status"] == "running"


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
        for column in ("node_kind", "liveness_until", "capability_profile"):
            c.execute(f"ALTER TABLE workers DROP COLUMN {column}")
    db = Database(path)
    try:
        old = db.list_workers()[0]
        assert old["id"] == "old-worker" and old["capabilities"] == ["codex"]
        assert old["node_kind"] == "pull_worker" and old["capability_profile"] is None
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
    engine.approve_gate(t["id"], "human verified")
    assert db.get_task(t["id"])["review_entry_id"]
