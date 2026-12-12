from __future__ import annotations

import httpx
import pytest

from server.notifier.base import EmailMessage, SendResult
from server.notifier.factory import create_email_provider
from server.notifier.resend import ResendEmailProvider
from server.notifier.smtp import SMTPEmailProvider
from server.db import Database
from server.engine import TaskEngine
from server.notifier.dispatcher import NotificationDispatcher
from shared.models import TaskCreate, WorkerFinalizeRequest

CAPS = ["codex", "antigravity"]


def mk(engine, **kw):
    kw.setdefault("title", "t")
    return engine.create_task(TaskCreate(**kw))


def test_pending_legacy_reminders_are_tagged_but_parent_rollups_are_not(tmp_path, settings):
    db_path = tmp_path / "legacy-outbox.db"
    settings.db_path = str(db_path)
    db = Database(str(db_path))
    engine = TaskEngine(db, settings, NotificationDispatcher(db, settings, create_email_provider(settings)))
    blocked = mk(engine, title="Legacy blocked", draft=True)
    db.update_task(blocked["id"], status="blocked")
    blocked_id = db.insert_outbox({
        "task_id": blocked["id"], "trigger_event": "blocked", "recipient": "fixture@example.test",
        "subject": f"[AgentTodo][BLOCKED][{blocked['id']}] Legacy blocked", "body": "old question",
        "status": "pending", "scheduled_for": "2000-01-01T00:00:00+00:00",
    })
    parent = mk(engine, title="Legacy aggregate", draft=True)
    aggregate_id = db.insert_outbox({
        "task_id": parent["id"], "trigger_event": "children_settled", "recipient": "fixture@example.test",
        "subject": f"[AgentTodo][DONE][{parent['id']}] Children settled", "body": "child summary",
        "status": "pending", "scheduled_for": "2000-01-01T00:00:00+00:00",
    })
    db.close()

    migrated = Database(str(db_path))
    rows = {row["id"]: row for row in migrated.list_outbox()}
    assert rows[blocked_id]["state_bound_status"] == "blocked"
    assert rows[blocked_id]["state_revision"] == 1
    assert rows[aggregate_id]["state_bound_status"] is None
    assert rows[aggregate_id]["state_revision"] is None
    migrated.close()


def run_to_in_review(stack, tid):
    stack.engine.claim("w", CAPS)
    stack.engine.submit_stage_result(tid, "done")


async def test_console_provider_records(stack):
    msg = EmailMessage(to="a@b.c", subject="s", text_body="b", message_id="<m@x>")
    res = await stack.provider.send(msg)
    assert res.ok and stack.provider.sent == [msg]


async def test_resend_provider_payload_and_threading_headers():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers["authorization"]
        seen["json"] = __import__("json").loads(request.content)
        return httpx.Response(200, json={"id": "re_123"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    p = ResendEmailProvider("key", "from@todo.test", client=client)
    res = await p.send(
        EmailMessage(
            to="muse@test.dev",
            subject="S",
            text_body="B",
            message_id="<2@todo.test>",
            in_reply_to="<1@todo.test>",
            references=["<1@todo.test>"],
        )
    )
    assert res.ok and res.provider_msg_id == "re_123"
    assert seen["auth"] == "Bearer key"
    h = seen["json"]["headers"]
    assert h["Message-ID"] == "<2@todo.test>"
    assert h["In-Reply-To"] == "<1@todo.test>" and h["References"] == "<1@todo.test>"
    assert seen["json"]["to"] == ["muse@test.dev"]


async def test_resend_provider_reports_http_error():
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda r: httpx.Response(422, text="bad"))
    )
    res = await ResendEmailProvider("k", "f@x", client=client).send(
        EmailMessage(to="a@b.c", subject="s", text_body="b")
    )
    assert not res.ok and "422" in res.error


async def test_smtp_provider_builds_threaded_mime_and_sends(monkeypatch):
    captured = {}

    async def fake_send(mime, **kw):
        captured["mime"], captured["kw"] = mime, kw

    monkeypatch.setattr("server.notifier.smtp.aiosmtplib.send", fake_send)
    p = SMTPEmailProvider("smtp.test", 587, "u", "p", "from@todo.test", use_tls=True)
    res = await p.send(
        EmailMessage(
            to="muse@test.dev",
            subject="S",
            text_body="B",
            message_id="<2@todo.test>",
            in_reply_to="<1@todo.test>",
            references=["<1@todo.test>"],
        )
    )
    assert res.ok and res.provider_msg_id == "<2@todo.test>"
    m = captured["mime"]
    assert m["In-Reply-To"] == "<1@todo.test>" and m["References"] == "<1@todo.test>"
    assert captured["kw"]["start_tls"] is True and captured["kw"]["use_tls"] is False


def test_factory_selects_provider(settings):
    assert create_email_provider(settings).name == "console"
    assert create_email_provider(settings.model_copy(update={"email_provider": "smtp"})).name == "smtp"
    assert create_email_provider(settings.model_copy(update={"email_provider": "resend"})).name == "resend"
    with pytest.raises(ValueError):
        create_email_provider(settings.model_copy(update={"email_provider": "nope"}))


async def test_outbox_supersedes_old_blocked_notice_and_keeps_thread_chain(stack):
    e = stack.engine
    t = mk(e)
    e.claim("w", CAPS)
    e.request_clarification(t["id"], "q1")
    e.answer_clarification(t["id"], "a1")
    e.claim("w", CAPS)
    e.request_clarification(t["id"], "q2")

    assert await stack.notifier.process_outbox_once() == 1
    first = stack.provider.sent[0]
    root = f"<task-{t['id']}@todo.test>"
    assert first.in_reply_to == root and first.references == [root]
    assert first.message_id != root
    assert "[AgentTodo][BLOCKED]" in first.subject and t["id"] in first.subject
    assert "answer_clarification" in first.text_body and "q2" in first.text_body
    rows = stack.db.list_outbox()
    assert [o["status"] for o in reversed(rows)] == ["superseded", "sent"]
    assert "q1" in rows[-1]["body"] and "q2" not in rows[-1]["body"]
    assert rows[0]["body"] == first.text_body
    assert any(ev["event_type"] == "notified" for ev in stack.db.list_events(t["id"]))


async def test_stale_blocked_notice_is_audited_once(stack):
    task = mk(stack.engine)
    stack.engine.claim("w", CAPS)
    stack.engine.request_clarification(task["id"], "old question")
    queued = stack.db.list_outbox()[0]

    stack.engine.answer_clarification(task["id"], "already answered")
    assert await stack.notifier.process_outbox_once() == 0
    stale = stack.db.list_outbox()[0]
    assert stale["status"] == "superseded"
    assert stale["superseded_reason"].startswith("status_changed:blocked->")
    assert stale["subject"] == queued["subject"] and stale["body"] == queued["body"]
    events = [e for e in stack.db.list_events(task["id"]) if e["event_type"] == "notification_superseded"]
    assert len(events) == 1 and events[0]["payload"]["outbox_id"] == stale["id"]
    assert await stack.notifier.process_outbox_once() == 0
    assert len([e for e in stack.db.list_events(task["id"]) if e["event_type"] == "notification_superseded"]) == 1


async def test_blocked_round_trip_supersedes_older_revision_and_sends_current_question(stack):
    task = mk(stack.engine)
    stack.engine.claim("w", CAPS)
    stack.engine.request_clarification(task["id"], "first question")
    stack.engine.answer_clarification(task["id"], "answered")
    stack.engine.claim("w", CAPS)
    stack.engine.request_clarification(task["id"], "current question")

    assert await stack.notifier.process_outbox_once() == 1
    rows = {row["id"]: row for row in stack.db.list_outbox()}
    assert rows[1]["status"] == "superseded"
    assert rows[1]["superseded_reason"].startswith("state_reentered:blocked:")
    assert rows[2]["status"] == "sent"
    assert "current question" in stack.provider.sent[0].text_body
    assert "first question" not in stack.provider.sent[0].text_body


async def test_delayed_review_notice_after_done_is_superseded(stack):
    task = mk(stack.engine, notify_policy="digest")
    run_to_in_review(stack, task["id"])
    row = stack.db.list_outbox()[0]
    assert row["state_bound_status"] == "in_review"
    stack.engine.complete_task(task["id"])
    stack.db.update_outbox(row["id"], scheduled_for="2000-01-01T00:00:00+00:00")

    assert await stack.notifier.process_outbox_once() == 0
    stale = stack.db.list_outbox()[0]
    assert stale["status"] == "superseded"
    assert "complete_task" in stale["body"]  # queued snapshot remains available for audit
    assert stale["superseded_reason"].startswith("status_changed:in_review->done")


async def test_active_review_notice_uses_current_task_snapshot(stack):
    task = mk(stack.engine, notify_policy="digest")
    run_to_in_review(stack, task["id"])
    row = stack.db.list_outbox()[0]
    stack.db.update_task(task["id"], result_summary="latest review result")
    stack.db.update_outbox(row["id"], scheduled_for="2000-01-01T00:00:00+00:00")

    assert await stack.notifier.process_outbox_once() == 1
    delivered = stack.db.list_outbox()[0]
    assert delivered["status"] == "sent"
    assert "latest review result" in delivered["body"]


def test_dedup_key_makes_enqueue_idempotent(stack):
    e = stack.engine
    t = mk(e)
    e.claim("w", CAPS)
    e.request_clarification(t["id"], "q")
    blocked = stack.db.get_task(t["id"])
    assert stack.notifier.maybe_enqueue_for_task(blocked, "blocked") is None
    assert len(stack.db.list_outbox()) == 1


async def test_cooldown_suppresses_and_flags_needs_human(stack):
    e = stack.engine
    t = mk(e)
    for i in range(3):
        e.claim("w", CAPS)
        e.request_clarification(t["id"], f"q{i}")
        if i < 2:
            assert await stack.notifier.process_outbox_once() == 1
            e.answer_clarification(t["id"], "a")
    rows = stack.db.list_outbox()
    assert [r["status"] for r in reversed(rows)] == ["sent", "sent", "suppressed"]
    assert stack.db.get_task(t["id"])["needs_human"] is True


@pytest.mark.parametrize("policy", ["on_attention", "never"])
def test_in_review_silent_for_quiet_policies(stack, policy):
    t = mk(stack.engine, notify_policy=policy)
    run_to_in_review(stack, t["id"])
    assert stack.db.get_task(t["id"])["status"] == "in_review"
    assert stack.db.list_outbox() == []


def test_never_policy_silences_even_failures(stack):
    t = mk(stack.engine, notify_policy="never", max_retries=0)
    stack.engine.claim("w", CAPS)
    from shared.models import WorkerFinalizeRequest

    stack.engine.finalize_from_worker(
        t["id"], WorkerFinalizeRequest(worker_id="w", exit_code=1)
    )
    assert stack.db.get_task(t["id"])["status"] == "failed"
    assert stack.db.list_outbox() == []


async def test_failed_email_recovery_matches_terminal_state_rules(stack):
    e = stack.engine
    t = mk(e, max_retries=0)
    e.claim("w", CAPS)
    e.finalize_from_worker(t["id"], WorkerFinalizeRequest(worker_id="w", exit_code=1))
    assert await stack.notifier.process_outbox_once() == 1
    body = stack.provider.sent[0].text_body
    # The advice is for the failed state at send time, which cannot be cancelled.
    assert "Status: failed" in body
    assert "cancel_task" not in body
    assert f"request_rework('{t['id']}', feedback=...)" in body
    assert e.request_rework(t["id"], "Retry using the suggested recovery")["status"] == "queued"


async def test_digest_is_delayed(stack):
    t = mk(stack.engine, notify_policy="digest")
    run_to_in_review(stack, t["id"])
    rows = stack.db.list_outbox()
    assert len(rows) == 1 and rows[0]["status"] == "pending"
    assert await stack.notifier.process_outbox_once() == 0  # not due yet
    stack.db.update_outbox(rows[0]["id"], scheduled_for="2000-01-01T00:00:00.000+00:00")
    assert await stack.notifier.process_outbox_once() == 1


async def test_parent_done_aggregates_into_one_mail_even_after_parent_status_change(stack):
    e = stack.engine
    parent = mk(e, title="parent", allow_subtasks=True)
    s1 = e.create_subtask(parent["id"], TaskCreate(title="s1"))
    s2 = e.create_subtask(parent["id"], TaskCreate(title="s2"))
    assert s1["notify_policy"] == "parent_done"

    e.claim("w", CAPS)  # parent has the lowest id & is claimed first
    e.cancel_task(parent["id"])  # keep the focus on the two subtasks
    e.claim("w", CAPS)
    e.submit_stage_result(s1["id"], "s1 done")
    assert stack.db.list_outbox() == []  # sibling still open
    e.claim("w", CAPS)
    e.submit_stage_result(s2["id"], "s2 done")
    rows = stack.db.list_outbox()
    assert len(rows) == 1
    assert parent["id"] in rows[0]["subject"]
    assert s1["id"] in rows[0]["body"] and s2["id"] in rows[0]["body"]
    assert rows[0]["trigger_event"] == "children_settled"
    assert rows[0]["state_bound_status"] is None
    assert await stack.notifier.process_outbox_once() == 1
    assert stack.db.list_outbox()[0]["status"] == "sent"


@pytest.mark.parametrize("policy,expected", [("parent_done", 1), ("never", 0), ("immediate", 0)])
def test_last_child_cancellation_completes_only_parent_rollup(stack, policy, expected):
    e = stack.engine
    parent = mk(e, title="parent", allow_subtasks=True)
    first = e.create_subtask(parent["id"], TaskCreate(title="first"))
    last = e.create_subtask(parent["id"], TaskCreate(title="last", notify_policy=policy))
    # Explicit policies other than the default parent_done can be configured on
    # existing child tasks. Keep the parent's own running notification silent.
    stack.db.update_task(last["id"], notify_policy=policy)
    assert e.claim("w", CAPS)["id"] == parent["id"]
    assert e.claim("w", CAPS)["id"] == first["id"]
    e.submit_stage_result(first["id"], "ready")
    assert not stack.db.list_outbox()
    e.cancel_task(last["id"], "no longer required")
    rows = stack.db.list_outbox()
    assert len(rows) == expected
    if expected:
        assert rows[0]["task_id"] == parent["id"]
        assert f"{last['id']} [cancelled]" in rows[0]["body"]
        assert stack.notifier.maybe_enqueue_for_task(stack.db.get_task(last["id"]), "cancelled") is None
        assert len(stack.db.list_outbox()) == 1


def test_followup_proposals_listed_in_review_mail(stack):
    e = stack.engine
    t = mk(e)
    e.claim("w", CAPS)
    p = e.propose_followup_task(t["id"], TaskCreate(title="fix the flaky test"))
    e.submit_stage_result(t["id"], "done")
    body = stack.db.list_outbox()[0]["body"]
    assert p["id"] in body and "fix the flaky test" in body
    assert "complete_task" in body


async def test_send_failure_marks_row_failed(stack):
    class Boom:
        name = "boom"

        async def send(self, msg):
            raise RuntimeError("smtp down")

    stack.notifier.provider = Boom()
    t = mk(stack.engine)
    stack.engine.claim("w", CAPS)
    stack.engine.request_clarification(t["id"], "q")
    assert await stack.notifier.process_outbox_once() == 0
    row = stack.db.list_outbox()[0]
    assert row["status"] == "failed" and "smtp down" in row["error"]


@pytest.mark.parametrize("failure", ["permanent", "retryable", "exception", "resend_exception"])
async def test_mail_failure_emits_traceable_metadata_event(stack, failure):
    class FailingProvider:
        name = "resend" if failure == "resend_exception" else "fixture"

        async def send(self, message):
            if "exception" in failure:
                raise RuntimeError("fixture diagnostic must stay out of event content")
            return SendResult(provider=self.name, ok=False, error="fixture diagnostic",
                              retryable=failure == "retryable")

    stack.notifier.provider = FailingProvider()
    task = mk(stack.engine)
    stack.engine.claim("w", CAPS)
    stack.engine.request_clarification(task["id"], "Need a decision")
    before = stack.db.last_event_id(task["id"])
    assert await stack.notifier.process_outbox_once() == 0
    outbox = stack.db.list_outbox()[0]
    retry = failure in {"retryable", "resend_exception"}
    assert outbox["status"] == ("pending" if retry else "failed")
    events = [event for event in stack.db.list_events(task["id"]) if event["id"] > before]
    assert len(events) == 1
    event = events[0]
    assert event["event_type"] == ("notification_retry" if retry else "notification_failed")
    assert event["actor"] == "system"
    assert event["payload"] == {"outbox_id": outbox["id"], "provider": FailingProvider.name,
                                "next_attempt_at": outbox["scheduled_for"] if retry else None}
    assert "fixture diagnostic" not in event["content"]
    assert stack.db.get_task(task["id"])["status"] == "blocked"
    assert await stack.notifier.process_outbox_once() == 0
    assert stack.db.last_event_id(task["id"]) == event["id"]


def test_human_attention_note_does_not_invent_a_retry_limit_reason(stack):
    task = mk(stack.engine)
    stack.engine.claim("w", CAPS)
    stack.engine.request_clarification(task["id"], "A decision is required")
    stack.db.update_task(task["id"], needs_human=True)
    _, body = stack.notifier._render(stack.db.get_task(task["id"]), "blocked", None)
    assert "flagged for human attention" in body
    assert "auto-retry limit reached" not in body


def test_mail_identifies_snapshot_dashboard_and_truncated_report(stack):
    task = mk(stack.engine)
    stack.engine.claim("w", CAPS)
    stack.engine.submit_stage_result(task["id"], "Report " + "x" * 1300)
    body = stack.db.list_outbox()[0]["body"]
    current = stack.db.get_task(task["id"])
    assert f"Recorded at: {current['updated_at']}" in body
    assert f"Dashboard: {stack.settings.hub_public_url} (search {task['id']})" in body
    assert "[Summary truncated; read the full report" in body
