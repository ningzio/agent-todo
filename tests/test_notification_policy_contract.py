"""Email policy does not grant, disable, aggregate or acknowledge Dot work."""
from datetime import timedelta

import pytest

from server.db import iso, now_dt
from shared.models import TaskCreate, WorkerFinalizeRequest


@pytest.mark.parametrize("policy,mail_count", [("immediate", 1), ("on_attention", 0), ("never", 0)])
def test_review_email_and_dot_are_independent_consumers(stack, policy, mail_count):
    engine = stack.engine
    engine.dot.grant("dot", "agent-todo", True)
    engine.dot.subscribe("dot", "dot", "agent-todo", "task.review_ready", iso(now_dt() + timedelta(hours=1)))
    task = engine.create_task(TaskCreate(title="review channels", repo="agent-todo", notify_policy=policy))
    engine.claim("worker", ["codex"])
    ready = engine.submit_stage_result(task["id"], "ready")
    assert len(stack.db.list_outbox()) == mail_count
    rows = engine.dot.rows("SELECT * FROM dot_event_outbox WHERE task_id=?", (task["id"],))
    assert len(rows) == 1 and rows[0]["event_name"] == "task.review_ready"
    assert ready["status"] == "in_review" and ready["review_entry_id"]


async def test_legacy_digest_keeps_two_tasks_as_two_deferred_emails(stack):
    tasks = []
    for title in ("first", "second"):
        task = stack.engine.create_task(TaskCreate(title=title, notify_policy="digest"))
        tasks.append(task["id"])
        stack.engine.claim("worker", ["codex"])
        stack.engine.submit_stage_result(task["id"], "ready")
    assert await stack.notifier.process_outbox_once() == 0
    for row in stack.db.list_outbox():
        assert row["cooldown_exempt"]
        stack.db.update_outbox(row["id"], scheduled_for=iso(now_dt() - timedelta(seconds=1)))
    assert await stack.notifier.process_outbox_once() == 2
    assert len(stack.provider.sent) == 2
    assert all(sum(tid in message.subject for message in stack.provider.sent) == 1 for tid in tasks)


def test_never_email_leaves_failure_and_audit_visible(stack):
    task = stack.engine.create_task(TaskCreate(title="silent email", notify_policy="never", max_retries=0))
    stack.engine.claim("worker", ["codex"])
    failed = stack.engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(worker_id="worker", exit_code=1))
    assert failed["status"] == "failed" and failed["needs_human"]
    assert stack.db.list_outbox() == []
    assert "failed" in {e["event_type"] for e in stack.db.list_events(task["id"])}
