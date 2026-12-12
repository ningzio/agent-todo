"""Reconstruct lifecycle state from versioned metadata, without parsing prose."""
import json
from datetime import timedelta

from server.db import iso, now_dt
from server.event_bus import public_event
from shared.models import TaskCreate


def lifecycle(stack, workflow="simple"):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="private title", workflow_type=workflow, notify_policy="never"))
    tid = task["id"]
    first = engine.claim("worker", ["codex", "antigravity"])
    attempt = first["session_refs"][first["current_stage"]]["claim_id"]
    engine.request_clarification(tid, "private question", attempt_id=attempt)
    engine.answer_clarification(tid, "private answer")
    engine.claim("worker", ["codex", "antigravity"])
    engine.submit_stage_result(tid, "private report")
    if workflow == "dev_review":
        engine.claim("reviewer", ["codex", "antigravity"])
        engine.submit_stage_result(tid, "private review", verdict="approved")
    engine.complete_task(tid)
    return tid, attempt


def test_lifecycle_has_an_unbroken_transition_chain_and_attempt_ids(stack):
    tid, attempt = lifecycle(stack)
    events = stack.db.list_events(tid, 100)
    transitions = [event["payload"]["transition"] for event in events if "transition" in event["payload"]]
    assert transitions, "new events need structured lifecycle metadata"
    changes = [t for t in transitions if t["from_status"] != t["to_status"] or t["from_stage"] != t["to_stage"]]
    assert [(t["from_status"], t["to_status"]) for t in changes] == [
        (None, "queued"), ("queued", "running"), ("running", "blocked"),
        ("blocked", "queued"), ("queued", "running"), ("running", "in_review"), ("in_review", "done"),
    ]
    claimed = next(e for e in events if e["event_type"] == "claimed")
    assert claimed["payload"]["attempt_id"] == attempt
    blocked = next(t for t in transitions if t["to_status"] == "blocked")
    assert blocked["attempt_id"] == attempt
    assert blocked["next_owner"] == {"kind": "orchestrator"}
    assert changes[-1]["next_owner"] == {"kind": "none"}
    assert all(t["schema_version"] == 1 for t in transitions)


def test_stage_change_describes_both_stages_and_next_executor(stack):
    tid, _ = lifecycle(stack, "dev_review")
    advance = next(e for e in stack.db.list_events(tid, 100) if e["event_type"] == "stage_advanced")
    transition = advance["payload"]["transition"]
    assert transition["from_stage"] == "dev" and transition["to_stage"] == "review"
    assert (transition["from_status"], transition["to_status"]) == ("running", "queued")
    assert transition["next_owner"] == {"kind": "executor", "executor": "antigravity"}
    assert transition["attempt_id"]


def test_retry_cancel_and_draft_approval_have_structured_transitions(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="proposal", draft=True))
    tid = task["id"]
    engine.approve_proposal(tid)
    engine.claim("worker", ["codex"])
    stack.db.update_task(tid, lease_expires_at=iso(now_dt() - timedelta(seconds=1)))
    engine.reclaim_expired_leases()
    engine.cancel_task(tid)
    changes = [e["payload"]["transition"] for e in stack.db.list_events(tid, 100) if "transition" in e["payload"]]
    assert [(t["from_status"], t["to_status"]) for t in changes] == [
        (None, "draft"), ("draft", "queued"), ("queued", "running"), ("running", "queued"), ("queued", "cancelled"),
    ]


def test_transition_sse_is_allowlisted_and_legacy_events_stay_compatible(stack):
    tid, _ = lifecycle(stack)
    blocked = next(e for e in stack.db.list_events(tid, 100) if e["event_type"] == "clarification_requested")
    blocked["payload"]["transition"]["private"] = "private metadata"
    wire = public_event(blocked)
    assert wire["payload"]["transition"]["from_status"] == "running"
    assert wire["payload"]["transition"]["to_status"] == "blocked"
    serialized = json.dumps(wire)
    assert "private" not in serialized and "attempt_id" not in serialized and "worker_id" not in serialized
    legacy = {**blocked, "payload": {}}
    assert public_event(legacy)["payload"] == {"source_event_type": "clarification_requested"}


def test_transition_events_rollback_with_task_state(stack):
    task = stack.engine.create_task(TaskCreate(title="rollback"))
    before = stack.db.list_events(task["id"])
    try:
        with stack.db.transaction():
            stack.engine.cancel_task(task["id"])
            raise RuntimeError("rollback")
    except RuntimeError:
        pass
    assert stack.db.get_task(task["id"])["status"] == "queued"
    assert stack.db.list_events(task["id"]) == before
