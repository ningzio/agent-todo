"""TaskEngine enforces worker push checkpoints without changing settled states."""
from __future__ import annotations

import pytest

from shared.models import PushCheckpoint, TaskCreate, WorkerFinalizeRequest


def claim_code(stack, **kwargs):
    task = stack.engine.create_task(TaskCreate(title="code delivery", repo="app", **kwargs))
    claimed = stack.engine.claim("worker", ["codex"], finalize_push_check=True)
    assert claimed["id"] == task["id"]
    return claimed


def finalize_request(task, **kwargs):
    stage = task["current_stage"]
    args = dict(worker_id="worker", stage=stage,
                stage_attempt_id=task["session_refs"][stage]["claim_id"],
                artifacts={"commit_sha": "a" * 40},
                push_checkpoint=PushCheckpoint(branch_name=f"agent/{task['id']}",
                                               local_sha="a" * 40, remote_sha="a" * 40))
    args.update(kwargs)
    return WorkerFinalizeRequest(**args)


@pytest.mark.parametrize("invalid", ["absent", "missing_remote", "wrong_sha", "wrong_branch", "wrong_artifact", "error"])
def test_code_finalize_blocks_missing_or_invalid_checkpoint(stack, invalid):
    task = claim_code(stack)
    req = finalize_request(task)
    if invalid == "absent":
        req.push_checkpoint = None
    elif invalid == "missing_remote":
        req.push_checkpoint.remote_sha = None
    elif invalid == "wrong_sha":
        req.push_checkpoint.remote_sha = "b" * 40
    elif invalid == "wrong_branch":
        req.push_checkpoint.branch_name = "main"
    elif invalid == "wrong_artifact":
        req.artifacts["commit_sha"] = "b" * 40
    else:
        req.push_checkpoint.error = "git push failed (exit_code=1)"
    out = stack.engine.finalize_from_worker(task["id"], req)
    assert out["status"] == "blocked"
    assert out["needs_human"] is True
    assert out["retry_count"] == 0
    assert out["locked_by_worker_id"] is None and out["lease_expires_at"] is None
    event = next(e for e in stack.db.list_events(task["id"]) if e["event_type"] == "finalize_push_failed")
    assert event["content"] == out["blocking_question"]
    assert event["payload"]["branch_name"] == f"agent/{task['id']}"
    assert event["payload"]["attempt_id"] == req.stage_attempt_id
    assert "finalize_push_failed" in {e["event_type"] for e in stack.engine.my_task_context(task["id"])["history"]}
    assert "BLOCKED" in stack.db.list_outbox()[0]["subject"]


def test_pending_report_advances_once_only_after_matching_worker_checkpoint(stack):
    task = claim_code(stack, workflow_type="dev_review")
    tid = task["id"]
    claim_id = task["session_refs"]["dev"]["claim_id"]
    report = "Complete report\n" * 5000
    pending = stack.engine.submit_stage_result(tid, report, attempt_id=claim_id)
    assert pending["status"] == "running"
    assert stack.engine.claim("reviewer", ["antigravity"]) is None
    assert not stack.db.list_outbox()
    req = finalize_request(task, summary="short worker fallback")
    after = stack.engine.finalize_from_worker(tid, req)
    assert (after["status"], after["current_stage"]) == ("queued", "review")
    assert after["result_summary"] == report
    assert after["stage_history"][-1]["summary"] == report
    assert after["session_refs"]["dev"]["pending_submission"] is None
    reviewer = stack.engine.claim("reviewer", ["antigravity"])
    assert reviewer["id"] == tid
    # A duplicate developer finalize must not affect the running reviewer.
    duplicate = stack.engine.finalize_from_worker(tid, req)
    assert duplicate["status"] == "running" and duplicate["locked_by_worker_id"] == "reviewer"
    completed = [e for e in stack.db.list_events(tid) if e["event_type"] == "stage_completed"]
    assert len(completed) == 1 and completed[0]["content"] == f"[dev] {report}"
    stack.engine.submit_stage_result(tid, "review approved", verdict="approved")
    assert stack.db.get_task(tid)["status"] == "in_review"


@pytest.mark.parametrize("attempt", ["matching", "omitted", "stale"])
@pytest.mark.parametrize("exit_code", [0, 1])
def test_legacy_dev_finalizer_after_review_claim_preserves_review(stack, attempt, exit_code):
    task = stack.engine.create_task(TaskCreate(title="late dev publish", repo="app", workflow_type="dev_review"))
    tid = task["id"]
    developer = stack.engine.claim("developer", ["codex"])
    claim_id = developer["session_refs"]["dev"]["claim_id"]
    # Old workers submit immediately, then publish after another node claims review.
    stack.engine.submit_stage_result(tid, "dev report", attempt_id=claim_id)
    reviewer = stack.engine.claim("reviewer", ["antigravity"])
    stack.engine.report_progress(tid, "review in progress")
    before = stack.db.get_task(tid)
    artifacts = {"branch_name": f"agent/{tid}", "commit_sha": "a" * 40, "pushed": True}
    request = WorkerFinalizeRequest(
        worker_id="developer", stage="dev", exit_code=exit_code,
        stage_attempt_id=claim_id if attempt == "matching" else "stale" if attempt == "stale" else None,
        summary="late adapter summary", session_ref={"thread_id": "dev-thread"},
        artifacts=artifacts,
    )
    after = stack.engine.finalize_from_worker(tid, request)
    for field in ("status", "current_stage", "locked_by_worker_id", "lease_expires_at",
                  "result_summary", "retry_count", "agent_seen_at", "last_agent_activity_at"):
        assert after[field] == before[field]
    assert after["session_refs"]["review"] == reviewer["session_refs"]["review"]
    assert after["stage_history"][-1] == before["stage_history"][-1]
    assert not stack.db.list_outbox()
    event = stack.db.list_events(tid)[-1]
    assert event["event_type"] == "finalized"
    if attempt == "stale":
        assert after == before
        assert event["payload"]["ignored"] is True
    else:
        assert after["session_refs"]["dev"]["thread_id"] == "dev-thread"
        assert after["stage_history"][0]["artifacts"] == artifacts
        assert "state already 'running'" in event["content"]


@pytest.mark.parametrize("missing_attempt", [False, True])
def test_old_finalize_cannot_release_reclaimed_code_attempt(stack, missing_attempt):
    first = claim_code(stack)
    tid = first["id"]
    stack.engine.request_clarification(tid, "pause before delivery")
    stack.engine.answer_clarification(tid, "continue")
    second = stack.engine.claim("worker", ["codex"], finalize_push_check=True)
    second_id = second["session_refs"]["execute"]["claim_id"]
    assert second["session_refs"]["execute"]["pending_submission"] is None
    stack.engine.submit_stage_result(tid, "new report", attempt_id=second_id)
    req = finalize_request(first, stage_attempt_id=None if missing_attempt else first["session_refs"]["execute"]["claim_id"])
    before = stack.db.get_task(tid)
    stack.engine.finalize_from_worker(tid, req)
    after = stack.db.get_task(tid)
    assert after == before
    assert stack.db.list_events(tid)[-1]["content"].startswith("ignored stale finalizer")
    assert stack.engine.finalize_from_worker(tid, finalize_request(second))["status"] == "in_review"


@pytest.mark.parametrize("settled", ["blocked", "cancelled"])
def test_push_failure_never_overwrites_an_agent_or_human_state_change(stack, settled):
    task = claim_code(stack)
    tid = task["id"]
    stack.engine.submit_stage_result(tid, "submitted report")
    if settled == "blocked":
        stack.engine.request_clarification(tid, "need a user decision")
    else:
        stack.engine.cancel_task(tid)
    req = finalize_request(task, exit_code=1)
    req.push_checkpoint.error = "git push failed (exit_code=1)"
    out = stack.engine.finalize_from_worker(tid, req)
    assert out["status"] == settled
    if settled == "blocked":
        assert out["blocking_question"] == "need a user decision"
    assert not any(e["event_type"] == "finalize_push_failed" for e in stack.db.list_events(tid))


@pytest.mark.parametrize("repo,workflow", [(None, "simple"), (None, "research"), ("app", "research")])
def test_branchless_submission_keeps_existing_behavior(stack, repo, workflow):
    task = stack.engine.create_task(TaskCreate(title="report", repo=repo, workflow_type=workflow))
    claimed = stack.engine.claim("worker", ["codex", "antigravity"], finalize_push_check=True)
    assert claimed["id"] == task["id"]
    stage = claimed["current_stage"]
    assert not claimed["session_refs"][stage]["push_check_required"]
    submitted = stack.engine.submit_stage_result(task["id"], "research conclusions")
    assert submitted["status"] == "in_review"
    out = stack.engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="worker", stage=stage, exit_code=0,
    ))
    assert out["status"] == "in_review"
    assert out["result_summary"] == "research conclusions"
