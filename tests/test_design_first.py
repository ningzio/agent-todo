from __future__ import annotations

import base64

import pytest

from server.engine import EngineError
from shared.models import AttachmentUpload, TaskCreate, WorkerFinalizeRequest


def design_task(stack, **kwargs):
    return stack.engine.create_task(TaskCreate(
        title="Design a task page", workflow_type="design_first", **kwargs
    ))


def finalize(stack, tid, **kwargs):
    task = stack.db.get_task(tid)
    stage = kwargs.get("stage") or task["current_stage"]
    kwargs.setdefault("stage_attempt_id", task["session_refs"].get(stage, {}).get("claim_id"))
    return stack.engine.finalize_from_worker(tid, WorkerFinalizeRequest(**kwargs))


def finish_design(stack, tid, summary="Design v1", filename="design.html"):
    claimed = stack.engine.claim("designer", ["codex", "design-host"])
    assert claimed["id"] == tid and claimed["current_stage"] == "design"
    return stack.engine.submit_stage_result(tid, summary, {
        "output_files": [f"/scratch/{tid}/design/{filename}"],
        # Even incorrectly reported design checkout metadata stays stage scoped.
        "branch_name": "design-only", "commit_sha": "design-sha",
    }, attachments=[AttachmentUpload(
        filename=filename, media_type="text/html",
        content_base64=base64.b64encode(summary.encode()).decode(),
    )])


@pytest.mark.parametrize("include_review", [False, True])
def test_design_first_full_path_and_final_human_acceptance(stack, include_review):
    e = stack.engine
    task = design_task(stack, include_review=include_review, required_capabilities=["design-host"])
    tid = task["id"]
    assert task["permission_mode"] == "readonly" and task["stage_executor"] == "codex"
    assert e.claim("developer", ["codex"]) is None
    gate = finish_design(stack, tid)
    assert (gate["status"], gate["current_stage"], gate["stage_executor"]) == ("in_review", "design_review", "human")
    assert gate["locked_by_worker_id"] is None and gate["lease_expires_at"] is None
    assert gate["artifacts"] == {}
    assert e.claim("developer", ["codex", "antigravity", "human", "design-host"]) is None
    assert e.claim("other-worker", ["codex", "antigravity"]) is None
    with pytest.raises(EngineError, match="approve_design"):
        e.complete_task(tid)
    with pytest.raises(EngineError, match="request_design_rework"):
        e.request_rework(tid, "do more")
    with pytest.raises(EngineError, match="expected running"):
        e.submit_stage_result(tid, "skip the gate")

    approved = e.approve_design(tid, actor="admin")
    assert (approved["status"], approved["current_stage"]) == ("queued", "develop")
    assert approved["permission_mode"] == "workspace-write"
    assert approved["stage_executor"] == "codex"
    context = e.my_task_context(tid)
    assert context["design"]["approved_by"] == "admin"
    approval = approved["session_refs"]["design_review"]
    assert len(approval["approved_manifest_sha256"]) == 64
    assert approval["human_principal_agent_id"] == "human-ning"
    assert approval["human_principal_source"] == "authenticated_dashboard_session"
    assert context["design"]["design"]["summary"] == "Design v1"
    assert len(context["design"]["design"]["attachment_ids"]) == 1
    # Machine pins affect only design, not develop or its review.
    assert e.claim("developer", ["codex"])["current_stage"] == "develop"
    development = {"branch_name": f"agent/{tid}", "commit_sha": "dev-sha", "output_files": ["/scratch/develop/test.log"]}
    after = e.submit_stage_result(tid, "Implemented approved design", development)
    if include_review:
        assert (after["status"], after["current_stage"]) == ("queued", "review")
        assert after["stage_executor"] == "antigravity" and after["permission_mode"] == "readonly"
        assert e.claim("reviewer", ["antigravity"])["current_stage"] == "review"
        after = e.submit_stage_result(tid, "Reviewed", verdict="approved")
    assert after["status"] == "in_review" and after["current_stage"] != "design_review"
    assert after["artifacts"] == development
    assert e.claim("any", ["codex", "antigravity"]) is None
    assert e.complete_task(tid)["status"] == "done"


def test_design_rework_resets_only_design_and_approval_context(stack):
    e = stack.engine
    task = design_task(stack, include_review=True)
    tid = task["id"]
    gate = finish_design(stack, tid)
    first_attempt = gate["session_refs"]["design"]["claim_id"]
    finalize(stack, tid,
        worker_id="designer", stage="design", session_ref={"thread_id": "old-design"},
        artifacts={"output_files": ["/scratch/design/screenshot.png"]},
    )
    artifacts_before = stack.db.get_task(tid)["artifacts"]
    old_attachment = gate["session_refs"]["design"]["attachment_ids"][0]
    with pytest.raises(EngineError, match="feedback is required"):
        e.request_design_rework(tid, " \n ")
    rework = e.request_design_rework(tid, "Make the primary action clear")
    assert (rework["status"], rework["current_stage"]) == ("queued", "design")
    assert rework["session_refs"] == {}
    assert rework["retry_count"] == rework["review_round"] == 0
    assert rework["artifacts"] == artifacts_before
    assert rework["result_summary"] is None
    assert e.my_task_context(tid)["history"][-1]["content"] == "Make the primary action clear"
    # A finalizer still exiting after the decision cannot resurrect its old session.
    finalize(stack, tid,
        worker_id="designer", stage="design", session_ref={"thread_id": "old-design"},
        artifacts={"commit_sha": "old-design-sha"}, stage_attempt_id=first_attempt,
    )
    assert stack.db.get_task(tid)["session_refs"] == {}
    gate2 = finish_design(stack, tid, "Design v2", "design-v2.html")
    assert gate2["current_stage"] == "design_review"
    assert len(e.list_attachments(tid)) == 2  # rejected design remains in history
    new_ids = gate2["session_refs"]["design"]["attachment_ids"]
    assert len(new_ids) == 1 and old_attachment not in new_ids
    approved = e.approve_design(tid, actor="admin")
    assert approved["session_refs"]["design_review"]["design"]["summary"] == "Design v2"
    assert approved["artifacts"] == artifacts_before == {}


@pytest.mark.parametrize("stage", ["design_review", "develop", "review"])
def test_claim_guard_refuses_unapproved_stages_even_if_queued(stack, stage):
    task = design_task(stack, include_review=True)
    stack.db.update_task(task["id"], current_stage=stage, stage_executor="codex")
    before = stack.engine.task_detail(task["id"])
    assert stack.engine.claim("worker", ["codex", "antigravity", "human"]) is None
    assert stack.engine.task_detail(task["id"]) == before


@pytest.mark.parametrize("operation", ["approve_design", "request_design_rework"])
@pytest.mark.parametrize("state", ["initial", "design-running", "develop", "final", "cancelled", "simple"])
def test_design_decisions_reject_wrong_stage_without_mutation(stack, operation, state):
    e = stack.engine
    task = e.create_task(TaskCreate(title="Simple")) if state == "simple" else design_task(stack)
    tid = task["id"]
    if state == "design-running":
        e.claim("designer", ["codex"])
    if state in {"develop", "final"}:
        finish_design(stack, tid)
        e.approve_design(tid, actor="admin")
        if state == "final":
            e.claim("developer", ["codex"])
            e.submit_stage_result(tid, "implemented")
    if state == "cancelled":
        finish_design(stack, tid)
        e.cancel_task(tid)
    before = e.task_detail(tid)
    with pytest.raises(EngineError):
        if operation == "approve_design":
            e.approve_design(tid)
        else:
            e.request_design_rework(tid, "revise")
    assert e.task_detail(tid) == before


def test_review_rework_and_retry_preserve_approved_design_and_develop(stack):
    e = stack.engine
    task = design_task(stack, include_review=True, max_retries=0, max_review_rounds=1)
    tid = task["id"]
    finish_design(stack, tid)
    approved = e.approve_design(tid, actor="admin")["session_refs"]["design_review"]
    e.claim("developer", ["codex"])
    finalize(stack, tid,
        worker_id="developer", stage="develop", summary="Implemented", session_ref={"thread_id": "dev-session"},
        artifacts={"branch_name": f"agent/{tid}", "commit_sha": "dev-sha"},
    )
    dev_ref = stack.db.get_task(tid)["session_refs"]["develop"]
    e.claim("reviewer", ["antigravity"])
    rework = e.submit_stage_result(tid, "Fix empty state", verdict="changes_requested")
    assert rework["current_stage"] == "develop" and rework["review_round"] == 1
    assert rework["session_refs"]["design_review"] == approved
    resumed = e.claim("developer", ["codex"])["session_refs"]["develop"]
    assert {k: v for k, v in resumed.items() if k != "claim_id"} == {k: v for k, v in dev_ref.items() if k != "claim_id"}
    dev_ref = resumed
    e.submit_stage_result(tid, "Fixed empty state")
    e.claim("reviewer", ["antigravity"])
    finalize(stack, tid, worker_id="reviewer", stage="review", exit_code=1)
    retried = e.retry_review(tid)
    assert retried["current_stage"] == "review" and retried["review_round"] == 1
    assert retried["session_refs"]["develop"] == dev_ref
    assert retried["session_refs"]["design_review"] == approved
    e.claim("reviewer", ["antigravity"])
    blocked = e.submit_stage_result(tid, "Needs another fix", verdict="changes_requested")
    assert blocked["status"] == "blocked" and blocked["current_stage"] == "review"
    e.retry_review(tid)
    e.claim("reviewer", ["antigravity"])
    final = e.submit_stage_result(tid, "Reviewed", verdict="approved")
    assert final["status"] == "in_review"
    reworked = e.request_rework(tid, "Acceptance feedback")
    assert reworked["current_stage"] == "develop"
    assert reworked["session_refs"]["design_review"] == approved


def test_worker_fallback_stops_at_gate_and_late_design_exit_cannot_advance_develop(stack):
    e = stack.engine
    task = design_task(stack)
    tid = task["id"]
    e.claim("designer", ["codex"])
    gate = finalize(stack, tid,
        worker_id="designer", stage="design", summary="Design fallback",
        artifacts={"output_files": ["/scratch/design.html"]},
    )
    assert gate["current_stage"] == "design_review" and gate["status"] == "in_review"
    assert e.claim("developer", ["codex"]) is None
    e.approve_design(tid, actor="admin")
    e.claim("developer", ["codex"])
    still_running = finalize(stack, tid,
        worker_id="designer", stage="design", summary="Late design output",
        artifacts={"branch_name": "design-branch", "commit_sha": "design-sha"},
    )
    assert still_running["current_stage"] == "develop" and still_running["status"] == "running"
    assert still_running["locked_by_worker_id"] == "developer"
    assert still_running["result_summary"] == "Design fallback"
    assert still_running["artifacts"] == {}


@pytest.mark.parametrize("attempt_id", [None, "old-claim"])
def test_stale_design_finalizer_cannot_complete_a_new_running_design(stack, attempt_id):
    e = stack.engine
    task = design_task(stack)
    tid = task["id"]
    gate = finish_design(stack, tid)
    previous_id = gate["session_refs"]["design"]["claim_id"]
    e.request_design_rework(tid, "Revise")
    claimed = e.claim("designer", ["codex"])
    current_id = claimed["session_refs"]["design"]["claim_id"]
    assert current_id != previous_id
    result = finalize(stack, tid, worker_id="designer", stage="design", summary="Old design done",
                      stage_attempt_id=previous_id if attempt_id else None,
                      session_ref={"thread_id": "old-session"}, artifacts={"commit_sha": "old-sha"})
    assert result == claimed
    assert stack.db.list_events(tid)[-1]["payload"]["ignored"] is True


@pytest.mark.parametrize("policy,expected", [("immediate", 1), ("on_attention", 1), ("parent_done", 1), ("digest", 1), ("never", 0)])
async def test_design_gate_notification_policy_and_delivery(stack, policy, expected):
    task = design_task(stack, notify_policy=policy)
    gate = finish_design(stack, task["id"])
    rows = stack.db.list_outbox()
    assert len(rows) == expected
    if rows:
        row = rows[0]
        assert row["trigger_event"] == "design_review"
        assert "DESIGN_REVIEW" in row["subject"] and "待设计审批" in row["subject"]
        assert "approve_design" in row["body"] and "request_design_rework" in row["body"]
        assert "complete_task" not in row["body"]
        assert stack.notifier.maybe_enqueue_for_task(gate, "design_review") is None
        assert len(stack.db.list_outbox()) == 1
        assert await stack.notifier.process_outbox_once() == (0 if policy == "digest" else 1)
        if policy != "digest":
            assert stack.provider.sent[0].message_id == f"<task-{task['id']}@todo.test>"


async def test_design_gate_rework_mail_thread_and_cooldown(stack):
    e = stack.engine
    task = design_task(stack)
    tid = task["id"]
    for i in range(3):
        finish_design(stack, tid, f"Design v{i}")
        if i < 2:
            assert await stack.notifier.process_outbox_once() == 1
            e.request_design_rework(tid, "Revise layout")
    rows = list(reversed(stack.db.list_outbox()))
    assert [r["status"] for r in rows] == ["sent", "sent", "suppressed"]
    assert rows[1]["in_reply_to"] == rows[0]["message_id"]
    assert rows[1]["message_id"] != rows[0]["message_id"]
    assert e.task_detail(tid)["task"]["needs_human"] is True
    assert await stack.notifier.process_outbox_once() == 0
    assert len(stack.provider.sent) == 2


def test_design_gate_child_wakes_without_waiting_for_parent_rollup(stack):
    e = stack.engine
    parent = e.create_task(TaskCreate(title="Parent", allow_subtasks=True))
    child = e.create_subtask(parent["id"], TaskCreate(title="Child", workflow_type="design_first"))
    sibling = e.create_subtask(parent["id"], TaskCreate(title="Sibling"))
    e.cancel_task(parent["id"])
    finish_design(stack, child["id"])
    assert stack.db.list_outbox()[0]["task_id"] == child["id"]
    e.claim("worker", ["codex"])
    e.submit_stage_result(sibling["id"], "Sibling done")
    assert len(stack.db.list_outbox()) == 1  # the design gate is not settled
