from __future__ import annotations

import pytest

from server.engine import EngineError
from shared.models import TaskCreate, WorkerFinalizeRequest, WorkerProgressRequest, WorkflowType

CAPS_ALL = ["codex", "antigravity", "macos"]


def mk(engine, **kw):
    kw.setdefault("title", "t")
    return engine.create_task(TaskCreate(**kw))


def claim(engine, worker="mac", caps=None):
    return engine.claim(worker, caps or CAPS_ALL)


def test_dev_review_happy_path(stack):
    e = stack.engine
    t = mk(e, title="feat", workflow_type=WorkflowType.DEV_REVIEW, repo="r")
    assert t["status"] == "queued" and t["current_stage"] == "dev"
    assert t["stage_executor"] == "codex"

    got = claim(e)
    assert got["id"] == t["id"] and got["status"] == "running"
    assert got["session_refs"]["dev"]["worker_id"] == "mac"

    e.submit_stage_result(t["id"], "done dev", {"branch_name": "agent/T-1"})
    after = stack.db.get_task(t["id"])
    assert after["status"] == "queued" and after["current_stage"] == "review"
    assert after["stage_executor"] == "antigravity"
    assert after["permission_mode"] == "readonly"
    assert stack.db.list_outbox() == []  # silent between stages

    claim(e)
    e.submit_stage_result(t["id"], "lgtm", verdict="approved")
    final = stack.db.get_task(t["id"])
    assert final["status"] == "in_review"
    outbox = stack.db.list_outbox()
    assert len(outbox) == 1 and "IN_REVIEW" in outbox[0]["subject"]

    with pytest.raises(EngineError, match="pr_state=merged"):
        e.complete_task(t["id"], "ok")
    stack.settings.github_repos["r"] = "example/r"
    e.set_task_pr(t["id"], 1, "merged")
    e.complete_task(t["id"], "ok")
    assert stack.db.get_task(t["id"])["status"] == "done"


def test_retry_review_requeues_only_review_and_preserves_dev(stack):
    e = stack.engine
    t = mk(e, workflow_type=WorkflowType.DEV_REVIEW, max_retries=0,
           required_capabilities=["server-ops"])
    tid = t["id"]
    branch = f"agent/{tid}"
    commit = "abc123"

    claim(e, "dev-worker", ["codex", "server-ops"])
    e.submit_stage_result(
        tid, "dev completed", {"branch_name": branch, "commit_sha": commit}
    )
    # Worker finalization records the published checkout identity after the
    # dev result has already advanced the task into review.
    e.finalize_from_worker(
        tid,
        WorkerFinalizeRequest(
            worker_id="dev-worker",
            stage="dev",
            exit_code=0,
            session_ref={"executor": "codex", "thread_id": "dev-session"},
            artifacts={"branch_name": branch, "commit_sha": commit},
        ),
    )
    before_failure = stack.db.get_task(tid)
    assert before_failure["session_refs"]["dev"]["branch_name"] == branch
    assert before_failure["session_refs"]["dev"]["commit_sha"] == commit
    dev_ref = before_failure["session_refs"]["dev"].copy()
    artifacts = before_failure["artifacts"].copy()

    claim(e, "review-worker", ["antigravity"])
    e.finalize_from_worker(
        tid,
        WorkerFinalizeRequest(
            worker_id="review-worker",
            stage="review",
            exit_code=1,
            summary="User location is not supported",
            session_ref={"executor": "antigravity", "session_id": "failed-review"},
        ),
    )
    failed = stack.db.get_task(tid)
    assert failed["status"] == "failed" and failed["current_stage"] == "review"
    assert failed["review_round"] == 0 and failed["retry_count"] == 1

    queued = e.retry_review(tid)
    assert queued["status"] == "queued" and queued["current_stage"] == "review"
    assert queued["stage_executor"] == "antigravity"
    assert queued["permission_mode"] == "readonly"
    assert queued["retry_count"] == 0 and queued["review_round"] == 0
    assert queued["needs_human"] is False and queued["finished_at"] is None
    assert queued["session_refs"]["dev"] == dev_ref
    assert "review" not in queued["session_refs"]  # next run starts a fresh session
    assert queued["artifacts"] == artifacts
    retry_event = stack.db.list_events(tid)[-1]
    assert retry_event["event_type"] == "stage_retried"
    assert retry_event["payload"]["stage"] == "review"
    assert retry_event["payload"]["review_round"] == 0

    assert e.claim("dev-worker", ["codex", "server-ops"]) is None
    claimed = claim(e, "mac-review", ["antigravity"])
    assert claimed["id"] == tid and claimed["current_stage"] == "review"
    assert claimed["session_refs"]["dev"] == dev_ref
    assert claimed["required_capabilities"] == ["server-ops"]
    assert sum(
        "stage=dev" in event["content"]
        for event in stack.db.list_events(tid)
        if event["event_type"] == "claimed"
    ) == 1
    assert any(
        item["event_type"] == "stage_retried"
        for item in e.my_task_context(tid)["history"]
    )


@pytest.mark.parametrize("workflow", [WorkflowType.SIMPLE, WorkflowType.RESEARCH])
def test_retry_review_rejects_other_workflows_without_mutation(stack, workflow):
    e = stack.engine
    task = mk(e, workflow_type=workflow, max_retries=0)
    claim(e)
    e.finalize_from_worker(
        task["id"], WorkerFinalizeRequest(worker_id="mac", exit_code=1)
    )
    before = e.task_detail(task["id"])
    with pytest.raises(EngineError, match="only supported for dev_review"):
        e.retry_review(task["id"])
    assert e.task_detail(task["id"]) == before


def test_retry_review_rejects_incomplete_dev_and_missing_artifact(stack):
    e = stack.engine
    incomplete = mk(e, workflow_type=WorkflowType.DEV_REVIEW, max_retries=0)
    claim(e, "dev-worker")
    e.finalize_from_worker(
        incomplete["id"],
        WorkerFinalizeRequest(
            worker_id="dev-worker", stage="dev", exit_code=1, summary="dev failed"
        ),
    )
    with pytest.raises(EngineError, match="dev stage to be complete"):
        e.retry_review(incomplete["id"])

    missing_artifact = mk(e, workflow_type=WorkflowType.DEV_REVIEW, max_retries=0)
    claim(e, "dev-worker")
    e.submit_stage_result(missing_artifact["id"], "dev completed without checkout refs")
    claim(e, "review-worker")
    e.finalize_from_worker(
        missing_artifact["id"],
        WorkerFinalizeRequest(
            worker_id="review-worker", stage="review", exit_code=1
        ),
    )
    with pytest.raises(EngineError, match="requires completed dev branch_name or commit_sha"):
        e.retry_review(missing_artifact["id"])


@pytest.mark.parametrize("metadata_key", ["branch_name", "commit_sha"])
def test_retry_blocked_review_keeps_round_and_supports_legacy_artifacts(stack, metadata_key):
    e = stack.engine
    task = mk(e, workflow_type=WorkflowType.DEV_REVIEW)
    tid = task["id"]
    artifacts = {metadata_key: f"agent/{tid}" if metadata_key == "branch_name" else "abc123"}
    claim(e, "dev-worker")
    e.submit_stage_result(tid, "dev result", artifacts)
    claim(e, "review-worker")
    e.submit_stage_result(tid, "fix edge case", verdict="changes_requested")
    claim(e, "dev-worker")
    e.submit_stage_result(tid, "edge case fixed", artifacts)
    claim(e, "review-worker")
    e.request_clarification(tid, "review runtime unavailable; retry when repaired")

    # Legacy tasks have checkout metadata in artifacts, but not session_refs.
    before = e.task_detail(tid)
    assert metadata_key not in before["task"]["session_refs"]["dev"]
    assert before["task"]["review_round"] == 1
    result = e.retry_review(tid)
    assert result["status"] == "queued" and result["current_stage"] == "review"
    assert result["review_round"] == 1
    assert result["blocking_question"] is None and result["needs_human"] is False
    assert result["preferred_worker_id"] is None
    assert result["locked_by_worker_id"] is None and result["lease_expires_at"] is None
    assert result["session_refs"]["dev"][metadata_key] == artifacts[metadata_key]
    assert result["artifacts"] == artifacts
    assert result["result_summary"] == "edge case fixed"
    assert e.task_detail(tid)["events"][:-1] == before["events"]
    assert claim(e, "another-mac")["current_stage"] == "review"


@pytest.mark.parametrize("status", ["draft", "queued", "running", "in_review", "done", "cancelled"])
def test_retry_review_only_accepts_failed_or_blocked(stack, status):
    e = stack.engine
    task = mk(e, workflow_type=WorkflowType.DEV_REVIEW)
    # Simulate persisted task states to exercise all disallowed statuses.
    stack.db.update_task(task["id"], status=status, current_stage="review")
    before = e.task_detail(task["id"])
    with pytest.raises(EngineError, match="expected failed/blocked"):
        e.retry_review(task["id"])
    assert e.task_detail(task["id"]) == before


def test_retry_review_respects_worker_cleanup_reservation(stack):
    e = stack.engine
    task = mk(e, workflow_type=WorkflowType.DEV_REVIEW, max_retries=0)
    tid = task["id"]
    claim(e)
    e.submit_stage_result(tid, "done", {"branch_name": f"agent/{tid}"})
    claim(e)
    e.finalize_from_worker(tid, WorkerFinalizeRequest(worker_id="mac", exit_code=1))
    finished_at = "2000-01-01T00:00:00.000+00:00"
    stack.db.update_task(tid, finished_at=finished_at)
    e.cleanup.begin_worker(tid, "cleanup-worker", finished_at)
    before = e.task_detail(tid)
    with pytest.raises(EngineError, match="cleanup in progress"):
        e.retry_review(tid)
    assert e.task_detail(tid) == before


def test_review_requires_verdict(stack):
    e = stack.engine
    t = mk(e, workflow_type=WorkflowType.DEV_REVIEW)
    claim(e)
    e.submit_stage_result(t["id"], "dev done")
    claim(e)
    with pytest.raises(EngineError):
        e.submit_stage_result(t["id"], "no verdict")


def test_rework_loop_then_blocked_at_limit(stack):
    e = stack.engine
    t = mk(e, workflow_type=WorkflowType.DEV_REVIEW, max_review_rounds=2)
    tid = t["id"]
    for round_no in (1, 2):
        claim(e)
        e.submit_stage_result(tid, "dev")
        claim(e)
        e.submit_stage_result(tid, "needs work", verdict="changes_requested")
        cur = stack.db.get_task(tid)
        assert cur["status"] == "queued" and cur["current_stage"] == "dev"
        assert cur["review_round"] == round_no
        assert cur["preferred_worker_id"] == "mac"  # affinity back to dev worker
    claim(e)
    e.submit_stage_result(tid, "dev")
    claim(e)
    e.submit_stage_result(tid, "still bad", verdict="changes_requested")
    cur = stack.db.get_task(tid)
    assert cur["status"] == "blocked" and cur["needs_human"] is True
    assert any("BLOCKED" in o["subject"] for o in stack.db.list_outbox())


def test_clarification_roundtrip_keeps_affinity(stack):
    e = stack.engine
    t = mk(e)
    claim(e, "mac")
    e.request_clarification(t["id"], "which db?")
    cur = stack.db.get_task(t["id"])
    assert cur["status"] == "blocked" and cur["locked_by_worker_id"] is None
    assert len(stack.db.list_outbox()) == 1

    e.answer_clarification(t["id"], "postgres")
    cur = stack.db.get_task(t["id"])
    assert cur["status"] == "queued" and cur["preferred_worker_id"] == "mac"
    ctx = e.my_task_context(t["id"])
    assert [h["event_type"] for h in ctx["history"]] == [
        "clarification_requested",
        "clarification_answered",
    ]


def test_depends_on_gates_claim(stack):
    e = stack.engine
    a = mk(e, title="a")
    b = mk(e, title="b", depends_on=[a["id"]])
    first = claim(e)
    assert first["id"] == a["id"]
    assert claim(e) is None  # b still waits
    e.submit_stage_result(a["id"], "ok")
    e.complete_task(a["id"])
    assert claim(e)["id"] == b["id"]


def test_capability_and_priority_routing(stack):
    e = stack.engine
    low = mk(e, title="low", priority="P2")
    hi = mk(e, title="hi", priority="P0")
    mac_only = mk(e, title="mac", required_capabilities=["macos"], priority="P0")
    got = e.claim("srv", ["codex"])  # no macos
    assert got["id"] == hi["id"]
    got2 = e.claim("srv", ["codex"])
    assert got2["id"] == low["id"]
    assert e.claim("srv", ["codex"]) is None
    assert e.claim("mac", CAPS_ALL)["id"] == mac_only["id"]


def test_dev_review_machine_pin_only_constrains_initial_stage(stack):
    e = stack.engine
    t = mk(
        e,
        workflow_type=WorkflowType.DEV_REVIEW,
        repo="r",
        required_capabilities=["server-ops"],
    )
    tid = t["id"]
    osaka_caps = ["codex", "server-ops"]
    mac_caps = ["codex", "antigravity", "macos"]

    # Dev still needs both the pinned machine capability and its executor.
    assert e.claim("mac", mac_caps) is None
    assert e.claim("osaka", ["server-ops"]) is None
    dev = e.claim("osaka", osaka_caps)
    assert dev["id"] == tid and dev["current_stage"] == "dev"

    queued = e.submit_stage_result(tid, "dev done", {"branch_name": f"agent/{tid}"})
    assert queued["status"] == "queued" and queued["current_stage"] == "review"
    assert queued["required_capabilities"] == ["server-ops"]
    assert e.claim("osaka", osaka_caps) is None  # cannot run Antigravity
    review = e.claim("mac", ["antigravity"])
    assert review is not None
    assert review["id"] == tid and review["current_stage"] == "review"
    assert review["session_refs"]["dev"]["worker_id"] == "osaka"
    assert review["session_refs"]["review"]["worker_id"] == "mac"

    # Returning to the first stage restores the machine pin for rework.
    rework = e.submit_stage_result(tid, "fix this", verdict="changes_requested")
    assert rework["current_stage"] == "dev" and rework["review_round"] == 1
    assert e.claim("mac", mac_caps) is None
    assert e.claim("osaka", osaka_caps)["id"] == tid


@pytest.mark.parametrize("workflow_type", [WorkflowType.SIMPLE, WorkflowType.RESEARCH])
@pytest.mark.parametrize("executor", [None, "auto", "custom-executor"])
def test_single_stage_machine_pin_and_executor_are_both_required(
    stack, workflow_type, executor
):
    e = stack.engine
    t = mk(
        e,
        workflow_type=workflow_type,
        stage_executor=executor,
        required_capabilities=["server-ops"],
    )
    stage_executor = t["stage_executor"]
    assert e.claim("mac", ["codex", "antigravity", "custom-executor", "macos"]) is None
    if stage_executor != "auto":
        assert e.claim("osaka", ["server-ops"]) is None
    caps = (
        ["server-ops"] if stage_executor == "auto" else ["server-ops", stage_executor]
    )
    assert e.claim("osaka", caps)["id"] == t["id"]


def test_finalize_noop_when_agent_already_moved_task(stack):
    e = stack.engine
    t = mk(e)
    claim(e)
    e.request_clarification(t["id"], "q")
    out = e.finalize_from_worker(
        t["id"],
        WorkerFinalizeRequest(
            worker_id="mac", exit_code=0, session_ref={"thread_id": "th-1"}
        ),
    )
    assert out["status"] == "blocked"  # not overwritten
    assert out["session_refs"]["execute"]["thread_id"] == "th-1"


def test_finalize_success_without_mcp_advances(stack):
    e = stack.engine
    t = mk(e)
    claim(e)
    out = e.finalize_from_worker(
        t["id"], WorkerFinalizeRequest(worker_id="mac", exit_code=0, summary="did it")
    )
    assert out["status"] == "in_review" and out["result_summary"] == "did it"


def test_explicit_dev_and_review_submissions_keep_the_normal_verdict_path(stack):
    e = stack.engine
    task = mk(e, workflow_type=WorkflowType.DEV_REVIEW)
    developer = claim(e, "developer")
    dev_attempt = developer["session_refs"]["dev"]["claim_id"]
    e.submit_stage_result(task["id"], "implemented and tested", attempt_id=dev_attempt)
    assert claim(e, "reviewer", ["antigravity"])["current_stage"] == "review"
    review_attempt = e._get(task["id"])["session_refs"]["review"]["claim_id"]
    reviewed = e.submit_stage_result(
        task["id"], "review passed", verdict="approved", attempt_id=review_attempt,
    )
    assert reviewed["status"] == "in_review"
    finalized = e.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="reviewer", stage="review", stage_attempt_id=review_attempt,
        exit_code=0, summary="review passed",
    ))
    assert finalized["status"] == "in_review"
    assert finalized["stage_history"][-1]["outcome"] == "completed"
    assert finalized["stage_history"][-1]["verdict"] == "approved"
    assert not any(event["event_type"] == "stage_advanced" and "review ->" in event["content"]
                   for event in stack.db.list_events(task["id"]))


def test_finalize_review_without_verdict_is_flagged_not_approved(stack):
    e = stack.engine
    t = mk(e, workflow_type=WorkflowType.DEV_REVIEW)
    claim(e)
    e.submit_stage_result(t["id"], "dev")
    claim(e)
    out = e.finalize_from_worker(
        t["id"], WorkerFinalizeRequest(worker_id="mac", exit_code=0)
    )
    assert out["status"] == "in_review" and out["needs_human"] is True


def test_finalize_failure_retries_then_fails(stack):
    e = stack.engine
    t = mk(e, max_retries=2)
    for attempt in (1, 2):
        claim(e)
        out = e.finalize_from_worker(
            t["id"],
            WorkerFinalizeRequest(worker_id="mac", exit_code=1, summary="transient err"),
        )
        assert out["status"] == "queued" and out["retry_count"] == attempt
        assert out["result_summary"] is None
    claim(e)
    out = e.finalize_from_worker(
        t["id"],
        WorkerFinalizeRequest(worker_id="mac", exit_code=1, summary="final err"),
    )
    assert out["status"] == "failed"
    assert out["result_summary"] == "final err"
    assert any("FAILED" in o["subject"] for o in stack.db.list_outbox())


@pytest.mark.parametrize("failure_summary", [
    '{"error":{"code":"session_turn_limit_exceeded","message":"Start a new session."}}',
    "Turn limit exceeded",
    "This conversation has reached 105 model turns. Run /compact to continue.",
    "The maximum number of turns has been reached.",
    "MAX_TURNS_REACHED",
    "当前会话模型已回复 105 轮，达到上限。",
    "会话轮次上限已达，请新建会话。",
])
def test_finalize_turn_limit_clears_only_failed_stage_session_and_keeps_history(
    stack, failure_summary
):
    e = stack.engine
    t = mk(e, workflow_type=WorkflowType.DEV_REVIEW, max_retries=1)
    dev = claim(e)
    e.submit_stage_result(t["id"], "dev complete", {"commit_sha": "dev-sha"})
    e.finalize_from_worker(t["id"], WorkerFinalizeRequest(
        worker_id="mac", stage="dev", exit_code=0,
        stage_attempt_id=dev["session_refs"]["dev"]["claim_id"],
        session_ref={"thread_id": "keep-dev-thread"},
    ))
    review = claim(e)
    dev_ref = review["session_refs"]["dev"]
    attempt_id = review["session_refs"]["review"]["claim_id"]
    old_session = {
        "executor": "antigravity", "thread_id": "old-thread",
        "session_id": "old-session", "conversation_id": "old-conversation",
    }
    request = WorkerFinalizeRequest(
        worker_id="mac", stage="review", stage_attempt_id=attempt_id,
        exit_code=1, summary=failure_summary, session_ref=old_session,
    )
    queued = e.finalize_from_worker(t["id"], request)
    assert queued["status"] == "queued" and queued["retry_count"] == 1
    assert queued["review_round"] == 0
    assert queued["session_refs"]["dev"] == dev_ref
    assert queued["artifacts"] == review["artifacts"]
    assert queued["session_refs"]["review"]["claim_id"] == attempt_id
    assert not {"thread_id", "session_id", "conversation_id"} & queued["session_refs"]["review"].keys()
    history = queued["stage_history"][-1]
    assert history["outcome"] == "failed" and history["summary"] == failure_summary
    assert history["session_ref"] == old_session
    retry = stack.db.list_events(t["id"])[-1]
    assert retry["event_type"] == "retry"
    assert "new thread" in retry["content"]
    assert retry["payload"]["reason"] == "session_turn_limit_exceeded"
    assert retry["payload"]["cleared_session_keys"] == ["thread_id", "session_id", "conversation_id"]

    # Transport replay must not restore an already exhausted provider session.
    replayed = e.finalize_from_worker(t["id"], request)
    assert replayed["session_refs"] == queued["session_refs"]
    assert replayed["stage_history"] == queued["stage_history"]
    next_claim = claim(e)
    assert next_claim["session_refs"]["review"]["claim_id"] != attempt_id
    assert not {"thread_id", "session_id", "conversation_id"} & next_claim["session_refs"]["review"].keys()
    e.finalize_from_worker(t["id"], request)
    assert stack.db.get_task(t["id"])["session_refs"] == next_claim["session_refs"]


@pytest.mark.parametrize("failure_summary", [
    "temporary connection reset",
    "Rate limit exceeded during the API turn",
    "Token limit exceeded",
    "Context window exceeded",
    "timed out after 3600s",
])
def test_finalize_other_failures_keep_resume_session(stack, failure_summary):
    e = stack.engine
    t = mk(e, max_retries=1)
    claim(e)
    session = {"executor": "codex", "thread_id": "resume-this-thread"}
    queued = e.finalize_from_worker(t["id"], WorkerFinalizeRequest(
        worker_id="mac", exit_code=1, summary=failure_summary, session_ref=session,
    ))
    assert queued["status"] == "queued"
    assert queued["session_refs"]["execute"]["thread_id"] == "resume-this-thread"
    next_claim = claim(e)
    assert next_claim["session_refs"]["execute"]["thread_id"] == "resume-this-thread"
    retry = next(event for event in stack.db.list_events(t["id"]) if event["event_type"] == "retry")
    assert "new thread" not in retry["content"]


def test_expired_lease_is_reclaimed(stack):
    e = stack.engine
    t = mk(e)
    claim(e)
    stack.db.update_task(t["id"], lease_expires_at="2000-01-01T00:00:00.000+00:00")
    assert e.reclaim_expired_leases() == 1
    cur = stack.db.get_task(t["id"])
    assert cur["status"] == "queued" and cur["retry_count"] == 1
    assert cur["locked_by_worker_id"] is None


def test_heartbeat_extends_lease_and_reports_aborts(stack):
    from shared.models import WorkerHeartbeatRequest

    e = stack.engine
    t = mk(e)
    claim(e)
    stack.db.update_task(t["id"], lease_expires_at="2000-01-01T00:00:00.000+00:00")
    res = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="mac", capabilities=CAPS_ALL, running_task_ids=[t["id"]]
        )
    )
    assert res["abort_task_ids"] == []
    assert e.reclaim_expired_leases() == 0
    e.cancel_task(t["id"])
    res = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="mac", capabilities=CAPS_ALL, running_task_ids=[t["id"]]
        )
    )
    assert res["abort_task_ids"] == [t["id"]]


def test_executor_proposals_are_always_draft(stack):
    e = stack.engine
    src = mk(e, title="src")
    p = e.propose_followup_task(src["id"], TaskCreate(title="debt", priority="P0"))
    assert p["status"] == "draft" and p["source_task_id"] == src["id"]
    assert claim(e)["id"] == src["id"]
    assert claim(e) is None  # draft never claimable
    e.approve_proposal(p["id"], {"priority": "P2"})
    assert claim(e)["id"] == p["id"]


def test_subtask_guardrails(stack):
    e = stack.engine
    plain = mk(e, title="plain")
    with pytest.raises(EngineError):
        e.create_subtask(plain["id"], TaskCreate(title="x"))
    parent = mk(e, title="parent", allow_subtasks=True)
    subs = [e.create_subtask(parent["id"], TaskCreate(title=f"s{i}")) for i in range(3)]
    assert all(s["depth"] == 1 and s["parent_id"] == parent["id"] for s in subs)
    with pytest.raises(EngineError):
        e.create_subtask(parent["id"], TaskCreate(title="s4"))
    with pytest.raises(EngineError):  # nested subtasks not allowed
        e.create_subtask(subs[0]["id"], TaskCreate(title="deep"))


def test_invalid_transitions_rejected(stack):
    e = stack.engine
    t = mk(e)
    with pytest.raises(EngineError):
        e.complete_task(t["id"])  # not in_review
    with pytest.raises(EngineError):
        e.submit_stage_result(t["id"], "x")  # not running
    e.cancel_task(t["id"])
    with pytest.raises(EngineError):
        e.cancel_task(t["id"])


def test_request_rework_from_in_review(stack):
    e = stack.engine
    t = mk(e)
    claim(e)
    e.submit_stage_result(t["id"], "done")
    assert stack.db.get_task(t["id"])["status"] == "in_review"
    e.request_rework(t["id"], "also handle empty input")
    cur = stack.db.get_task(t["id"])
    assert cur["status"] == "queued" and cur["preferred_worker_id"] == "mac"


def test_sqlite_migration_adds_missing_progress_columns(tmp_path):
    import sqlite3
    from server.db import Database

    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE tasks ("
        "id TEXT PRIMARY KEY, title TEXT NOT NULL, workflow_type TEXT NOT NULL, "
        "current_stage TEXT NOT NULL, stage_executor TEXT NOT NULL, "
        "status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)"
    )
    conn.commit()
    conn.close()

    db = Database(str(db_path))
    cols = {
        row["name"]
        for row in db._conn.execute("PRAGMA table_info(tasks)").fetchall()
    }
    assert "last_progress_at" in cols
    assert "last_progress_message" in cols
    db.close()


def test_report_progress_and_worker_progress_guardrails(stack):
    from server.engine import summarize

    e = stack.engine
    t = mk(e, title="stream")
    claim(e, "mac")

    ts = e.report_progress(t["id"], "  step 1\n  line 2  ")
    assert ts is not None
    cur = stack.db.get_task(t["id"])
    assert cur["last_progress_at"] == ts
    assert cur["last_progress_message"] == "step 1 line 2"
    assert summarize(cur)["last_progress_at"] == ts
    assert summarize(cur)["last_progress_message"] == "step 1 line 2"

    res = e.report_progress_from_worker(
        t["id"],
        WorkerProgressRequest(
            worker_id="mac",
            message="running: ls -la",
            stage="execute",
            event_kind="command",
        ),
    )
    assert res["ok"] is True
    detail = e.task_detail(t["id"])
    assert detail["task"]["last_progress_at"] == res["last_progress_at"]
    assert detail["task"]["last_progress_message"] == "running: ls -la"
    assert detail["events"][-1]["actor"] == "worker:mac"
    assert detail["events"][-1]["payload"]["kind"] == "command"

    with pytest.raises(EngineError, match="locked by mac"):
        e.report_progress_from_worker(
            t["id"],
            WorkerProgressRequest(worker_id="other", message="intruder"),
        )

    e.submit_stage_result(t["id"], "finished")
    late = e.report_progress_from_worker(
        t["id"],
        WorkerProgressRequest(worker_id="mac", message="late buffered output"),
    )
    assert late == {"ok": False, "ignored": True, "status": "in_review"}


def test_plan_snapshot_and_bug_ui_trimmed_flow(stack):
    e = stack.engine
    task = e.create_task(TaskCreate(
        title="UI bug", workflow_type="bug_ui",
        bug_ui_triage={"trivial": True}, acceptance_executor="human",
    ))
    assert task["status"] == "queued"
    assert [s["name"] for s in task["plan"]["stages"]] == ["dev", "qc_verify"]
    assert task["plan"]["skipped_stages"][0]["reason"] == "wally_trivial"
    frozen = task["plan"]
    # The runtime always reads the stored snapshot, even if the catalog object changes.
    from shared.workflows import RoleProfile
    e.catalog.roles["dev"] = RoleProfile(default_executor="antigravity", default_permission="workspace-write")
    claimed = e.claim("dev-worker", ["codex"])
    assert claimed["current_stage"] == "dev" and claimed["stage_executor"] == "codex"
    e.submit_stage_result(task["id"], "fixed", {"branch_name": "agent/T-1"})
    gate = stack.db.get_task(task["id"])
    assert gate["status"] == "in_review" and gate["current_stage"] == "qc_verify"
    assert gate["stage_executor"] == "human"
    e.approve_gate(task["id"], "Wally browser self-check passed", actor="admin")
    assert stack.db.get_task(task["id"])["status"] == "in_review"
    e.complete_task(task["id"], "accepted")
    assert stack.db.get_task(task["id"])["status"] == "done"
    assert stack.db.get_task(task["id"])["plan"] == frozen


def test_bug_ui_acceptance_can_be_assigned_to_cue_and_skip_exception(stack):
    e = stack.engine
    task = e.create_task(TaskCreate(
        title="Important UI bug", workflow_type="bug_ui",
        bug_ui_triage={"user_screenshot": True, "code_verified": True},
        acceptance_executor="cue",
    ))
    assert [s["name"] for s in task["plan"]["stages"]] == ["dev", "qc_verify"]
    assert task["plan"]["skipped_stages"][0]["reason"] == "user_screenshot_and_wally_code_verified"
    e.claim("dev-worker", ["codex"])
    e.submit_stage_result(task["id"], "fixed", {"branch_name": "agent/T-2"})
    assert stack.db.get_task(task["id"])["stage_executor"] == "cue"
    claimed = e.claim("cue-worker", ["cue"])
    assert claimed["current_stage"] == "qc_verify"
    e.submit_stage_result(task["id"], "browser accepted", verdict="approved")
    assert stack.db.get_task(task["id"])["status"] == "in_review"


def test_stage_history_records_retries_in_same_task(stack):
    e = stack.engine
    task = e.create_task(TaskCreate(title="retry", workflow_type="simple", max_retries=1))
    e.claim("first", ["codex"])
    e.finalize_from_worker(task["id"], WorkerFinalizeRequest(worker_id="first", exit_code=1, summary="failed once"))
    queued = stack.db.get_task(task["id"])
    assert queued["status"] == "queued"
    e.claim("second", ["codex"])
    e.submit_stage_result(task["id"], "passed")
    history = stack.db.get_task(task["id"])["stage_history"]
    assert len(history) == 2
    assert [entry["outcome"] for entry in history] == ["failed", "completed"]
    assert history[0]["summary"] == "failed once"
