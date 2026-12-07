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

    e.complete_task(t["id"], "ok")
    assert stack.db.get_task(t["id"])["status"] == "done"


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
