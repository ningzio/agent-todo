from __future__ import annotations

import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest
from fastapi.testclient import TestClient

from server.db import Database
from server.main import create_app
from shared.models import (
    PushCheckpoint,
    TaskCreate,
    WorkerFinalizeRequest,
    WorkerMergeClaimRequest,
    WorkerMergeResult,
)


@contextmanager
def no_database_growth(db):
    """Trigger real SQLITE_FULL without filling the filesystem."""
    with db._lock:
        original = db._conn.execute("PRAGMA max_page_count").fetchone()[0]
        pages = db._conn.execute("PRAGMA page_count").fetchone()[0]
        assert db._conn.execute(f"PRAGMA max_page_count={pages}").fetchone()[0] == pages
    try:
        yield
    finally:
        with db._lock:
            db._conn.execute(f"PRAGMA max_page_count={original}")


def reviewed_code(engine, *, merged=True):
    task = engine.create_task(TaskCreate(title="transaction recovery", repo="agent-todo"))
    tid = task["id"]
    claim = engine.claim("dev", ["codex"], finalize_push_check=True)
    assert claim["id"] == tid
    attempt = claim["session_refs"]["execute"]["claim_id"]
    sha = "a" * 40
    branch = f"agent/{tid}"
    artifacts = {"branch_name": branch, "commit_sha": sha}
    engine.submit_stage_result(tid, "published code", artifacts, attempt_id=attempt)
    task = engine.finalize_from_worker(tid, WorkerFinalizeRequest(
        worker_id="dev", stage="execute", stage_attempt_id=attempt, artifacts=artifacts,
        push_checkpoint=PushCheckpoint(branch_name=branch, local_sha=sha, remote_sha=sha),
    ))
    engine.set_task_pr(tid, int(tid.split("-")[1]), "open")
    precheck = engine.claim_merge_job(WorkerMergeClaimRequest(
        worker_id="merger", repos=["agent-todo"], phase="precheck",
    ))
    assert precheck["id"] == task["merge_job_id"]
    engine.report_merge_job(precheck["id"], WorkerMergeResult(
        worker_id="merger", claim_token=precheck["claim_token"],
        status="clean" if merged else "failed", source_sha=sha, target_sha="b" * 40,
        error=None if merged else "git fetch failed (exit 128)",
    ))
    if merged:
        merge = engine.claim_merge_job(WorkerMergeClaimRequest(
            worker_id="merger", repos=["agent-todo"], phase="merge",
        ))
        engine.report_merge_job(merge["id"], WorkerMergeResult(
            worker_id="merger", claim_token=merge["claim_token"], status="succeeded",
            source_sha=sha, target_sha="b" * 40, merge_commit_sha="c" * 40,
        ))
    return engine.db.get_task(tid)


@pytest.mark.parametrize("operation", ["complete_task", "request_rework"])
def test_full_database_preserves_cause_and_task_can_retry(stack, operation):
    engine, db = stack.engine, stack.db
    task = reviewed_code(engine, merged=operation == "complete_task")
    tid = task["id"]
    events = db.list_events(tid)
    job = db.get_merge_job(task["merge_job_id"])
    published = []
    db._on_events_committed = published.append
    note = "capacity probe " * 65536

    with no_database_growth(db), pytest.raises(sqlite3.OperationalError, match="database or disk is full") as error:
        getattr(engine, operation)(tid, note)

    assert error.value.sqlite_errorcode == sqlite3.SQLITE_FULL
    after = db.get_task(tid)
    # Completion refreshes verified PR metadata in a separate committed
    # transaction before attempting acceptance, including updated_at.
    expected = {**task, "updated_at": after["updated_at"]} if operation == "complete_task" else task
    assert after == expected
    assert db.list_events(tid) == events
    assert db.get_merge_job(job["id"]) == job
    assert published == []
    assert db._depth == 0 and not db._conn.in_transaction

    result = getattr(engine, operation)(tid, note)
    assert result["status"] == ("done" if operation == "complete_task" else "queued")
    event = db.list_events(tid)[-1]
    assert event["event_type"] == ("completed" if operation == "complete_task" else "rework_requested")
    assert event["content"] == note
    assert published == [(event["id"],)]
    assert result["artifacts"] == task["artifacts"]
    assert result["stage_history"] == task["stage_history"]
    with sqlite3.connect(db.path) as reader:
        assert reader.execute("SELECT status FROM tasks WHERE id=?", (tid,)).fetchone()[0] == result["status"]
    if operation == "complete_task":
        assert result["finished_at"]
    else:
        assert result["finished_at"] is None
        assert result["review_entry_id"] is None
        assert result["merge_job_id"] is None and result["merge_status"] == "none"
        assert result["preferred_worker_id"] == "dev"


def test_caught_automatic_rollback_cannot_commit_later_writes(tmp_path):
    published = []
    db = Database(str(tmp_path / "rollback.db"), on_events_committed=published.append)
    try:
        with db.transaction() as connection:
            connection.execute("CREATE TABLE probe (value INTEGER UNIQUE ON CONFLICT ROLLBACK)")
        with pytest.raises(sqlite3.OperationalError, match="rolled back"):
            with db.transaction():
                db.add_event("T-1", "test", "progress", "must roll back")
                with pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed"):
                    with db.transaction() as connection:
                        connection.execute("INSERT INTO probe VALUES (1)")
                        connection.execute("INSERT INTO probe VALUES (1)")
                with pytest.raises(sqlite3.OperationalError, match="rolled back"):
                    db.add_event("T-1", "test", "progress", "must not autocommit")
        assert db.query_all("SELECT * FROM probe") == []
        assert db.list_events("T-1") == []
        assert published == []
        assert db._depth == 0 and not db._conn.in_transaction
        event_id = db.add_event("T-1", "test", "progress", "fresh transaction")
        assert published == [(event_id,)]
    finally:
        db.close()


def test_read_snapshot_preserves_automatic_rollback_error(tmp_path):
    published = []
    db = Database(str(tmp_path / "snapshot.db"), on_events_committed=published.append)
    try:
        with no_database_growth(db), pytest.raises(sqlite3.OperationalError, match="database or disk is full") as error:
            with db.read_snapshot():
                db.add_event("T-1", "test", "progress", "must roll back")
                db.add_event("T-1", "test", "progress", "capacity probe " * 65536)
        assert error.value.sqlite_errorcode == sqlite3.SQLITE_FULL
        assert db._depth == 0 and not db._conn.in_transaction
        assert db.list_events("T-1") == []
        event_id = db.add_event("T-1", "test", "progress", "fresh transaction")
        assert published == [(event_id,)]
    finally:
        db.close()


def test_concurrent_merged_completions_and_failed_merge_rework_are_isolated(stack):
    engine, db = stack.engine, stack.db
    tasks = [reviewed_code(engine), reviewed_code(engine), reviewed_code(engine, merged=False)]
    barrier = threading.Barrier(len(tasks))

    def transition(index):
        barrier.wait(timeout=5)
        if index == 2:
            return engine.request_rework(tasks[index]["id"], "rebase the published branch")
        return engine.complete_task(tasks[index]["id"], "accept the verified merge")

    with ThreadPoolExecutor(max_workers=len(tasks)) as pool:
        results = list(pool.map(transition, range(len(tasks))))
    assert [result["status"] for result in results] == ["done", "done", "queued"]
    for index, task in enumerate(tasks):
        events = db.list_events(task["id"])
        decisions = [event for event in events if event["event_type"] in {"completed", "rework_requested"}]
        assert len(decisions) == 1
        assert decisions[0]["event_type"] == ("rework_requested" if index == 2 else "completed")
        assert results[index]["artifacts"] == task["artifacts"]
    assert db._depth == 0 and not db._conn.in_transaction


@pytest.mark.parametrize("operation", ["complete_task", "request_rework"])
def test_muse_mcp_can_retry_after_sqlite_automatic_rollback(settings, operation):
    app = create_app(settings)
    with TestClient(app) as client:
        task = reviewed_code(app.state.engine, merged=operation == "complete_task")
        note_key = "note" if operation == "complete_task" else "feedback"
        payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": operation,
            "arguments": {"task_id": task["id"], note_key: "capacity probe " * 65536},
        }}
        headers = {"Authorization": "Bearer muse-tok", "Accept": "application/json, text/event-stream"}
        with no_database_growth(app.state.db):
            response = client.post("/mcp/muse", json=payload, headers=headers)
        assert response.status_code == 200
        failure = response.json()["result"]
        assert failure["isError"] is True
        assert "database or disk is full" in str(failure["content"])
        assert "savepoint" not in str(failure["content"])
        assert failure["structuredContent"]["error"]["code"] == "storage_error"
        assert failure["structuredContent"]["error"]["storage_code"] == "SQLITE_FULL"
        after = app.state.db.get_task(task["id"])
        expected = {**task, "updated_at": after["updated_at"]} if operation == "complete_task" else task
        assert after == expected
        response = client.post("/mcp/muse", json=payload, headers=headers)
        assert response.status_code == 200
        result = response.json()["result"]
        assert not result.get("isError")
        assert result["structuredContent"]["status"] == ("done" if operation == "complete_task" else "queued")
