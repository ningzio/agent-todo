"""External merge ends unused queue work without claiming queue success."""
import sqlite3

import pytest

from server.db import Database
from shared.models import WorkerMergeResult
from test_pr_workflow import code_task, submit_code


@pytest.mark.parametrize("phase", ["pending", "prechecking", "queued"])
def test_external_merge_supersedes_waiting_jobs_and_fences_old_precheck(stack, phase):
    task = submit_code(stack, code_task(stack))
    tid, job_id = task["id"], task["merge_job_id"]
    stack.db.update_merge_job(job_id, status=phase, worker_id="prechecker", claim_token="old-token",
                              precheck={"status": "clean", "source_sha": "abc123"})
    stack.engine.set_task_pr(tid, 12, "open")
    event_head = stack.db.last_event_id(tid)
    updated = stack.engine.set_task_pr(tid, 12, "merged")
    assert updated["pr_state"] == "merged" and updated["merge_status"] == "superseded"
    job = stack.db.get_merge_job(job_id)
    assert job["status"] == "superseded" and job["finished_at"]
    assert job["merge_commit_sha"] is None and job["error"] is None
    assert job["precheck"]["status"] == "clean"
    assert job["precheck"]["superseded_reason"]
    assert job["claim_token"] is None and job["lease_expires_at"] is None
    events = [e["event_type"] for e in stack.db.list_events(tid, 100) if e["id"] > event_head]
    assert events == ["merge_superseded", "pr_merged"]
    assert stack.engine.list_merge_jobs(tid, "superseded")[0]["id"] == job_id
    with pytest.raises(ValueError, match="stale or foreign"):
        stack.engine.report_merge_job(job_id, WorkerMergeResult(
            worker_id="prechecker", claim_token="old-token", status="clean", source_sha="a" * 40, target_sha="b" * 40))
    with pytest.raises(ValueError, match="latest failed/conflict"):
        stack.engine.retry_merge_job(job_id)
    stack.engine.set_task_pr(tid, 12, "merged")
    assert [e["event_type"] for e in stack.db.list_events(tid, 100)].count("merge_superseded") == 1
    assert stack.engine.complete_task(tid)["status"] == "done"


def test_external_merge_preserves_running_owner_until_reconciliation(stack):
    task = submit_code(stack, code_task(stack))
    job = stack.db.update_merge_job(task["merge_job_id"], status="running", worker_id="merger", claim_token="owner")
    stack.engine._merge_event(job)
    stack.engine.set_task_pr(task["id"], 12, "merged")
    assert stack.db.get_merge_job(job["id"])["status"] == "running"
    assert stack.db.get_merge_job(job["id"])["claim_token"] == "owner"
    with pytest.raises(ValueError, match="still pending or running"):
        stack.engine.complete_task(task["id"])


def test_merge_status_migration_preserves_rows_indexes_and_foreign_keys(stack):
    task = submit_code(stack, code_task(stack))
    job_id = task["merge_job_id"]
    original = stack.db.get_merge_job(job_id)
    # Rebuild just this fixture with the pre-superseded CHECK definition.
    with sqlite3.connect(stack.settings.db_path) as conn:
        schema = conn.execute("SELECT sql FROM sqlite_master WHERE name='merge_jobs'").fetchone()[0]
        legacy_schema = schema.replace(", 'superseded'", "").replace(",'superseded'", "")
        rows = conn.execute("SELECT * FROM merge_jobs").fetchall()
        columns = [c[1] for c in conn.execute("PRAGMA table_info(merge_jobs)")]
        conn.execute("DROP TABLE merge_jobs")
        conn.execute(legacy_schema)
        conn.executemany(f"INSERT INTO merge_jobs VALUES ({','.join('?' for _ in columns)})", rows)
    reopened = Database(stack.settings.db_path)
    try:
        assert reopened.get_merge_job(job_id) == original
        reopened.update_merge_job(job_id, status="superseded")
        assert reopened.query_all("PRAGMA foreign_key_check") == []
        indexes = {r["name"] for r in reopened.query_all("PRAGMA index_list(merge_jobs)")}
        assert {"idx_merge_jobs_task", "idx_merge_single_running", "idx_merge_task_active"} <= indexes
        with pytest.raises(sqlite3.IntegrityError):
            reopened.update_merge_job(job_id, status="invalid")
    finally:
        reopened.close()
