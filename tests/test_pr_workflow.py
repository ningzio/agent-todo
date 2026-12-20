from __future__ import annotations

import json
import sqlite3
from urllib.parse import unquote

import httpx
import pytest
from pydantic import SecretStr

from server.db import TASK_COLUMNS, Database
from server.engine import EngineError, TaskEngine
from server.github import BranchComparison, GitHubClient, GitHubError, PullRequest
from shared.models import PRState, PushCheckpoint, TaskCreate, WorkerFinalizeRequest

ORIGINAL_COMPARE = GitHubClient.compare_branches

def code_task(stack, **kwargs):
    task = stack.engine.create_task(TaskCreate(title="Ship a feature", repo="agent-todo", **kwargs))
    stack.engine.claim("dev", ["codex", "antigravity"], finalize_push_check=True)
    return task


def submit_code(stack, task):
    tid = task["id"]
    claim_id = stack.db.get_task(tid)["session_refs"]["execute"]["claim_id"]
    stack.engine.submit_stage_result(tid, "Executor report: feature and tests complete", {
        "branch_name": f"agent/{tid}", "commit_sha": "abc123",
    }, attempt_id=claim_id)
    return stack.engine.finalize_from_worker(tid, WorkerFinalizeRequest(
        worker_id="dev", stage="execute", stage_attempt_id=claim_id,
        artifacts={"branch_name": f"agent/{tid}", "commit_sha": "abc123"},
        push_checkpoint=PushCheckpoint(branch_name=f"agent/{tid}", local_sha="abc123", remote_sha="abc123"),
    ))


def pull(number=12, *, state="open", merged=False, head="agent/T-1", base="main"):
    repo = {"full_name": "ningzio/agent-todo"}
    return {"number": number, "html_url": f"https://github.com/ningzio/agent-todo/pull/{number}",
            "state": state, "merged": merged, "merged_at": "2026-12-09T00:00:00Z" if merged else None,
            "head": {"ref": head, "sha": "abc123", "repo": repo},
            "base": {"ref": base, "repo": repo}}


def mock_github(stack, monkeypatch, handler):
    # Exercise real request construction and JSON parsing, with no network/credentials.
    stack.settings.github_token = SecretStr("test-pat-never-log")
    original_client = httpx.Client

    def wrapped(request):
        # The review diff check reads remote branch trees before the PR lookup.
        # Keep the pre-existing PR handlers focused on PR traffic.
        marker = "/branches/"
        if marker in request.url.path:
            branch = unquote(request.url.path.split(marker, 1)[1])
            is_target = branch in {"main", "release/v2", "release/v3", "agent/T-100"}
            sha = "a" * 40 if is_target else "b" * 40
            tree = "1" * 40 if is_target else "2" * 40
            return httpx.Response(200, json={
                "name": branch,
                "commit": {"sha": sha, "commit": {"tree": {"sha": tree}}},
            })
        if "/compare/" in request.url.path:
            return httpx.Response(200, json={
                "base_commit": {"sha": "a" * 40}, "merge_base_commit": {"sha": "a" * 40},
                "ahead_by": 1, "status": "ahead",
            })
        return handler(request)

    monkeypatch.setattr("server.github.httpx.Client", lambda **kw: original_client(
        **kw, transport=httpx.MockTransport(wrapped),
    ))
    stack.engine.github = GitHubClient(stack.settings)
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        ORIGINAL_COMPARE.__get__(stack.engine.github))


def test_push_checkpoint_then_in_review_creates_pr(stack, monkeypatch):
    calls = []

    def github(request):
        calls.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=[])
        body = json.loads(request.content)
        assert "T-1" in body["title"] and "Ship a feature" in body["title"]
        assert "Executor report" in body["body"]
        assert "/api/ui/tasks/T-1" in body["body"]
        assert body["head"] == "agent/T-1" and body["base"] == "main"
        return httpx.Response(201, json=pull())

    mock_github(stack, monkeypatch, github)
    task = code_task(stack)
    tid = task["id"]
    stack.engine.submit_stage_result(tid, "Executor report", {"branch_name": f"agent/{tid}"})
    assert stack.db.get_task(tid)["status"] == "running"
    assert calls == []
    result = submit_code(stack, task)
    assert result["status"] == "in_review"
    assert (result["pr_number"], result["pr_url"], result["pr_state"], result["pr_base"]) == (
        12, "https://github.com/ningzio/agent-todo/pull/12", "open", "main",
    )
    assert [r.method for r in calls] == ["GET", "POST"]
    assert "pr_created" in [e["event_type"] for e in stack.db.list_events(tid)]


def test_no_token_pending_does_not_block_review(stack):
    result = submit_code(stack, code_task(stack))
    assert result["status"] == "in_review" and result["pr_state"] == "pending"
    assert result["pr_number"] is None and result["pr_base"] == "main"
    assert "pr_pending" in [e["event_type"] for e in stack.db.list_events(result["id"])]
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(result["id"])
    assert stack.db.get_task(result["id"])["status"] == "in_review"


def test_empty_published_branch_is_exempt_and_can_complete(stack, monkeypatch):
    with stack.db.transaction() as c:
        c.execute("INSERT INTO sequences(name, value) VALUES('task', 321)")
    stack.engine.github, _ = mock_branch_comparison(stack, monkeypatch, {
        "base_commit": {"sha": "a" * 40}, "merge_base_commit": {"sha": "b" * 40},
        "ahead_by": 0, "status": "behind",
    })
    result = submit_code(stack, code_task(stack))
    assert result["id"] == "T-322"
    assert result["pr_state"] == "not_required"
    assert result["pr_number"] is None and result["merge_job_id"] is None
    assert stack.engine.complete_task(result["id"])["status"] == "done"


def test_published_branch_with_diff_still_requires_merged_pr(stack, monkeypatch):
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(True, "a" * 40, "b" * 40))
    result = submit_code(stack, code_task(stack))
    stack.db.update_task(result["id"], artifacts={
        **result["artifacts"], "no_code_changes": True,
    })
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(result["id"])
    assert stack.db.get_task(result["id"])["status"] == "in_review"


def test_empty_published_branch_does_not_enqueue_merge_job(stack, monkeypatch):
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))
    result = submit_code(stack, code_task(stack))
    assert result["pr_state"] == "not_required"
    assert stack.db.list_merge_jobs(result["id"], limit=10) == []
    with pytest.raises(ValueError, match="no code diff"):
        stack.engine.enqueue_merge(result["id"])


def test_external_merge_with_zero_diff_preserves_pr_and_supersedes_pending_job(stack, monkeypatch):
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(True, "a" * 40, "b" * 40))
    result = submit_code(stack, code_task(stack))
    task_id = result["id"]
    job_id = result["merge_job_id"]
    assert job_id is not None and stack.db.get_merge_job(job_id)["status"] == "pending"
    stack.engine.set_task_pr(task_id, 12, "open")

    stack.settings.github_token = SecretStr("test-pat-never-log")
    monkeypatch.setattr(stack.engine.github, "get", lambda repo, number, head, base: PullRequest(
        12, "https://github.com/ningzio/agent-todo/pull/12", PRState.MERGED, base,
    ))
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))

    updated = stack.engine.sync_pr_state(task_id)

    assert (updated["pr_state"], updated["pr_number"], updated["pr_url"]) == (
        "merged", 12, "https://github.com/ningzio/agent-todo/pull/12",
    )
    assert stack.db.get_merge_job(job_id)["status"] == "superseded"


def test_readonly_nonresearch_workflow_ignores_forged_publish_and_legacy_pr(stack, tmp_path):
    config = tmp_path / "readonly-workflows.toml"
    config.write_text('''
[roles.inspector]
default_executor = "codex"
default_permission = "readonly"

[[workflows.audit.stages]]
name = "inspect"
role = "inspector"
''')
    stack.settings.workflow_config_path = str(config)
    stack.engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    task = stack.engine.create_task(TaskCreate(
        title="Configured readonly audit", repo="agent-todo", workflow_type="audit",
    ))
    assert all(stage["default_permission"] != "workspace-write" for stage in task["plan"]["stages"])
    stack.engine.claim("readonly-worker", ["codex"])
    result = stack.engine.submit_stage_result(task["id"], "Audit completed", {
        "branch_name": f"agent/{task['id']}", "pushed": True,
    })
    assert result["status"] == "in_review"
    assert result["artifacts"]["branch_name"] == f"agent/{task['id']}"
    assert result["artifacts"].get("pushed") is not True

    stack.db.update_task(task["id"], pr_number=42,
                         pr_url="https://github.com/ningzio/agent-todo/pull/42",
                         pr_state="pending", pr_base="main")
    completed = stack.engine.complete_task(task["id"])

    assert completed["status"] == "done" and completed["pr_state"] == "none"
    assert all(completed[key] is None for key in ("pr_number", "pr_url", "pr_base"))
    assert stack.db.list_merge_jobs(task["id"], limit=10) == []
    events = [event["event_type"] for event in stack.db.list_events(task["id"])]
    assert "pr_pending" not in events and "pr_diff_check_failed" not in events


def test_legacy_empty_branch_is_backfilled_at_complete_time(stack, monkeypatch):
    result = submit_code(stack, code_task(stack))
    assert result["pr_state"] == "pending"
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))

    assert stack.engine.complete_task(result["id"])["status"] == "done"
    task = stack.db.get_task(result["id"])
    assert task["pr_state"] == "not_required" and task["pr_number"] is None
    # This legacy task was first observed while GitHub diff checks were
    # unavailable, so any existing historical job is retained but not queued.
    assert all(job["status"] not in {"pending", "prechecking", "queued", "running"}
               for job in stack.db.list_merge_jobs(result["id"], limit=10))


def test_empty_remote_ref_is_not_exempted_before_verified_publish(stack, monkeypatch):
    task = stack.engine.create_task(TaskCreate(title="Legacy publisher", repo="agent-todo"))
    stack.engine.claim("old", ["codex"])
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))

    result = stack.engine.submit_stage_result(
        task["id"], "Executor report", {"branch_name": f"agent/{task['id']}"},
    )
    assert result["status"] == "in_review" and result["pr_state"] == "pending"
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(task["id"])
    assert stack.db.list_merge_jobs(task["id"], limit=10) == []


def test_branch_force_pushed_back_to_base_revokes_existing_pr(stack, monkeypatch):
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(True, "a" * 40, "b" * 40))
    task = submit_code(stack, code_task(stack))
    stack.engine.set_task_pr(task["id"], 12, "open")
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))

    result = stack.engine.sync_pr_state(task["id"])
    assert result["pr_state"] == "not_required"
    assert result["pr_number"] is None and result["pr_url"] is None


def test_diff_check_failure_revokes_stale_no_pr_exemption(stack, monkeypatch):
    result = submit_code(stack, code_task(stack))
    task_id = result["id"]
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(False, "a" * 40, "a" * 40))
    assert stack.engine.sync_pr_state(task_id)["pr_state"] == "not_required"

    def unavailable(*args, **kwargs):
        from server.github import GitHubError
        raise GitHubError("remote unavailable")

    monkeypatch.setattr(stack.engine.github, "compare_branches", unavailable)
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(task_id)
    assert stack.db.get_task(task_id)["status"] == "in_review"
    assert stack.db.get_task(task_id)["pr_state"] == "pending"


def test_merged_pr_remains_valid_when_current_branch_still_differs(stack, monkeypatch):
    result = submit_code(stack, code_task(stack))
    task_id = result["id"]
    stack.engine.set_task_pr(task_id, 12, "merged")
    monkeypatch.setattr(stack.engine.github, "compare_branches",
                        lambda repo, base, head: BranchComparison(True, "a" * 40, "b" * 40))
    assert stack.engine.complete_task(task_id)["status"] == "done"


def mock_branch_comparison(stack, monkeypatch, comparison_response):
    calls = []

    def github(request):
        calls.append(request)
        if "/branches/" in request.url.path:
            branch = unquote(request.url.path.split("/branches/", 1)[1])
            commit, tree = (("a" * 40, "1" * 40) if branch == "main"
                            else ("b" * 40, "2" * 40))
            return httpx.Response(200, json={"name": branch,
                "commit": {"sha": commit, "commit": {"tree": {"sha": tree}}}})
        assert request.url.path == f"/repos/ningzio/agent-todo/compare/{'a' * 40}...{'b' * 40}"
        return httpx.Response(200, json=comparison_response)

    # Observe branch/comparison requests directly; mock_github consumes them
    # before handing requests to the PR handlers.
    stack.settings.github_token = SecretStr("test-pat-never-log")
    original_client = httpx.Client
    monkeypatch.setattr("server.github.httpx.Client", lambda **kw: original_client(
        **kw, transport=httpx.MockTransport(github),
    ))
    client = GitHubClient(stack.settings)
    monkeypatch.setattr(client, "compare_branches", ORIGINAL_COMPARE.__get__(client))
    return client, calls


@pytest.mark.parametrize(("status", "ahead", "merge_base", "has_diff"), [
    ("behind", 0, "b" * 40, False),
    ("ahead", 2, "a" * 40, True),
    ("diverged", 1, "c" * 40, True),
])
def test_github_branch_comparison_reads_remote_tree_and_ancestry(
    stack, monkeypatch, status, ahead, merge_base, has_diff,
):
    client, calls = mock_branch_comparison(stack, monkeypatch, {
        "base_commit": {"sha": "a" * 40}, "merge_base_commit": {"sha": merge_base},
        "ahead_by": ahead, "status": status,
    })
    comparison = client.compare_branches("ningzio/agent-todo", "main", "agent/T-322")
    assert comparison == BranchComparison(has_diff, "a" * 40, "b" * 40)
    assert len(calls) == 3 and "/compare/" in calls[-1].url.path
    assert calls[-1].url.params["per_page"] == "1"


@pytest.mark.parametrize("invalid_fields", [
    pytest.param({"base_commit": {"sha": "c" * 40}}, id="base-mismatch"),
    pytest.param({"status": "unknown"}, id="invalid-status"),
    pytest.param({"ahead_by": -1}, id="negative-ahead"),
    pytest.param({"ahead_by": True}, id="boolean-ahead"),
    pytest.param({"ahead_by": 0.0}, id="float-ahead"),
    pytest.param({"ahead_by": "0"}, id="string-ahead"),
])
def test_github_branch_comparison_rejects_invalid_ancestry(stack, monkeypatch, invalid_fields):
    client, _ = mock_branch_comparison(stack, monkeypatch, {
        "base_commit": {"sha": "a" * 40}, "merge_base_commit": {"sha": "b" * 40},
        "ahead_by": 0, "status": "behind", **invalid_fields,
    })
    with pytest.raises(GitHubError, match="does not contain valid ancestry"):
        client.compare_branches("ningzio/agent-todo", "main", "agent/T-322")


def test_legacy_tasks_table_migrates_to_allow_not_required(tmp_path):
    import sqlite3

    path = tmp_path / "legacy-pr-state.db"
    old_columns = dict(TASK_COLUMNS)
    old_columns["pr_state"] = "TEXT NOT NULL DEFAULT 'none' CHECK(pr_state IN ('none','pending','open','merged','closed'))"
    definitions = ",\n".join(f"{name} {definition}" for name, definition in old_columns.items())
    with sqlite3.connect(path) as conn:
        conn.execute(f"CREATE TABLE tasks ({definitions})")
        conn.execute("INSERT INTO tasks(id,title,workflow_type,current_stage,stage_executor,status,created_at,updated_at) "
                     "VALUES('T-322','attachment-only','simple','execute','codex','in_review','now','now')")

    db = Database(str(path))
    try:
        task = db.get_task("T-322")
        assert task["title"] == "attachment-only" and task["pr_state"] == "none"
        assert db.update_task("T-322", pr_state="not_required")["pr_state"] == "not_required"
        with pytest.raises(sqlite3.IntegrityError):
            db.update_task("T-322", pr_state="invalid")
        assert db._conn.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        db.close()


def test_complete_refreshes_merged_and_closed_events_survive_rejection(stack, monkeypatch):
    state = pull()

    def github(request):
        return httpx.Response(200, json=[state] if request.url.path.endswith("/pulls") else state)

    mock_github(stack, monkeypatch, github)
    result = submit_code(stack, code_task(stack))
    tid = result["id"]
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(tid)
    state = pull(state="closed")
    with pytest.raises(EngineError, match="closed.*Reopen"):
        stack.engine.complete_task(tid)
    assert stack.db.get_task(tid)["pr_state"] == "closed"
    assert "pr_closed" in [e["event_type"] for e in stack.db.list_events(tid)]
    state = pull(state="closed", merged=True)
    assert stack.engine.complete_task(tid)["status"] == "done"
    assert stack.db.get_task(tid)["pr_state"] == "merged"
    assert [e["event_type"] for e in stack.db.list_events(tid)].count("pr_merged") == 1


@pytest.mark.parametrize("repo", [None, "agent-todo"])
def test_non_code_tasks_do_not_need_pr(stack, repo):
    task = stack.engine.create_task(TaskCreate(title="Research", repo=repo, workflow_type="research"))
    stack.engine.claim("research", ["antigravity"])
    result = stack.engine.submit_stage_result(task["id"], "Research report")
    assert result["status"] == "in_review"
    assert result["pr_state"] == "none"
    assert all(result[key] is None for key in ("pr_number", "pr_url", "pr_base"))
    assert stack.engine.complete_task(task["id"])["status"] == "done"


def test_readonly_research_reported_main_branch_does_not_enter_pr_gate(stack):
    task = stack.engine.create_task(TaskCreate(
        title="Cue read-only acceptance", repo="agent-todo", workflow_type="research",
    ))
    stack.engine.claim("cue", ["antigravity"])

    result = stack.engine.submit_stage_result(
        task["id"], "Read-only acceptance report", {"branch_name": "main"},
    )

    assert result["permission_mode"] == "readonly"
    assert result["status"] == "in_review" and result["pr_state"] == "none"
    events = stack.db.list_events(task["id"])
    assert not {"pr_pending", "pr_diff_check_failed"} & {event["event_type"] for event in events}
    assert stack.engine.complete_task(task["id"])["status"] == "done"


def test_readonly_research_cannot_self_report_a_published_branch(stack):
    task = stack.engine.create_task(TaskCreate(
        title="Cue read-only acceptance with branch claim",
        repo="agent-todo", workflow_type="research",
    ))
    stack.engine.claim("cue", ["antigravity"])

    result = stack.engine.submit_stage_result(
        task["id"], "Read-only acceptance report",
        {"branch_name": f"agent/{task['id']}", "pushed": True},
    )

    assert result["artifacts"]["branch_name"] == f"agent/{task['id']}"
    assert result["artifacts"].get("pushed") is not True
    assert result["status"] == "in_review" and result["pr_state"] == "none"
    assert stack.engine.complete_task(task["id"])["status"] == "done"


def test_readonly_research_clears_legacy_pending_pr_before_completion(stack):
    task = stack.engine.create_task(TaskCreate(
        title="Legacy Cue read-only acceptance", repo="agent-todo", workflow_type="research",
    ))
    stack.engine.claim("cue", ["antigravity"])
    result = stack.engine.submit_stage_result(
        task["id"], "Read-only acceptance report", {"branch_name": "main"},
    )
    assert result["status"] == "in_review" and result["pr_state"] == "none"

    # Model a task created by the previous implementation, which persisted a
    # pending PR state despite having no task-owned published branch.
    stack.db.update_task(task["id"], pr_state="pending", pr_base="main")
    completed = stack.engine.complete_task(task["id"])

    assert completed["status"] == "done" and completed["pr_state"] == "none"
    assert completed["pr_number"] is None and completed["pr_url"] is None
    assert completed["pr_base"] is None
    correction = next(event for event in stack.db.list_events(task["id"])
                      if event["event_type"] == "pr_updated")
    assert correction["payload"]["reason"] == "no_published_task_branch"


@pytest.mark.parametrize("failure", [401, 403, 422, 500, "timeout", "invalid-json", "invalid-pr"])
def test_github_failures_are_pending_and_never_expose_token(stack, monkeypatch, failure, caplog):
    def github(request):
        if failure == "timeout":
            raise httpx.ReadTimeout("test-pat-never-log", request=request)
        if failure == "invalid-json":
            return httpx.Response(200, text="test-pat-never-log")
        if failure == "invalid-pr":
            return httpx.Response(200, json=[{"number": "test-pat-never-log"}])
        return httpx.Response(failure, json={"message": "test-pat-never-log"})

    mock_github(stack, monkeypatch, github)
    task = submit_code(stack, code_task(stack))
    assert task["status"] == "in_review" and task["pr_state"] == "pending"
    assert len(stack.db.list_outbox()) == 1
    serialized = json.dumps(stack.engine.task_detail(task["id"])) + caplog.text + repr(stack.settings)
    assert "test-pat-never-log" not in serialized
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(task["id"])


@pytest.mark.parametrize("options, expected", [
    ({}, "main"), ({"base_branch": "release/v2"}, "release/v2"),
    ({"pr_base": "release/v3"}, "release/v3"),
    ({"integration_branch": "agent/T-100", "base_branch": "main"}, "agent/T-100"),
])
def test_pr_target_base(stack, monkeypatch, options, expected):
    def github(request):
        if request.method == "GET":
            assert request.url.params["base"] == expected
            return httpx.Response(200, json=[])
        assert json.loads(request.content)["base"] == expected
        return httpx.Response(201, json=pull(base=expected))

    mock_github(stack, monkeypatch, github)
    result = submit_code(stack, code_task(stack, **options))
    assert result["pr_base"] == expected and result["pr_state"] == "open"


def test_manual_pr_backfill_without_token_is_audited(stack):
    task = submit_code(stack, code_task(stack))
    tid = task["id"]
    assert stack.engine.set_task_pr(tid, 12)["pr_state"] == "open"
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(tid)
    stack.engine.set_task_pr(tid, 12, "closed")
    with pytest.raises(EngineError, match="closed.*Reopen"):
        stack.engine.complete_task(tid)
    stack.engine.set_task_pr(tid, 13, "merged")
    assert stack.engine.complete_task(tid)["status"] == "done"
    events = [e["event_type"] for e in stack.db.list_events(tid)]
    assert events.count("pr_created") == 2 and events.count("pr_closed") == 1 and events.count("pr_merged") == 1


def test_preexisting_pr_and_repeated_finalizer_are_idempotent(stack, monkeypatch):
    calls = []

    def github(request):
        calls.append(request)
        assert request.method == "GET"
        return httpx.Response(200, json=[pull()])

    mock_github(stack, monkeypatch, github)
    task = code_task(stack)
    result = submit_code(stack, task)
    submit_code(stack, task)
    assert result["pr_number"] == 12 and len(calls) == 1
    assert [e["event_type"] for e in stack.db.list_events(task["id"])].count("pr_created") == 1


def test_legacy_finalizer_discovers_branch_after_mcp_submission(stack, monkeypatch):
    mock_github(stack, monkeypatch, lambda req: httpx.Response(200, json=[pull()]))
    e = stack.engine
    task = e.create_task(TaskCreate(title="legacy", repo="agent-todo"))
    e.claim("old", ["codex"])
    result = e.submit_stage_result(task["id"], "Executor report")
    assert result["pr_state"] == "none"
    result = e.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="old", artifacts={"branch_name": f"agent/{task['id']}"},
    ))
    assert result["status"] == "in_review" and result["pr_state"] == "open"


def test_failed_push_checkpoint_does_not_create_pr(stack, monkeypatch):
    def unexpected(request):
        pytest.fail("GitHub must not be called before verified push")

    mock_github(stack, monkeypatch, unexpected)
    task = code_task(stack)
    tid = task["id"]
    e = stack.engine
    claim_id = stack.db.get_task(tid)["session_refs"]["execute"]["claim_id"]
    e.submit_stage_result(tid, "done", {"branch_name": f"agent/{tid}", "commit_sha": "abc123"})
    result = e.finalize_from_worker(tid, WorkerFinalizeRequest(
        worker_id="dev", stage="execute", stage_attempt_id=claim_id,
        artifacts={"branch_name": f"agent/{tid}", "commit_sha": "abc123"},
        push_checkpoint=PushCheckpoint(branch_name=f"agent/{tid}", local_sha="abc123", error="push failed"),
    ))
    assert result["status"] == "blocked" and result["pr_state"] == "none"


def test_sync_failure_preserves_last_known_state_and_records_failure(stack, monkeypatch):
    task = submit_code(stack, code_task(stack))
    stack.engine.set_task_pr(task["id"], 12)
    mock_github(stack, monkeypatch, lambda req: httpx.Response(503, json={"message": "test-pat-never-log"}))
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(task["id"])
    assert stack.db.get_task(task["id"])["pr_state"] == "open"
    events = stack.db.list_events(task["id"])
    assert events[-1]["event_type"] == "pr_sync_failed"
    assert "test-pat-never-log" not in json.dumps(events)


def test_sync_rejects_foreign_pr_and_ignores_executor_pr_state(stack, monkeypatch):
    task = code_task(stack)
    stack.engine.submit_stage_result(task["id"], "done", {
        "branch_name": f"agent/{task['id']}", "pr_state": "merged", "pr_number": 12,
    })
    submit_code(stack, task)
    stack.engine.set_task_pr(task["id"], 12)
    mock_github(stack, monkeypatch, lambda req: httpx.Response(200, json=pull(merged=True, head="agent/T-999")))
    with pytest.raises(EngineError, match="pr_state=merged"):
        stack.engine.complete_task(task["id"])
    assert stack.db.get_task(task["id"])["pr_state"] == "open"


def test_existing_database_migrates_pr_defaults_and_preserves_history(tmp_path):
    from server.db import Database

    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL, "
                     "workflow_type TEXT NOT NULL, current_stage TEXT NOT NULL, stage_executor TEXT NOT NULL, "
                     "status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)")
        conn.execute("INSERT INTO tasks VALUES ('T-1', 'Legacy task', 'simple', 'execute', 'codex', "
                     "'in_review', '2026-12-01', '2026-12-01')")
    db = Database(str(path))
    try:
        task = db.get_task("T-1")
        assert task["status"] == "in_review" and task["title"] == "Legacy task"
        assert task["pr_state"] == "none" and task["updated_at"] == "2026-12-01"
        assert all(task[key] is None for key in ("pr_number", "pr_url", "pr_base", "integration_branch"))
        db.update_task("T-1", pr_state="pending", pr_base="main")
        db.add_event("T-1", "system", "pr_pending", "no token")
        with pytest.raises(sqlite3.IntegrityError):
            db.update_task("T-1", pr_state="bad")
    finally:
        db.close()
    db = Database(str(path))
    try:
        assert db.get_task("T-1")["pr_state"] == "pending"
        assert db.list_events("T-1")[0]["event_type"] == "pr_pending"
    finally:
        db.close()


def test_dotenv_loads_hub_only_github_configuration(tmp_path, monkeypatch):
    from server.config import Settings

    for variable in ("GITHUB_TOKEN", "GITHUB_REPOS", "HUB_PUBLIC_URL"):
        monkeypatch.delenv(variable, raising=False)
    env = tmp_path / ".env"
    env.write_text('GITHUB_TOKEN=test-pat\nGITHUB_REPOS={"app":"example/app"}\nHUB_PUBLIC_URL=https://hub.example\n')
    settings = Settings(_env_file=env)
    assert settings.github_token.get_secret_value() == "test-pat"
    assert settings.github_repos == {"app": "example/app"}
    assert settings.hub_public_url == "https://hub.example"
    assert "test-pat" not in repr(settings)


def test_pending_recovers_when_token_is_added(stack, monkeypatch):
    task = submit_code(stack, code_task(stack))
    assert task["pr_state"] == "pending"
    mock_github(stack, monkeypatch, lambda req: httpx.Response(200, json=[pull()]))
    result = stack.engine.sync_pr_state(task["id"])
    assert result["pr_state"] == "open" and result["pr_number"] == 12
    events = [e["event_type"] for e in stack.db.list_events(task["id"])]
    assert events.count("pr_created") == 1 and events.count("pr_pending") == 1


def test_post_race_recovers_existing_pr_without_duplicates(stack, monkeypatch):
    calls = []

    def github(request):
        calls.append(request.method)
        if request.method == "POST":
            return httpx.Response(422, json={"message": "already exists"})
        return httpx.Response(200, json=[] if len(calls) == 1 else [pull()])

    mock_github(stack, monkeypatch, github)
    task = submit_code(stack, code_task(stack))
    assert task["pr_state"] == "open"
    assert calls == ["GET", "POST", "GET"]
    assert [e["event_type"] for e in stack.db.list_events(task["id"])].count("pr_created") == 1


def test_dev_report_retained_in_pr_after_review_and_rework_reuses_pr(stack, monkeypatch):
    e = stack.engine
    calls = []

    def github(request):
        calls.append(request.method)
        if request.method == "GET":
            return httpx.Response(200, json=[])
        body = json.loads(request.content)["body"]
        assert "original executor report" in body
        assert "review says LGTM" not in body
        return httpx.Response(201, json=pull())

    mock_github(stack, monkeypatch, github)
    task = e.create_task(TaskCreate(title="dev review", repo="agent-todo", workflow_type="dev_review"))
    tid = task["id"]
    e.claim("dev", ["codex"])
    e.submit_stage_result(tid, "original executor report", {"branch_name": f"agent/{tid}", "commit_sha": "abc123"})
    assert calls == []  # review is queued; task has not entered in_review yet
    e.claim("reviewer", ["antigravity"])
    e.submit_stage_result(tid, "review says LGTM", verdict="approved")
    e.request_rework(tid, "another test")
    e.claim("dev", ["codex"])
    e.submit_stage_result(tid, "fixed", {"branch_name": f"agent/{tid}"})
    e.claim("reviewer", ["antigravity"])
    final = e.submit_stage_result(tid, "approved again", verdict="approved")
    assert final["pr_number"] == 12 and final["pr_state"] == "open"
    assert calls == ["GET", "POST"]


def test_design_gate_does_not_create_pr_for_design_only_checkout(stack, monkeypatch):
    mock_github(stack, monkeypatch, lambda req: pytest.fail("design gate must not create PR"))
    e = stack.engine
    task = e.create_task(TaskCreate(title="design", repo="agent-todo", workflow_type="design_first"))
    e.claim("design", ["codex"])
    gate = e.submit_stage_result(task["id"], "design only", {"branch_name": "design-only"})
    assert gate["current_stage"] == "design_review" and gate["pr_state"] == "none"
    assert gate["artifacts"] == {}


def test_rework_after_merge_requires_pr_for_new_commit(stack, monkeypatch):
    task = submit_code(stack, code_task(stack))
    tid = task["id"]
    e = stack.engine
    e.set_task_pr(tid, 12, "merged")
    rework = e.request_rework(tid, "add another fix")
    assert rework["pr_number"] is None and rework["pr_state"] == "pending"

    def github(request):
        if request.method == "GET":
            return httpx.Response(200, json=[pull(state="closed", merged=True)])
        new = pull(13)
        new["head"]["sha"] = "def456"
        return httpx.Response(201, json=new)

    mock_github(stack, monkeypatch, github)
    e.claim("dev", ["codex"])
    result = e.submit_stage_result(tid, "additional fix", {"branch_name": f"agent/{tid}", "commit_sha": "def456"})
    assert result["status"] == "in_review" and result["pr_number"] == 13 and result["pr_state"] == "open"
