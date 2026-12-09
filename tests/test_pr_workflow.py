from __future__ import annotations

import json
import sqlite3

import httpx
import pytest
from pydantic import SecretStr

from server.engine import EngineError
from shared.models import TaskCreate, WorkerFinalizeRequest, PushCheckpoint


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
    from server.github import GitHubClient

    stack.settings.github_token = SecretStr("test-pat-never-log")
    original_client = httpx.Client
    monkeypatch.setattr("server.github.httpx.Client", lambda **kw: original_client(
        **kw, transport=httpx.MockTransport(handler),
    ))
    stack.engine.github = GitHubClient(stack.settings)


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
