from __future__ import annotations

import asyncio
import base64
import re
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from server.main import create_app
from shared.models import TaskCreate, WorkflowType
from worker.adapters.app_server import MODEL
from worker.adapters.base import ExecutionResult
from worker.config import WorkerConfig
from worker.hub_client import HubClient
from worker.main import WorkerDaemon, build_adapters
from worker.worktree import WorktreeManager
from shared.version import VersionInfo


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=str(cwd), check=True, capture_output=True)


from contextlib import asynccontextmanager


@asynccontextmanager
async def open_hub(settings):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://hub.test"
        ) as async_client:
            hub = HubClient(
                "http://hub.test", settings.worker_token, client=async_client
            )
            yield app, hub, async_client


async def _mcp_call(client: httpx.AsyncClient, token: str, tool: str, args: dict):
    r = await client.post(
        "/mcp/agent",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": args},
        },
    )
    assert r.status_code == 200, r.text
    return r.json()["result"]


async def test_daemon_reports_startup_version_on_first_and_every_heartbeat(tmp_path, settings, monkeypatch):
    reported = VersionInfo(sha="123456abcdef", package_version="0.1.0")
    monkeypatch.setattr("worker.hub_client.get_runtime_version", lambda: reported)
    async with open_hub(settings) as (app, hub, client):
        config = WorkerConfig(
            worker_id="version-test", hub_url="http://hub.test", worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
            scratch_root=str(tmp_path / "scratch"), worktree_root=str(tmp_path / "worktrees"),
        )
        daemon = WorkerDaemon(config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root), {})
        monkeypatch.setattr("worker.hub_client.get_runtime_version", lambda: VersionInfo(sha="abcdef123456"))
        for _ in range(2):
            await daemon.heartbeat_once()
            assert app.state.db.list_workers()[0]["version"] == reported.model_dump()
            # Remove only the stored value to prove the next heartbeat sends it again.
            with app.state.db.transaction() as connection:
                connection.execute("UPDATE workers SET version_json=NULL WHERE id='version-test'")


async def test_new_worker_heartbeat_is_compatible_with_old_hub(monkeypatch):
    from fastapi import FastAPI
    from pydantic import BaseModel

    class LegacyHeartbeat(BaseModel):
        worker_id: str
        capabilities: list[str]
        running_task_ids: list[str]

    app = FastAPI()
    seen = []

    # Use a real legacy-shaped Pydantic request (default extra=ignore).
    async def legacy_heartbeat(req: LegacyHeartbeat):
        seen.append(req.model_dump())
        return {"ok": True, "abort_task_ids": []}

    # With postponed annotations, FastAPI needs the local model resolved explicitly.
    legacy_heartbeat.__annotations__["req"] = LegacyHeartbeat
    app.post("/api/workers/heartbeat")(legacy_heartbeat)
    monkeypatch.setattr("worker.hub_client.get_runtime_version", lambda: VersionInfo(sha="abcdef123456"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://old-hub.test") as client:
        hub = HubClient("http://old-hub.test", "test-token", client=client)
        result = await hub.heartbeat(worker_id="new", name="New worker", capabilities=["codex"],
                                     max_concurrency=1, running_task_ids=[])
    assert result.abort_task_ids == []
    assert seen == [{"worker_id": "new", "capabilities": ["codex"], "running_task_ids": []}]


async def test_new_node_declaration_fields_are_ignored_by_old_mac_worker_schema(settings):
    from pydantic import BaseModel

    class LegacyStage(BaseModel):
        name: str
        default_executor: str
        required_capabilities: list[str]

    class LegacyPlan(BaseModel):
        stages: list[LegacyStage]

    class LegacyWorkerTask(BaseModel):
        id: str
        current_stage: str
        stage_executor: str
        permission_mode: str
        plan: LegacyPlan

    async with open_hub(settings) as (app, hub, _client):
        app.state.engine.create_task(TaskCreate(
            title="old Mac worker contract", repo="agent-todo",
        ))
        await hub.heartbeat(
            worker_id="legacy-mac", name="Legacy Mac worker", capabilities=["codex"],
            max_concurrency=1, running_task_ids=[],
        )
        payload = await hub.claim("legacy-mac", ["codex"])

    assert payload is not None
    stage_payload = payload["plan"]["stages"][0]
    assert "required_permissions" in stage_payload
    assert "session_permissions_max" in stage_payload
    assert "pinned_agent_id" in stage_payload
    legacy_task = LegacyWorkerTask.model_validate(payload)
    assert legacy_task.current_stage == legacy_task.plan.stages[0].name == "execute"
    assert legacy_task.stage_executor == "codex"


def _make_repo(tmp_path: Path) -> Path:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)
    repo = tmp_path / "app"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "T")
    (repo / "a.txt").write_text("base\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-m", "init")
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-u", "origin", "main")
    return repo


@pytest.mark.parametrize("provider", ["exec", "keyruo"], ids=["exec", "app-server"])
async def test_dev_exit_zero_without_submission_blocks_before_review(tmp_path, settings, provider):
    repo = _make_repo(tmp_path)
    # Exercise each actual adapter with a local process that emits a successful
    # turn and a plain summary. No Codex provider receives a request.
    binary = tmp_path / "fake-codex"
    report = "Development paused pending an operator decision."
    binary.write_text(f"#!{sys.executable}\n" + r"""
import json
import sys
from pathlib import Path

summary = "Development paused pending an operator decision."
if sys.argv[1] == "exec":
    Path(sys.argv[sys.argv.index("-o") + 1]).write_text(summary)
    print(json.dumps({"type": "thread.started", "thread_id": "fixture-thread"}))
else:
    def read():
        return json.loads(input())

    def send(**frame):
        print(json.dumps(frame), flush=True)

    msg = read()
    send(id=msg["id"], result={"userAgent": "agenttodo-worker/0.174.0 (fixture)"})
    assert read()["method"] == "initialized"
    msg = read()
    p = msg["params"]
    p["sandbox"] = {
        "type": "workspaceWrite",
        "writableRoots": p["config"]["sandbox_workspace_write"]["writable_roots"],
    }
    send(id=msg["id"], result=dict(p, thread={"id": "fixture-thread"}))
    msg = read()
    send(id=msg["id"], result={"turn": {"id": "turn"}})
    send(method="item/completed", params={
        "threadId": "fixture-thread", "turnId": "turn",
        "item": {"type": "agentMessage", "id": "message", "text": summary},
    })
    send(method="turn/completed", params={
        "threadId": "fixture-thread", "turn": {"id": "turn", "status": "completed"},
    })
""", encoding="utf-8")
    binary.chmod(0o700)
    home = tmp_path / "isolated-home"
    home.mkdir()

    async with open_hub(settings) as (app, hub, _):
        engine = app.state.engine
        task = engine.create_task(TaskCreate(
            title="Development requires explicit submission", workflow_type=WorkflowType.DEV_REVIEW,
            repo="app", base_branch="main", model=MODEL,
        ))
        tid = task["id"]
        config = WorkerConfig(
            worker_id="dev", hub_url="http://hub.test", worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
            codex_bin=str(binary), codex_write_sandbox="workspace-write", codex_provider=provider,
            keyruo_codex_home=home, keyruo_task_ids=[tid],
            repos={"app": str(repo)}, worktree_root=str(tmp_path / "wt"), scratch_root=str(tmp_path / "sc"),
        )
        daemon = WorkerDaemon(
            config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
            build_adapters(config),
        )
        assert await daemon.poll_once() is True
        await asyncio.gather(*list(daemon._running.values()))
        result = app.state.db.get_task(tid)
        assert (result["status"], result["current_stage"]) == ("blocked", "dev")
        assert result["needs_human"]
        assert "without submitting an explicit AgentTodo stage result" in result["blocking_question"]
        assert result["result_summary"] == report
        assert result["review_round"] == result["retry_count"] == 0
        assert result["locked_by_worker_id"] is None and result["lease_expires_at"] is None
        assert result["artifacts"]
        attempt = result["stage_history"][-1]
        assert attempt["outcome"] == "blocked" and attempt["summary"] == report
        assert attempt["session_ref"]["thread_id"] == "fixture-thread"
        assert attempt["session_ref"].get("provider") == ("keyruo" if provider == "keyruo" else None)
        events = app.state.db.list_events(tid)
        assert any(e["event_type"] == "finalized" and "exit_code=0" in e["content"] for e in events)
        assert not any(e["event_type"] == "stage_advanced" for e in events)
        assert engine.claim("reviewer", ["antigravity"]) is None
        block_event = next(e for e in events if e["event_type"] == "status_changed")
        assert block_event["payload"]["reason"] == "missing_stage_result"
        retried = engine.retry_stage(tid)
        assert (retried["status"], retried["current_stage"]) == ("queued", "dev")
        assert retried["stage_history"][-1] == attempt


async def test_daemon_reads_referenced_mac_report_through_agent_mcp(tmp_path, settings):
    """A new worker sees only a task reference; the source scratch is unavailable."""
    async with open_hub(settings) as (app, hub, client):
        engine = app.state.engine
        source = engine.create_task(TaskCreate(
            title="Mac research", workflow_type=WorkflowType.RESEARCH,
        ))
        assert engine.claim("mac", ["antigravity"])["id"] == source["id"]
        conclusions = "Google 主力\n三表\n白名单硬拦截"
        report = "调研过程：保留完整背景与证据。\n" * 2000 + "\n结论\n" + conclusions
        engine.submit_stage_result(source["id"], report)
        engine.complete_task(source["id"], "调研已验收")
        consumer = engine.create_task(TaskCreate(
            title="参考任务验收", description=f"依据见 {source['id']}",
        ))
        source_before = app.state.db.get_task(source["id"])
        pages = []

        class ReferenceReader:
            name = "codex"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                assert "agent_todo.get_task_detail" in prompt
                assert "result.next_offset as result_offset" in prompt
                context = await _mcp_call(client, settings.agent_mcp_token, "get_my_task", {
                    "task_id": task["id"],
                })
                referenced_id = re.fullmatch(r"依据见 (T-\d+)", context["structuredContent"]["description"])[1]
                # No source report or source scratch is passed to the executor.
                assert not list(handle.workdir.iterdir())
                offset, chunks = 0, []
                while offset is not None:
                    response = await _mcp_call(client, settings.agent_mcp_token, "get_task_detail", {
                        "task_id": referenced_id, "result_offset": offset, "events_limit": 0,
                    })
                    assert not response.get("isError"), response
                    page = response["structuredContent"]["result"]
                    pages.append(page["offset"])
                    chunks.append(page["text"])
                    offset = page["next_offset"]
                full = "".join(chunks)
                assert full == report
                # Derive the answer from the retrieved report, never the task brief.
                answer = full.split("\n结论\n", 1)[1]
                response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", {
                    "task_id": task["id"], "summary": answer,
                })
                assert not response.get("isError"), response
                return ExecutionResult(exit_code=0, summary="executor finished")

        config = WorkerConfig(
            worker_id="osaka", hub_url="http://hub.test", worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
            scratch_root=str(tmp_path / "osaka-scratch"), worktree_root=str(tmp_path / "worktrees"),
        )
        daemon = WorkerDaemon(
            config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
            {"codex": ReferenceReader()},
        )
        assert await daemon.poll_once() is True
        await asyncio.gather(*list(daemon._running.values()))
        result = app.state.db.get_task(consumer["id"])
        assert result["status"] == "in_review"
        assert result["result_summary"] == conclusions
        assert len(pages) > 1
        assert app.state.db.get_task(source["id"]) == source_before


@pytest.mark.parametrize("include_review", [False, True])
async def test_design_first_daemon_gate_rework_and_isolated_development(tmp_path, settings, include_review):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, client):
        runs = []

        class DesignAndDevelop:
            name = "codex"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                stage, tid = task["current_stage"], task["id"]
                runs.append(stage)
                assert handle.output_dir.name == stage
                if stage == "design":
                    assert is_resume is False
                    assert handle.branch_name is None and handle.workdir.name.endswith("-design")
                    assert "human approval is required before development" in prompt
                    preview = handle.output_dir / f"design-{len(runs)}.html"
                    preview.write_text(f"<h1>Design revision {len(runs)}</h1>")
                    response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", {
                        "task_id": tid, "summary": preview.read_text(), "output_files": [str(preview)],
                        "attachments": [{"filename": preview.name, "media_type": "text/html",
                                         "content_base64": base64.b64encode(preview.read_bytes()).decode()}],
                    })
                else:
                    assert stage == "develop"
                    assert "Implement the approved design" in prompt
                    context = await _mcp_call(client, settings.agent_mcp_token, "get_my_task", {"task_id": tid})
                    approved = context["structuredContent"]["design"]["design"]
                    assert "Design revision 2" in approved["summary"]
                    assert len(approved["attachment_ids"]) == 1
                    attachment = await _mcp_call(client, settings.agent_mcp_token, "get_attachment", {
                        "task_id": tid, "attachment_id": approved["attachment_ids"][0],
                    })
                    assert base64.b64decode(attachment["structuredContent"]["content_base64"]) == b"<h1>Design revision 2</h1>"
                    assert not list(handle.workdir.glob("design*"))
                    (handle.workdir / "feature.txt").write_text("approved design implemented\n")
                    (handle.output_dir / "tests.log").write_text("development tests passed\n")
                    response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", {
                        "task_id": tid, "summary": "Implemented approved design",
                    })
                assert not response.get("isError"), response
                return ExecutionResult(exit_code=0, summary=f"Finished {stage}",
                                       session_ref={"executor": "codex", "thread_id": f"{stage}-{len(runs)}"})

        class Review:
            name = "antigravity"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                runs.append("review")
                assert handle.output_dir is None
                assert (handle.workdir / "feature.txt").read_text() == "approved design implemented\n"
                response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", {
                    "task_id": task["id"], "summary": "Reviewed implementation", "verdict": "approved",
                })
                assert not response.get("isError"), response
                return ExecutionResult(exit_code=0, summary="Reviewed", session_ref={"session_id": "review-session"})

        cfg = WorkerConfig(
            worker_id="design-worker", hub_url="http://hub.test", worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token, capabilities=["codex", "antigravity"],
            repos={"app": str(repo)}, worktree_root=str(tmp_path / "wt"), scratch_root=str(tmp_path / "sc"),
        )
        daemon = WorkerDaemon(cfg, hub, WorktreeManager(cfg.repos, cfg.worktree_root, cfg.scratch_root),
                              {"codex": DesignAndDevelop(), "antigravity": Review()})
        task = app.state.engine.create_task(TaskCreate(
            title="Design-first daemon", workflow_type="design_first", include_review=include_review,
            repo="app", base_branch="main",
        ))
        tid = task["id"]

        async def run_one():
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))

        await run_one()
        assert app.state.db.get_task(tid)["current_stage"] == "design_review"
        assert app.state.db.get_task(tid)["artifacts"] == {}
        assert await daemon.poll_once() is False
        app.state.engine.request_design_rework(tid, "Make the action clearer", actor="admin")
        await run_one()
        assert await daemon.poll_once() is False
        gate = app.state.db.get_task(tid)
        assert gate["session_refs"]["design"]["thread_id"] == "design-2"
        assert len(app.state.engine.list_attachments(tid)) == 2
        app.state.engine.approve_design(tid, actor="admin")
        await run_one()
        developed = app.state.db.get_task(tid)
        assert developed["artifacts"]["changed_files"] == ["feature.txt"]
        assert developed["session_refs"]["develop"]["commit_sha"] == developed["artifacts"]["commit_sha"]
        assert developed["artifacts"]["output_files"] == [str(tmp_path / "sc" / tid / "develop" / "tests.log")]
        assert developed["current_stage"] == ("review" if include_review else "develop")
        if include_review:
            await run_one()
        final = app.state.db.get_task(tid)
        assert final["status"] == "in_review"
        assert runs == ["design", "design", "develop"] + (["review"] if include_review else [])
        assert await daemon.poll_once() is False
        remote_files = subprocess.check_output(
            ["git", "ls-tree", "-r", "--name-only", f"agent/{tid}"], cwd=tmp_path / "origin.git", text=True,
        ).splitlines()
        assert remote_files == ["a.txt", "feature.txt"]


async def test_daemon_end_to_end_dev_review_with_real_git_and_mcp(
    tmp_path, settings
):
    async with open_hub(settings) as (app, hub, async_client):
        await _run_e2e(tmp_path, settings, app, hub, async_client)


async def test_cross_node_review_waits_for_dev_push_and_readback(tmp_path, settings, monkeypatch):
    repo = _make_repo(tmp_path)
    reviewer_repo = tmp_path / "reviewer-repo"
    _git(tmp_path, "clone", "--branch", "main", str(tmp_path / "origin.git"), str(reviewer_repo))
    before_push, allow_push = asyncio.Event(), asyncio.Event()
    before_readback, allow_readback = asyncio.Event(), asyncio.Event()
    sha = ""
    reviewed = []
    async with open_hub(settings) as (app, hub, client):
        class Writer:
            name = "codex"

            async def run(self, task, handle, prompt, **kwargs):
                nonlocal sha
                (handle.workdir / "feature.py").write_text("published = True\n")
                _git(handle.workdir, "add", "feature.py")
                _git(handle.workdir, "commit", "-m", "cross-node feature")
                sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=handle.workdir, text=True).strip()
                response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", {
                    "task_id": task["id"], "summary": "complete dev report",
                    "attempt_id": task["session_refs"]["dev"]["claim_id"],
                    "branch_name": handle.branch_name, "commit_sha": sha,
                })
                assert not response.get("isError"), response
                return ExecutionResult(exit_code=0, summary="short fallback")

        class Reviewer:
            name = "antigravity"

            async def run(self, task, handle, prompt, **kwargs):
                assert handle.repo_path == reviewer_repo
                assert handle.output_dir is None
                assert subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=handle.workdir, text=True).strip() == sha
                assert task["artifacts"]["commit_sha"] == sha and task["artifacts"]["pushed"]
                assert (handle.workdir / "feature.py").read_text() == "published = True\n"
                assert subprocess.check_output(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=handle.workdir, text=True).strip() == "HEAD"
                reviewed.append(sha)
                response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", {
                    "task_id": task["id"], "summary": "review approved", "verdict": "approved",
                    "attempt_id": task["session_refs"]["review"]["claim_id"],
                })
                assert not response.get("isError"), response
                return ExecutionResult(exit_code=0, summary="reviewed")

        def node(worker_id, repo_path, adapter):
            cfg = WorkerConfig(
                worker_id=worker_id, hub_url="http://hub.test", worker_token=settings.worker_token,
                agent_mcp_token=settings.agent_mcp_token, capabilities=[adapter.name],
                repos={"app": str(repo_path)}, worktree_root=str(tmp_path / worker_id / "wt"),
                scratch_root=str(tmp_path / worker_id / "scratch"),
            )
            manager = WorktreeManager(cfg.repos, cfg.worktree_root, cfg.scratch_root)
            return WorkerDaemon(cfg, hub, manager, {adapter.name: adapter})

        developer = node("dev-node", repo, Writer())
        reviewer = node("review-node", reviewer_repo, Reviewer())
        real_git = developer.worktrees._git
        reads = 0

        async def pause_publish(cwd, *args, **kwargs):
            nonlocal reads
            if args[0] == "push":
                before_push.set()
                await allow_push.wait()
            elif args[0] == "ls-remote":
                reads += 1
                if reads == 2:
                    before_readback.set()
                    await allow_readback.wait()
            return await real_git(cwd, *args, **kwargs)

        monkeypatch.setattr(developer.worktrees, "_git", pause_publish)
        task = app.state.engine.create_task(TaskCreate(title="cross-node delivery", repo="app", workflow_type="dev_review"))
        tid = task["id"]
        assert await developer.poll_once()
        running = list(developer._running.values())
        try:
            await asyncio.wait_for(before_push.wait(), timeout=10)
            pending = app.state.db.get_task(tid)
            assert (pending["status"], pending["current_stage"]) == ("running", "dev")
            assert pending["result_summary"] == "complete dev report"
            assert pending["session_refs"]["dev"]["pending_submission"]
            assert await reviewer.poll_once() is False
            assert not app.state.db.list_outbox()
            assert subprocess.run(["git", "cat-file", "-e", sha], cwd=reviewer_repo, capture_output=True).returncode != 0
            allow_push.set()
            await asyncio.wait_for(before_readback.wait(), timeout=10)
            assert subprocess.check_output(["git", "ls-remote", "origin", f"refs/heads/agent/{tid}"], cwd=repo, text=True).split()[0] == sha
            # Pushed bytes alone do not release the pending report before verification.
            assert await reviewer.poll_once() is False
        finally:
            allow_push.set()
            allow_readback.set()
            await asyncio.wait_for(asyncio.gather(*running), timeout=10)
        published = app.state.db.get_task(tid)
        assert (published["status"], published["current_stage"]) == ("queued", "review")
        assert published["result_summary"] == "complete dev report"
        assert await reviewer.poll_once()
        await asyncio.gather(*list(reviewer._running.values()))
        assert reviewed == [sha]
        assert app.state.db.get_task(tid)["status"] == "in_review"


@pytest.mark.parametrize("submit_mcp", [False, True])
@pytest.mark.parametrize("remote_state", ["missing", "behind", "matches", "reject", "bad_readback"])
async def test_daemon_finalize_checks_remote_before_review(tmp_path, settings, monkeypatch, submit_mcp, remote_state):
    repo = _make_repo(tmp_path)
    origin = tmp_path / "origin.git"
    if remote_state == "reject":
        hook = origin / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o755)
    report = "Full MCP report and test evidence" if submit_mcp else "worker fallback report"
    async with open_hub(settings) as (app, hub, client):
        cfg = WorkerConfig(
            worker_id="push-check", hub_url="http://hub.test", worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
            repos={"app": str(repo)}, worktree_root=str(tmp_path / "wt"),
            scratch_root=str(tmp_path / "scratch"), auto_push_branch=False,
        )
        manager = WorktreeManager(cfg.repos, cfg.worktree_root, cfg.scratch_root, auto_push=False)
        network_calls = []
        real_git = manager._git
        sha = ""

        async def record_git(cwd, *args, **kw):
            if args[0] in {"push", "ls-remote"}:
                network_calls.append(args[0])
                state = app.state.db.get_task(task["id"])
                assert state["status"] == "running"
                assert not app.state.db.list_outbox()
            if remote_state == "bad_readback" and network_calls == ["ls-remote", "push", "ls-remote"]:
                if args[0] == "ls-remote":
                    return 0, "", ""
            return await real_git(cwd, *args, **kw)

        monkeypatch.setattr(manager, "_git", record_git)

        class Writer:
            name = "codex"

            async def run(self, task, handle, prompt, **kwargs):
                nonlocal sha
                if remote_state == "behind":
                    _git(handle.workdir, "push", "origin", f"HEAD:refs/heads/{handle.branch_name}")
                (handle.workdir / "feature.py").write_text("x = 1\n")
                _git(handle.workdir, "add", "feature.py")
                _git(handle.workdir, "commit", "-m", "feature")
                sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=handle.workdir, text=True).strip()
                if remote_state == "matches":
                    _git(handle.workdir, "push", "origin", f"HEAD:refs/heads/{handle.branch_name}")
                (handle.output_dir / "test.log").write_text("verified\n")
                if submit_mcp:
                    args = {
                        "task_id": task["id"], "summary": report,
                        "attempt_id": task["session_refs"]["execute"]["claim_id"],
                        "test_summary": "tests passed",
                        "attachments": [{"filename": "test.log", "content_base64": "b2s="}],
                    }
                    for _ in range(2):
                        response = await _mcp_call(client, settings.agent_mcp_token, "submit_stage_result", args)
                        assert not response.get("isError"), response
                    pending = app.state.db.get_task(task["id"])
                    assert pending["status"] == "running"
                    assert pending["result_summary"] == report
                    assert pending["stage_history"][-1]["outcome"] == "running"
                    assert len(app.state.engine.list_attachments(task["id"])) == 1
                return ExecutionResult(exit_code=0, summary=report if not submit_mcp else "short adapter summary",
                                       artifacts={"commit_sha": "incorrect", "pushed": True, "branch_name": "incorrect"})

        daemon = WorkerDaemon(cfg, hub, manager, {"codex": Writer()})
        task = app.state.engine.create_task(TaskCreate(title="push checkpoint", repo="app"))
        assert await daemon.poll_once()
        await asyncio.gather(*list(daemon._running.values()))
        final = app.state.db.get_task(task["id"])
        failed = remote_state in {"reject", "bad_readback"}
        assert final["status"] == ("blocked" if failed else "in_review")
        assert final["artifacts"]["pushed"] is not failed
        assert final["artifacts"]["branch_name"] == f"agent/{task['id']}"
        assert final["artifacts"]["commit_sha"] == sha
        assert final["artifacts"]["changed_files"] == ["feature.py"]
        assert final["artifacts"]["output_files"] == [str(tmp_path / "scratch" / task["id"] / "test.log")]
        assert final["locked_by_worker_id"] is None
        assert final["retry_count"] == 0
        assert final["stage_history"][-1]["outcome"] == ("blocked" if failed else "completed")
        if submit_mcp or not failed:
            assert final["result_summary"] == report
        events = app.state.db.list_events(task["id"])
        if failed:
            event = next(e for e in events if e["event_type"] == "finalize_push_failed")
            assert event["payload"]["local_sha"] == sha
            assert event["payload"]["branch_name"] == f"agent/{task['id']}"
            assert sha in event["content"] and "finalize_push_failed" in final["blocking_question"]
            assert "BLOCKED" in app.state.db.list_outbox()[0]["subject"]
            assert not any(e["event_type"] == "stage_completed" for e in events)
        else:
            remote = subprocess.check_output(
                ["git", "ls-remote", "origin", f"refs/heads/agent/{task['id']}"], cwd=repo, text=True,
            ).split()[0]
            assert remote == sha
            assert "IN_REVIEW" in app.state.db.list_outbox()[0]["subject"]
            assert len([e for e in events if e["event_type"] == "stage_completed"]) == int(submit_mcp)
        assert network_calls == (["ls-remote"] if remote_state == "matches" else
                                 ["ls-remote", "push"] if remote_state == "reject" else
                                 ["ls-remote", "push", "ls-remote"])


async def _run_e2e(tmp_path, settings, app, hub, async_client):
    repo = _make_repo(tmp_path)
    report = "Implemented feature. Verification: feature file committed; evidence kept outside git."
    screenshot_bytes = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )

    class FakeCodex:
        name = "codex"

        async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
            assert handle.output_dir == tmp_path / "sc" / task["id"]
            assert handle.output_dir.is_dir() and str(handle.output_dir) in prompt
            context = await _mcp_call(
                async_client, settings.agent_mcp_token, "get_my_task", {"task_id": task["id"]}
            )
            assert len(context["structuredContent"]["execution_rules"]) == 5
            (handle.output_dir / "report.md").write_text(report)
            (handle.output_dir / "screenshot.png").write_bytes(screenshot_bytes)
            (handle.workdir / "feat.txt").write_text("v1\n")
            _git(handle.workdir, "config", "user.email", "t@e.com")
            _git(handle.workdir, "config", "user.name", "T")
            _git(handle.workdir, "add", "feat.txt")
            _git(handle.workdir, "commit", "-m", "feat")
            await _mcp_call(
                async_client,
                settings.agent_mcp_token,
                "submit_stage_result",
                {
                    "task_id": task["id"], "summary": report,
                    # Deliberately omit the screenshot path: publish must discover it.
                    "output_files": [str(handle.output_dir / "report.md")],
                    "attachments": [{
                        "filename": "screenshot.png", "media_type": "image/png",
                        "content_base64": base64.b64encode(screenshot_bytes).decode(),
                    }],
                },
            )
            return ExecutionResult(
                exit_code=0,
                summary="implemented feature",
                session_ref={"executor": "codex", "thread_id": "th-99"},
            )

        async def close(self):
            pass

    class FakeAgy:
        name = "antigravity"

        async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
            assert (handle.workdir / "feat.txt").read_text() == "v1\n"
            await _mcp_call(
                async_client,
                settings.agent_mcp_token,
                "submit_stage_result",
                {
                    "task_id": task["id"],
                    "summary": "reviewed and approved",
                    "verdict": "approved",
                },
            )
            return ExecutionResult(
                exit_code=0,
                summary="reviewed and approved",
                session_ref={"executor": "antigravity", "session_id": "agy-1"},
            )

        async def close(self):
            pass

    cfg = WorkerConfig(
        worker_id="mac-local",
        hub_url="http://hub.test",
        worker_token=settings.worker_token,
        agent_mcp_token=settings.agent_mcp_token,
        capabilities=["codex", "antigravity", "macos"],
        repos={"app": str(repo)},
        worktree_root=str(tmp_path / "wt"),
        scratch_root=str(tmp_path / "sc"),
    )
    wt = WorktreeManager(cfg.repos, cfg.worktree_root, cfg.scratch_root, auto_push=True)
    daemon = WorkerDaemon(
        cfg, hub, wt, {"codex": FakeCodex(), "antigravity": FakeAgy()}
    )

    task = app.state.engine.create_task(
        TaskCreate(
            title="build feature",
            repo="app",
            base_branch="main",
            workflow_type=WorkflowType.DEV_REVIEW,
        )
    )

    # Run stage 1 (codex) then stage 2 (antigravity)
    assert await daemon.poll_once() is True
    await asyncio.gather(*list(daemon._running.values()))
    mid = app.state.db.get_task(task["id"])
    assert mid["status"] == "queued" and mid["current_stage"] == "review"
    assert mid["session_refs"]["dev"]["thread_id"] == "th-99"
    assert mid["artifacts"]["pushed"] is True
    assert mid["result_summary"] == report
    output_dir = tmp_path / "sc" / task["id"]
    assert mid["artifacts"]["output_dir"] == str(output_dir)
    assert mid["artifacts"]["output_files"] == [
        str(output_dir / "report.md"), str(output_dir / "screenshot.png"),
    ]
    assert mid["artifacts"]["changed_files"] == ["feat.txt"]
    assert "auto_commit_warnings" not in mid["artifacts"]
    remote_tree = subprocess.check_output(
        ["git", "ls-tree", "-r", "--name-only", f"agent/{task['id']}"], cwd=tmp_path / "origin.git",
        text=True,
    ).splitlines()
    assert remote_tree == ["a.txt", "feat.txt"]
    attachments = app.state.engine.list_attachments(task["id"])
    assert len(attachments) == 1 and attachments[0]["name"] == "screenshot.png"
    assert app.state.engine.attachments.file_path(attachments[0]).read_bytes() == screenshot_bytes

    assert await daemon.poll_once() is True
    await asyncio.gather(*list(daemon._running.values()))
    final = app.state.db.get_task(task["id"])
    assert final["status"] == "in_review"
    assert final["session_refs"]["review"]["session_id"] == "agy-1"
    assert len(app.state.db.list_outbox()) == 1
    assert app.state.db.get_task(task["id"])["artifacts"]["output_files"] == mid["artifacts"]["output_files"]


async def test_daemon_fallback_and_retry_failure(tmp_path, settings):
    async with open_hub(settings) as (app, hub, _async_client):
        await _run_fallback(tmp_path, settings, app, hub)


async def _run_fallback(tmp_path, settings, app, hub):

    class FailingCodex:
        name = "codex"

        async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
            return ExecutionResult(exit_code=1, summary="boom")

        async def close(self):
            pass

    cfg = WorkerConfig(
        worker_id="w1",
        hub_url="http://hub.test",
        worker_token=settings.worker_token,
        agent_mcp_token=settings.agent_mcp_token,
        capabilities=["codex"],
        worktree_root=str(tmp_path / "wt"),
        scratch_root=str(tmp_path / "sc"),
    )
    wt = WorktreeManager({}, cfg.worktree_root, cfg.scratch_root)
    daemon = WorkerDaemon(cfg, hub, wt, {"codex": FailingCodex()})

    t = app.state.engine.create_task(TaskCreate(title="flaky", max_retries=1))
    await daemon.poll_once()
    await asyncio.gather(*list(daemon._running.values()))
    assert app.state.db.get_task(t["id"])["status"] == "queued"

    await daemon.poll_once()
    await asyncio.gather(*list(daemon._running.values()))
    final = app.state.db.get_task(t["id"])
    assert final["status"] == "failed" and final["result_summary"] == "boom"


@pytest.mark.parametrize(
    ("failure_summary", "should_resume"),
    [
        (
            '{"error":{"code":"session_turn_limit_exceeded"}}',
            False,
        ),
        ("The conversation reached the maximum number of turns.", False),
        ("temporary connection reset", True),
    ],
)
async def test_daemon_turn_limit_retry_starts_new_thread_but_other_failures_resume(
    tmp_path, settings, failure_summary, should_resume
):
    async with open_hub(settings) as (app, hub, _async_client):
        class RetryCodex:
            name = "codex"

            def __init__(self):
                self.calls = []

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                self.calls.append((is_resume, dict(session_ref)))
                if len(self.calls) == 1:
                    return ExecutionResult(
                        exit_code=1,
                        summary=failure_summary,
                        session_ref={"executor": "codex", "thread_id": "exhausted-thread"},
                    )
                return ExecutionResult(
                    exit_code=0,
                    summary="retry succeeded",
                    session_ref={"executor": "codex", "thread_id": "fresh-thread"},
                )

            async def close(self):
                pass

        adapter = RetryCodex()
        cfg = WorkerConfig(
            worker_id="retry-test",
            hub_url="http://hub.test",
            worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token,
            capabilities=["codex"],
            worktree_root=str(tmp_path / "wt"),
            scratch_root=str(tmp_path / "sc"),
        )
        daemon = WorkerDaemon(
            cfg,
            hub,
            WorktreeManager({}, cfg.worktree_root, cfg.scratch_root),
            {"codex": adapter},
        )
        task = app.state.engine.create_task(
            TaskCreate(title="retry session", max_retries=1)
        )

        assert await daemon.poll_once()
        await asyncio.gather(*list(daemon._running.values()))
        queued = app.state.db.get_task(task["id"])
        assert queued["status"] == "queued"
        if should_resume:
            assert queued["session_refs"]["execute"]["thread_id"] == "exhausted-thread"
        else:
            assert "thread_id" not in queued["session_refs"]["execute"]
            retry_event = next(
                event for event in app.state.db.list_events(task["id"])
                if event["event_type"] == "retry"
            )
            assert "session turn limit detected" in retry_event["content"]
            assert retry_event["payload"]["cleared_session_keys"] == ["thread_id"]
            assert retry_event["payload"]["retry_starts_new_thread"] is True
        if should_resume:
            retry_event = next(
                event for event in app.state.db.list_events(task["id"])
                if event["event_type"] == "retry"
            )
            assert "session turn limit detected" not in retry_event["content"]
        transition = retry_event["payload"]["transition"]
        assert (transition["from_status"], transition["to_status"]) == ("running", "queued")
        assert transition["from_stage"] == transition["to_stage"] == "execute"
        assert transition["next_owner"] == {"kind": "executor", "executor": "codex"}

        assert await daemon.poll_once()
        await asyncio.gather(*list(daemon._running.values()))
        assert app.state.db.get_task(task["id"])["status"] == "in_review"
        assert adapter.calls[0][0] is False
        assert adapter.calls[1][0] is should_resume
        assert adapter.calls[1][1].get("thread_id") == (
            "exhausted-thread" if should_resume else None
        )


async def test_daemon_review_retry_uses_published_dev_and_fresh_review_session(tmp_path, settings):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, async_client):
        attempts = {"dev": 0, "review": 0}

        class Dev:
            name = "codex"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                attempts["dev"] += 1
                (handle.workdir / "feature.txt").write_text("published dev output\n")
                # The worker publishes and releases the explicit stage result.
                submitted = await _mcp_call(async_client, settings.agent_mcp_token, "submit_stage_result", {
                    "task_id": task["id"], "summary": "dev complete",
                    "attempt_id": task["session_refs"]["dev"]["claim_id"],
                })
                assert not submitted.get("isError"), submitted
                return ExecutionResult(exit_code=0, summary="dev complete", session_ref={
                    "executor": "codex", "thread_id": "keep-dev-session",
                })

        class Review:
            name = "antigravity"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                attempts["review"] += 1
                assert handle.workdir.name == f"{task['id']}-review"
                assert (handle.workdir / "feature.txt").read_text() == "published dev output\n"
                if attempts["review"] == 1:
                    return ExecutionResult(exit_code=1, summary="User location is not supported", session_ref={
                        "executor": "antigravity", "session_id": "broken-review-session",
                    })
                assert is_resume is False
                assert "session_id" not in session_ref
                await _mcp_call(async_client, settings.agent_mcp_token, "submit_stage_result", {
                    "task_id": task["id"], "summary": "approved after retry", "verdict": "approved",
                })
                return ExecutionResult(exit_code=0, session_ref={
                    "executor": "antigravity", "session_id": "new-review-session",
                })

        cfg = WorkerConfig(
            worker_id="mac-local", hub_url="http://hub.test",
            worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
            capabilities=["codex", "antigravity", "server-ops"], repos={"app": str(repo)},
            worktree_root=str(tmp_path / "wt"), scratch_root=str(tmp_path / "sc"),
        )
        daemon = WorkerDaemon(cfg, hub, WorktreeManager(
            cfg.repos, cfg.worktree_root, cfg.scratch_root,
        ), {"codex": Dev(), "antigravity": Review()})
        task = app.state.engine.create_task(TaskCreate(
            title="retry only review", repo="app", base_branch="main",
            workflow_type=WorkflowType.DEV_REVIEW, max_retries=0,
            required_capabilities=["server-ops"],
        ))

        assert await daemon.poll_once()
        await asyncio.gather(*list(daemon._running.values()))
        dev_done = app.state.db.get_task(task["id"])
        dev_ref = dev_done["session_refs"]["dev"].copy()
        assert dev_ref["branch_name"] == f"agent/{task['id']}" and dev_ref["commit_sha"]
        cfg.capabilities = ["antigravity", "macos"]
        assert await daemon.poll_once()
        await asyncio.gather(*list(daemon._running.values()))
        assert app.state.db.get_task(task["id"])["status"] == "failed"

        app.state.engine.retry_review(task["id"])
        assert await daemon.poll_once()
        await asyncio.gather(*list(daemon._running.values()))
        result = app.state.db.get_task(task["id"])
        assert result["status"] == "in_review" and result["current_stage"] == "review"
        assert result["session_refs"]["dev"] == dev_ref
        assert result["session_refs"]["review"]["session_id"] == "new-review-session"
        assert result["artifacts"]["commit_sha"] == dev_ref["commit_sha"]
        assert attempts == {"dev": 1, "review": 2}
        assert result["review_round"] == 0 and result["retry_count"] == 0


async def test_daemon_remote_abort_and_timeout(tmp_path, settings):
    async with open_hub(settings) as (app, hub, _async_client):
        await _run_abort_timeout(tmp_path, settings, app, hub)


async def _run_abort_timeout(tmp_path, settings, app, hub):
    started = asyncio.Event()
    cancelled = asyncio.Event()

    class SlowCodex:
        name = "codex"

        async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
            started.set()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled.set()
                raise
            return ExecutionResult(exit_code=0)

        async def close(self):
            pass

    cfg = WorkerConfig(
        worker_id="w1",
        hub_url="http://hub.test",
        worker_token=settings.worker_token,
        agent_mcp_token=settings.agent_mcp_token,
        capabilities=["codex"],
        worktree_root=str(tmp_path / "wt"),
        scratch_root=str(tmp_path / "sc"),
    )
    wt = WorktreeManager({}, cfg.worktree_root, cfg.scratch_root)
    daemon = WorkerDaemon(cfg, hub, wt, {"codex": SlowCodex()})

    # 1) Remote cancellation via heartbeat abort_task_ids
    t1 = app.state.engine.create_task(TaskCreate(title="cancel-me"))
    await daemon.poll_once()
    await started.wait()
    app.state.engine.cancel_task(t1["id"], "user stopped")
    await daemon.heartbeat_once()
    await asyncio.gather(*list(daemon._running.values()), return_exceptions=True)
    assert cancelled.is_set()
    assert app.state.db.get_task(t1["id"])["status"] == "cancelled"

    # 2) Timeout kills hung adapter and triggers retry finalize
    started.clear()
    cancelled.clear()
    t2 = app.state.engine.create_task(TaskCreate(title="timeout-me", timeout_sec=1, max_retries=0))
    # Override timeout_sec directly in DB to 0.1s? DB stores INT; run a shorter wait via monkeypatch or wait 1s
    await daemon.poll_once()
    await asyncio.gather(*list(daemon._running.values()), return_exceptions=True)
    final = app.state.db.get_task(t2["id"])
    assert final["status"] == "failed" and "timed out" in final["result_summary"]


async def test_daemon_research_task_persists_file_and_long_summary(tmp_path, settings):
    async with open_hub(settings) as (app, hub, async_client):
        long_report = "研究报告段落。\n" * 600  # > 4000 chars
        assert len(long_report) > 3000

        class FakeResearchAdapter:
            name = "antigravity"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                assert handle.output_dir is not None
                out_file = handle.output_dir / "research_report.md"
                out_file.write_text(long_report, encoding="utf-8")
                await _mcp_call(
                    async_client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {
                        "task_id": task["id"],
                        "summary": long_report,
                        "output_files": [str(out_file.resolve())],
                    },
                )
                return ExecutionResult(
                    exit_code=0,
                    summary=long_report,
                    session_ref={"executor": "antigravity", "session_id": "agy-res-1"},
                )

            async def close(self):
                pass

        cfg = WorkerConfig(
            worker_id="mac-local",
            hub_url="http://hub.test",
            worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token,
            capabilities=["antigravity", "macos"],
            worktree_root=str(tmp_path / "wt"),
            scratch_root=str(tmp_path / "sc"),
        )
        wt = WorktreeManager({}, cfg.worktree_root, cfg.scratch_root)
        daemon = WorkerDaemon(cfg, hub, wt, {"antigravity": FakeResearchAdapter()})

        task = app.state.engine.create_task(
            TaskCreate(title="Folo research", workflow_type=WorkflowType.RESEARCH)
        )
        assert await daemon.poll_once() is True
        await asyncio.gather(*list(daemon._running.values()))

        # Read back via /mcp/muse get_task_detail
        r = await async_client.post(
            "/mcp/muse",
            headers={
                "Authorization": f"Bearer {settings.muse_mcp_token}",
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            },
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "get_task_detail",
                    "arguments": {"task_id": task["id"]},
                },
            },
        )
        assert r.status_code == 200, r.text
        detail = r.json()["result"]["structuredContent"]
        t_detail = detail["task"]
        events = detail["events"]

        assert t_detail["status"] == "in_review"
        assert t_detail["result_summary"] == long_report
        assert len(t_detail["result_summary"]) > 3000
        expected_file = str((tmp_path / "sc" / task["id"] / "research_report.md").resolve())
        assert expected_file in t_detail["artifacts"]["output_files"]
        assert Path(expected_file).exists()
        assert any(
            e["event_type"] == "stage_completed" and e["actor"] == "executor"
            for e in events
        )


async def test_progress_reporter_throttles_coalesces_dedups_and_stops():
    from worker.progress import ProgressReporter

    sent: list[tuple[str, str | None]] = []
    now = [100.0]

    class FakeHub:
        async def report_progress(self, task_id, *, worker_id, message, stage=None, event_kind=None, metadata=None):
            sent.append((message, event_kind))
            return {"ok": True}

    reporter = ProgressReporter(
        FakeHub(),
        task_id="T-1",
        worker_id="mac",
        stage="research",
        interval_sec=0.05,
        clock=lambda: now[0],
    )
    reporter.start()

    # First event sends immediately
    reporter.emit("step 1", "command")
    await asyncio.sleep(0.02)
    assert sent == [("step 1", "command")]

    # Burst within interval coalesces to latest message
    reporter.emit("step 2", "command")
    reporter.emit("step 3", "reasoning")
    assert sent == [("step 1", "command")]  # not sent immediately

    now[0] += 0.1
    await asyncio.sleep(0.08)
    assert sent == [("step 1", "command"), ("step 3", "reasoning")]

    # Duplicate consecutive message is skipped; idle period sends no synthetic ping
    reporter.emit("step 3", "reasoning")
    now[0] += 0.2
    await asyncio.sleep(0.08)
    assert sent == [("step 1", "command"), ("step 3", "reasoning")]

    await reporter.stop()


async def test_daemon_streams_adapter_progress_to_hub_while_running(tmp_path, settings):
    async with open_hub(settings) as (app, hub, async_client):
        started = asyncio.Event()
        finish = asyncio.Event()

        class StreamingCodex:
            name = "codex"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                started.set()
                if on_progress:
                    on_progress("running: find ~/Library", "command")
                await finish.wait()
                await _mcp_call(
                    async_client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {"task_id": task["id"], "summary": "done"},
                )
                return ExecutionResult(exit_code=0, summary="done")

            async def close(self):
                pass

        cfg = WorkerConfig(
            worker_id="mac-local",
            hub_url="http://hub.test",
            worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token,
            capabilities=["codex", "macos"],
            progress_interval_sec=0.01,
            worktree_root=str(tmp_path / "wt"),
            scratch_root=str(tmp_path / "sc"),
        )
        wt = WorktreeManager({}, cfg.worktree_root, cfg.scratch_root)
        daemon = WorkerDaemon(cfg, hub, wt, {"codex": StreamingCodex()})

        task = app.state.engine.create_task(TaskCreate(title="stream live"))
        assert await daemon.poll_once() is True
        await started.wait()

        # Wait briefly for ProgressReporter background task to post progress to hub
        for _ in range(50):
            cur = app.state.db.get_task(task["id"])
            if cur["last_progress_message"]:
                break
            await asyncio.sleep(0.02)

        cur = app.state.db.get_task(task["id"])
        assert cur["status"] == "running"
        assert cur["last_progress_message"] == "running: find ~/Library"
        assert cur["last_progress_at"] is not None

        finish.set()
        await asyncio.gather(*list(daemon._running.values()))
        done_task = app.state.db.get_task(task["id"])
        assert done_task["status"] == "in_review"
        events = app.state.db.list_events(task["id"], 20)
        assert any(
            e["event_type"] == "progress"
            and e["actor"] == "worker:mac-local"
            and e["content"] == "running: find ~/Library"
            for e in events
        )
