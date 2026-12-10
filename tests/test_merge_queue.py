from __future__ import annotations

import asyncio
import shlex
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from server.main import create_app
from shared.models import (
    PushCheckpoint,
    TaskCreate,
    WorkerFinalizeRequest,
    WorkerMergeClaimRequest,
    WorkerMergeLease,
    WorkerMergeResult,
)
from worker.config import WorkerConfig
from worker.hub_client import HubClient
from worker.main import WorkerDaemon
from worker.merger import MergeCoordinator
from worker.worktree import WorktreeManager


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True)
    return result.stdout.strip()


def _repo(tmp_path: Path) -> tuple[Path, Path]:
    origin = tmp_path / "origin.git"
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "--bare", "--initial-branch=main", str(origin)], check=True, capture_output=True)
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.name", "Merge Queue Test")
    _git(repo, "config", "user.email", "merge-test@example.invalid")
    (repo / "a.txt").write_text("base\n")
    (repo / "keep.txt").write_text("base\n")
    _git(repo, "add", "a.txt", "keep.txt")
    _git(repo, "commit", "-m", "initial")
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-u", "origin", "main")
    return repo, origin


async def _review_task(app, repo: Path, *, conflict: bool = False) -> tuple[dict, str, str]:
    engine = app.state.engine
    task = engine.create_task(TaskCreate(title="merge queue fixture", repo="fixture"))
    branch = f"agent/{task['id']}"
    _git(repo, "checkout", "-b", branch, "main")
    (repo / "a.txt").write_text("feature\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-m", "feature change")
    source_sha = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "origin", branch)
    _git(repo, "checkout", "main")
    if conflict:
        (repo / "a.txt").write_text("target change\n")
        _git(repo, "add", "a.txt")
        _git(repo, "commit", "-m", "target change")
        _git(repo, "push", "origin", "main")
    claimed = engine.claim("dev-worker", ["codex"], finalize_push_check=True)
    assert claimed["id"] == task["id"]
    claim_id = claimed["session_refs"]["execute"]["claim_id"]
    artifacts = {"branch_name": branch, "commit_sha": source_sha, "pushed": True}
    engine.submit_stage_result(task["id"], "published change", artifacts, attempt_id=claim_id)
    result = engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="dev-worker", stage="execute", stage_attempt_id=claim_id,
        artifacts=artifacts,
        push_checkpoint=PushCheckpoint(branch_name=branch, local_sha=source_sha, remote_sha=source_sha),
    ))
    assert result["status"] == "in_review"
    return result, branch, source_sha


@pytest.mark.asyncio
async def test_merge_queue_worker_prechecks_clean_then_merges_and_updates_pr_gate(tmp_path, settings):
    repo, origin = _repo(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        task, branch, source_sha = await _review_task(app, repo)
        job = app.state.db.get_merge_job(task["merge_job_id"])
        assert job["status"] == "pending"
        assert job["source_branch"] == branch and job["target_branch"] == "main"

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            config = WorkerConfig(
                worker_id="merge-worker", hub_url="http://hub.test", worker_token=settings.worker_token,
                agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
                worktree_root=str(tmp_path / "worktrees"), scratch_root=str(tmp_path / "scratch"),
                repos={"fixture": str(repo)},
            )
            daemon = WorkerDaemon(config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root), {})
            assert await daemon.merger.run_once("precheck") is True
            queued = app.state.db.get_merge_job(job["id"])
            assert queued["status"] == "queued"
            assert queued["precheck"]["status"] == "clean"
            assert queued["source_sha"] == source_sha
            assert app.state.db.get_task(task["id"])["merge_status"] == "queued"

            assert await daemon.merger.run_once("merge") is True
            merged_job = app.state.db.get_merge_job(job["id"])
            assert merged_job["status"] == "succeeded"
            assert merged_job["merge_commit_sha"]
            assert app.state.db.get_task(task["id"])["pr_state"] == "merged"
            assert _git(repo, "ls-remote", "origin", "refs/heads/main").split()[0] == merged_job["merge_commit_sha"]
            assert app.state.engine.complete_task(task["id"])["status"] == "done"
            await hub.close()


@pytest.mark.asyncio
async def test_merge_queue_preserves_repository_ssh_command_for_fetch_and_push(tmp_path, monkeypatch):
    repo, origin = _repo(tmp_path)
    target_sha = _git(repo, "rev-parse", "main")
    branch = "agent/ssh-fixture"
    _git(repo, "checkout", "-b", branch)
    (repo / "a.txt").write_text("ssh feature\n")
    _git(repo, "commit", "-am", "feature over SSH")
    source_sha = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "origin", branch)
    _git(repo, "checkout", "main")

    # Exercise Git's SSH transport without network access or real credentials.
    # Only the repository-pinned command can reach this local bare origin.
    transport = tmp_path / "SSH transport.py"
    trace = tmp_path / "ssh.log"
    transport.write_text(
        "import shlex, subprocess, sys\n"
        "from pathlib import Path\n"
        f"with Path({str(trace)!r}).open('a') as log:\n"
        "    log.write(sys.argv[-1] + '\\n')\n"
        "raise SystemExit(subprocess.call(shlex.split(sys.argv[-1])))\n"
    )
    ssh_command = f"{shlex.quote(sys.executable)} {shlex.quote(str(transport))}"
    _git(repo, "config", "core.sshCommand", ssh_command)
    _git(repo, "remote", "set-url", "origin", f"git@merge-fixture.invalid:{origin}")
    monkeypatch.delenv("GIT_SSH_COMMAND", raising=False)
    monkeypatch.setenv("GIT_SSH", "/bin/false")
    monkeypatch.setenv("GIT_SSH_VARIANT", "ssh")

    merger = MergeCoordinator({"fixture": repo}, tmp_path / "worktrees", None, "ssh-worker")
    job = dict(id=1, task_id="T-fixture", repo="fixture", source_branch=branch,
               target_branch="main", source_sha=source_sha, claim_token="fixture-token",
               status="prechecking")
    precheck = await merger.execute(job)
    assert precheck.status == "clean", precheck.error
    assert precheck.source_sha == source_sha and precheck.target_sha == target_sha
    assert _git(origin, "rev-parse", "main") == target_sha

    merged = await merger.execute({**job, "status": "running"})
    assert merged.status == "succeeded", merged.error
    assert _git(origin, "rev-parse", "main") == merged.merge_commit_sha
    calls = trace.read_text()
    assert "git-upload-pack" in calls and "git-receive-pack" in calls
    assert _git(repo, "config", "core.sshCommand") == ssh_command
    assert _git(repo, "rev-parse", "HEAD") == target_sha
    assert not _git(repo, "status", "--porcelain")


@pytest.mark.asyncio
async def test_merge_queue_records_conflict_paths_and_keeps_target_unchanged(tmp_path, settings):
    repo, _ = _repo(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        task, _, _ = await _review_task(app, repo, conflict=True)
        branch = f"agent/{task['id']}"
        before = _git(repo, "ls-remote", "origin", "refs/heads/main").split()[0]
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            config = WorkerConfig(worker_id="conflict-worker", hub_url="http://hub.test",
                                  worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                                  capabilities=["codex"], worktree_root=str(tmp_path / "wt"),
                                  scratch_root=str(tmp_path / "scratch"), repos={"fixture": str(repo)})
            daemon = WorkerDaemon(config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root), {})
            async def muse_call(name, arguments):
                response = await client.post("/mcp/muse", headers={
                    "Authorization": "Bearer " + settings.muse_mcp_token,
                    "Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": name, "arguments": arguments}})
                assert response.status_code == 200, response.text
                result = response.json()["result"]
                assert not result.get("isError"), result
                structured = result.get("structuredContent")
                return structured.get("result", structured) if isinstance(structured, dict) and set(structured) == {"result"} else structured

            assert (await muse_call("enqueue_merge", {"task_id": task["id"]}))["id"] == task["merge_job_id"]
            detail = await muse_call("get_task_detail", {"task_id": task["id"], "events_limit": 0})
            agent_detail = await client.post("/mcp/agent", headers={
                "Authorization": "Bearer " + settings.agent_mcp_token,
                "Content-Type": "application/json", "Accept": "application/json, text/event-stream",
            }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": {"name": "get_task_detail", "arguments": {"task_id": task["id"], "events_limit": 0}}})
            assert agent_detail.status_code == 200
            agent_detail = agent_detail.json()["result"]["structuredContent"]
            compact = await muse_call("list_tasks", {})
            assert detail["task"]["merge_status"] == "pending"
            assert detail["merge_jobs"][0]["status"] == "pending"
            assert "claim_token" not in detail["merge_jobs"][0]
            assert "claim_token" not in agent_detail["merge_jobs"][0]
            assert compact[0]["merge_status"] == "pending"
            assert await daemon.merger.run_once("precheck") is True
            job = app.state.db.get_merge_job(task["merge_job_id"])
            assert job["status"] == "conflict"
            assert "a.txt" in job["precheck"]["conflict_files"]
            assert app.state.db.get_task(task["id"])["merge_status"] == "conflict"
            event = app.state.db.list_events(task["id"])[-1]
            assert event["event_type"] == "merge_conflict" and "a.txt" in event["content"]
            assert _git(repo, "ls-remote", "origin", "refs/heads/main").split()[0] == before

            # Resolve against the newly advanced target, publish the repaired
            # branch tip, then re-enqueue that exact commit through Muse MCP.
            _git(repo, "checkout", branch)
            merge = subprocess.run(["git", "merge", "origin/main"], cwd=repo, capture_output=True)
            assert merge.returncode != 0
            (repo / "a.txt").write_text("resolved\n")
            _git(repo, "add", "a.txt")
            _git(repo, "commit", "-m", "resolve target conflict")
            repaired_sha = _git(repo, "rev-parse", "HEAD")
            _git(repo, "push", "origin", branch)
            retried = await muse_call("retry_merge", {"job_id": job["id"], "source_sha": repaired_sha})
            assert retried["id"] != job["id"] and retried["status"] == "pending"
            assert await daemon.merger.run_once("precheck") is True
            assert app.state.db.get_merge_job(retried["id"])["status"] == "queued"
            assert await daemon.merger.run_once("merge") is True
            assert app.state.db.get_merge_job(retried["id"])["status"] == "succeeded"
            assert app.state.db.get_task(task["id"])["pr_state"] == "merged"
            await hub.close()


@pytest.mark.asyncio
async def test_merge_queue_serializes_jobs_and_failed_push_does_not_change_target(tmp_path, settings, monkeypatch):
    repo, _ = _repo(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        first, _, first_sha = await _review_task(app, repo)
        second, _, second_sha = await _review_task(app, repo)
        first_id, second_id = first["merge_job_id"], second["merge_job_id"]
        e = app.state.engine
        for job_id, source in ((first_id, first_sha), (second_id, second_sha)):
            job = e.claim_merge_job(WorkerMergeClaimRequest(worker_id="precheck", repos=["fixture"], phase="precheck"))
            assert job["id"] == job_id
            e.report_merge_job(job_id, WorkerMergeResult(worker_id="precheck", claim_token=job["claim_token"],
                                                        status="clean", source_sha=source, target_sha="b" * 40))
        first_run = e.claim_merge_job(WorkerMergeClaimRequest(worker_id="merge-one", repos=["fixture"], phase="merge"))
        assert first_run["id"] == first_id
        assert e.claim_merge_job(WorkerMergeClaimRequest(worker_id="merge-two", repos=["fixture"], phase="merge")) is None
        e.report_merge_job(first_id, WorkerMergeResult(worker_id="merge-one", claim_token=first_run["claim_token"],
                                                       status="succeeded", source_sha=first_sha,
                                                       target_sha="b" * 40, merge_commit_sha="c" * 40))
        second_run = e.claim_merge_job(WorkerMergeClaimRequest(worker_id="merge-two", repos=["fixture"], phase="merge"))
        assert second_run["id"] == second_id
        before = _git(repo, "ls-remote", "origin", "refs/heads/main").split()[0]

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            config = WorkerConfig(worker_id="merge-two", hub_url="http://hub.test", worker_token=settings.worker_token,
                                  agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
                                  worktree_root=str(tmp_path / "wt"), scratch_root=str(tmp_path / "scratch"),
                                  repos={"fixture": str(repo)})
            daemon = WorkerDaemon(config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root), {})
            original_git = daemon.merger._git

            async def reject_push(cwd, *args, check=True):
                if args and args[0] == "push":
                    return 1, ""
                return await original_git(cwd, *args, check=check)

            monkeypatch.setattr(daemon.merger, "_git", reject_push)
            # The existing claim is resumed by the same worker ID, then the
            # non-fast-forward/push failure leaves the remote ref untouched.
            await hub.close()
            transport2 = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport2, base_url="http://hub.test") as client2:
                hub2 = HubClient("http://hub.test", settings.worker_token, client=client2)
                daemon.merger.hub = hub2
                assert await daemon.merger.run_once("merge") is True
                await hub2.close()
        assert app.state.db.get_merge_job(second_id)["status"] == "failed"
        assert app.state.db.get_task(second["id"])["pr_state"] != "merged"
        assert _git(repo, "ls-remote", "origin", "refs/heads/main").split()[0] == before


@pytest.mark.asyncio
async def test_rework_retires_old_queue_entry_and_enqueues_new_review_round(tmp_path, settings):
    repo, _ = _repo(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        task, _, _ = await _review_task(app, repo)
        old_job_id = task["merge_job_id"]
        engine = app.state.engine
        engine.request_rework(task["id"], "resolve queued merge issue")
        old_job = app.state.db.get_merge_job(old_job_id)
        assert old_job["status"] == "failed"
        assert app.state.db.get_task(task["id"])["merge_status"] == "none"

        claimed = engine.claim("dev-worker", ["codex"], finalize_push_check=True)
        assert claimed["id"] == task["id"]
        claim_id = claimed["session_refs"]["execute"]["claim_id"]
        new_sha = "d" * 40
        artifacts = {"branch_name": f"agent/{task['id']}", "commit_sha": new_sha, "pushed": True}
        engine.submit_stage_result(task["id"], "reworked", artifacts, attempt_id=claim_id)
        result = engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
            worker_id="dev-worker", stage="execute", stage_attempt_id=claim_id,
            artifacts=artifacts,
            push_checkpoint=PushCheckpoint(branch_name=f"agent/{task['id']}", local_sha=new_sha, remote_sha=new_sha),
        ))
        assert result["status"] == "in_review"
        assert result["merge_job_id"] != old_job_id
        assert app.state.db.get_merge_job(result["merge_job_id"])["status"] == "pending"


@pytest.mark.asyncio
async def test_expired_merge_lease_is_fenced_and_reclaimed_in_order(tmp_path, settings):
    repo, _ = _repo(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        task, _, source_sha = await _review_task(app, repo)
        engine = app.state.engine
        precheck = engine.claim_merge_job(WorkerMergeClaimRequest(
            worker_id="precheck", repos=["fixture"], phase="precheck",
        ))
        engine.report_merge_job(precheck["id"], WorkerMergeResult(
            worker_id="precheck", claim_token=precheck["claim_token"], status="clean",
            source_sha=source_sha, target_sha="b" * 40,
        ))
        old = engine.claim_merge_job(WorkerMergeClaimRequest(
            worker_id="old-owner", repos=["fixture"], phase="merge",
        ))
        app.state.db.update_merge_job(old["id"], lease_expires_at="2000-01-01T00:00:00+00:00")
        new = engine.claim_merge_job(WorkerMergeClaimRequest(
            worker_id="new-owner", repos=["fixture"], phase="merge",
        ))
        assert new["id"] == old["id"] and new["claim_token"] != old["claim_token"]
        with pytest.raises(ValueError, match="stale or foreign"):
            engine.report_merge_job(old["id"], WorkerMergeResult(
                worker_id="old-owner", claim_token=old["claim_token"], status="failed",
                error="late response",
            ))
        renewed = engine.renew_merge_job(new["id"], WorkerMergeLease(
            worker_id="new-owner", claim_token=new["claim_token"],
        ))
        assert renewed["status"] == "running"
        assert app.state.db.get_task(task["id"])["merge_status"] == "running"
