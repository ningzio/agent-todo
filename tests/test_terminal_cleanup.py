from __future__ import annotations

import shutil
from datetime import timedelta
from pathlib import Path

import httpx
import pytest

from server.db import now_dt, iso, Database
from server.engine import EngineError
from server.cleanup import CLEANUP_MAX_ATTEMPTS
from shared.models import TaskCreate, WorkerFinalizeRequest
from worker.lifecycle_cleanup import TerminalArtifactCleaner, disk_report

from test_cleanup import config_for
from test_worker_daemon import _make_repo, open_hub


async def owned(app, cleaner, *, repo=None):
    task = app.state.engine.create_task(TaskCreate(title="cleanup", repo=repo, max_retries=0))
    task = app.state.engine.claim(cleaner.config.worker_id, ["codex"])
    await cleaner.hub.register_workspace(task["id"], cleaner.config.worker_id)
    handle = await cleaner.manager.prepare(task)
    return task, handle


def finish(app, task, status="done"):
    if status == "cancelled":
        app.state.engine.cancel_task(task["id"])
    elif status == "failed":
        app.state.engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(worker_id="mac", exit_code=1))
    else:
        app.state.db.update_task(task["id"], status="in_review")
        app.state.engine.complete_task(task["id"])


@pytest.mark.parametrize("status", ["done", "failed", "cancelled"])
async def test_immediate_terminal_cleanup_preserves_sha_before_deletion(tmp_path, settings, monkeypatch, status):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path, repo), hub)
        task, handle = await owned(app, cleaner, repo="app")
        (handle.workdir / "a.txt").write_text("uncommitted final work")
        (handle.output_dir / "result.txt").write_text("output")
        # The production PR gate uses GitHub; this test exercises the independent
        # local preservation gate with a bare remote.
        if status == "done":
            app.state.db.update_task(task["id"], status="done", finished_at=iso(now_dt()))
        else:
            finish(app, task, status)
        assert app.state.db.get_task(task["id"])["status"] == status
        original = cleaner._git
        async def checked(path, *args, **kwargs):
            if args[:2] == ("worktree", "remove"):
                refs = app.state.db.get_task(task["id"])["artifacts"]["cleanup_preserved_refs"]
                assert refs[0]["head_sha"] and refs[0]["preserved_ref"] == f"refs/heads/agent/{task['id']}"
                with pytest.raises(EngineError):
                    app.state.engine.retry_stage(task["id"])
            return await original(path, *args, **kwargs)
        monkeypatch.setattr(cleaner, "_git", checked)
        results = await cleaner.run_once(set())
        assert len(results) == 1 and not results[0]["errors"]
        assert not handle.workdir.exists() and not handle.output_dir.exists()
        record = app.state.db.worker_workspaces(task["id"])[0]
        assert record["status"] == "cleaned"
        ref = record["preserved_refs"][0]
        _, remote = await original(repo, "ls-remote", "origin", ref["preserved_ref"])
        assert remote.split()[0] == ref["head_sha"]
        assert app.state.db.get_task(task["id"])["status"] == status
        assert app.state.db.get_task(task["id"])["artifacts"]["worker_cleanup"]["mac"]["disk"]
        assert await cleaner.run_once(set()) == []


async def test_merged_clean_branch_uses_fresh_ancestry_and_reclaims_files(tmp_path, settings):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path, repo), hub)
        task, handle = await owned(app, cleaner, repo="app")
        # Initial task HEAD already belongs to origin/main.
        app.state.db.update_task(task["id"], status="done", finished_at=iso(now_dt()))
        result = (await cleaner.run_once(set()))[0]
        assert result["errors"] == []
        assert app.state.db.worker_workspaces(task["id"])[0]["preserved_refs"][0]["disposition"] == "merged"
        assert not handle.workdir.exists()


@pytest.mark.parametrize("status", ["failed", "cancelled"])
async def test_readonly_terminal_task_preserves_clean_detached_head(tmp_path, settings, status):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path, repo), hub)
        task = app.state.engine.create_task(TaskCreate(title="readonly", repo="app", workflow_type="research", max_retries=0))
        task = app.state.engine.claim("mac", ["antigravity"])
        await hub.register_workspace(task["id"], "mac")
        handle = await cleaner.manager.prepare(task)
        finish(app, task, status)
        result = (await cleaner.run_once(set()))[0]
        assert not result["errors"]
        ref = app.state.db.worker_workspaces(task["id"])[0]["preserved_refs"][0]
        assert ref["disposition"] == "preserved"
        assert await cleaner.remote_head(repo, f"agent/{task['id']}") == ref["head_sha"]
        assert not handle.workdir.exists() and not handle.output_dir.exists()


@pytest.mark.parametrize("status", ["draft", "queued", "running", "blocked", "in_review"])
async def test_never_delete_nonterminal_or_locally_running_task(tmp_path, settings, status):
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        task, handle = await owned(app, cleaner)
        app.state.db.update_task(task["id"], status=status, finished_at=iso(now_dt() - timedelta(days=100)))
        assert await cleaner.run_once(set()) == []
        assert handle.workdir.exists()
        app.state.db.update_task(task["id"], status="done")
        assert await cleaner.run_once({task["id"]}) == []
        assert await cleaner.run_once({"graph:abc"}, {"graph:abc": {"task_id": task["id"]}}) == []
        assert handle.workdir.exists()


async def test_failure_retry_backoff_and_lost_finish_recover_after_restart(tmp_path, settings, monkeypatch):
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        task, handle = await owned(app, cleaner)
        finish(app, task)
        original = shutil.rmtree
        monkeypatch.setattr("worker.lifecycle_cleanup.shutil.rmtree", lambda p: (_ for _ in ()).throw(OSError("disk error")))
        result = (await cleaner.run_once(set()))[0]
        assert result["errors"] == ["disk error"] and handle.workdir.exists()
        assert app.state.db.get_task(task["id"])["status"] == "done"
        record = app.state.db.worker_workspaces(task["id"])[0]
        assert record["status"] == "retry_wait" and record["next_retry_at"]
        assert any("pending retry: disk error" in e["content"] for e in app.state.db.list_events(task["id"]))
        assert await cleaner.run_once(set()) == []
        with app.state.db.transaction() as c:
            c.execute("UPDATE worker_workspaces SET next_retry_at=NULL")
        monkeypatch.setattr("worker.lifecycle_cleanup.shutil.rmtree", original)
        finish_fn = hub.finish_cleanup
        async def offline(*args, **kwargs):
            raise OSError("finish offline")
        monkeypatch.setattr(hub, "finish_cleanup", offline)
        await cleaner.run_once(set())
        assert app.state.db.cleanup_reservation(task["id"])
        assert not handle.workdir.exists()
        monkeypatch.setattr(hub, "finish_cleanup", finish_fn)
        restarted = TerminalArtifactCleaner(cleaner.config, hub)
        assert (await restarted.run_once(set()))[0]["errors"] == []
        assert app.state.db.cleanup_reservation(task["id"]) is None
        assert app.state.db.worker_workspaces(task["id"])[0]["status"] == "cleaned"


async def test_legacy_terminal_workspaces_are_discovered_only_for_recorded_owners(tmp_path, settings):
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        legacy = app.state.engine.create_task(TaskCreate(title="legacy terminal"))
        app.state.db.update_task(legacy["id"], status="failed", finished_at=iso(now_dt()),
                                 stage_history=[{"worker_id": "mac"}], session_refs={})
        locked_owner = app.state.engine.create_task(TaskCreate(title="legacy locked owner"))
        app.state.db.update_task(locked_owner["id"], status="cancelled", finished_at=iso(now_dt()),
                                 stage_history=[], session_refs={}, locked_by_worker_id="mac")
        session_owner = app.state.engine.create_task(TaskCreate(title="legacy session owner"))
        app.state.db.update_task(session_owner["id"], status="done", finished_at=iso(now_dt()),
                                 stage_history=[], session_refs={"execute": {"worker_id": "mac"}})
        queued = app.state.engine.create_task(TaskCreate(title="legacy queued"))
        app.state.db.update_task(queued["id"], status="queued", stage_history=[{"worker_id": "mac"}])

        candidates = await hub.lifecycle_candidates("mac")
        assert {task["id"] for task in candidates["tasks"]} == {
            legacy["id"], locked_owner["id"], session_owner["id"]
        }
        assert app.state.db.worker_workspaces(legacy["id"], "mac")[0]["status"] == "pending"
        assert app.state.db.worker_workspaces(locked_owner["id"], "mac")[0]["status"] == "pending"
        assert app.state.db.worker_workspaces(session_owner["id"], "mac")[0]["status"] == "pending"
        assert await hub.lifecycle_candidates("someone-else") == {
            "tasks": [], "retention_days": 0, "task_record_retention": "forever"
        }
        assert app.state.db.worker_workspaces(queued["id"]) == []


async def test_cleanup_retry_limit_is_terminal_and_visible(tmp_path, settings, monkeypatch):
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        task, handle = await owned(app, cleaner)
        finish(app, task)
        with app.state.db.transaction() as c:
            c.execute("UPDATE worker_workspaces SET attempts=? WHERE task_id=? AND worker_id=?",
                      (CLEANUP_MAX_ATTEMPTS - 1, task["id"], cleaner.config.worker_id))
        monkeypatch.setattr("worker.lifecycle_cleanup.shutil.rmtree",
                            lambda p: (_ for _ in ()).throw(OSError("disk error")))

        result = (await cleaner.run_once(set()))[0]
        assert result["errors"] == ["disk error"] and handle.workdir.exists()
        record = app.state.db.worker_workspaces(task["id"])[0]
        assert record["status"] == "cleanup_failed"
        assert record["attempts"] == CLEANUP_MAX_ATTEMPTS
        assert record["next_retry_at"] is None and "disk error" in record["last_error"]
        saved = app.state.db.get_task(task["id"])["artifacts"]["worker_cleanup"][cleaner.config.worker_id]
        assert saved["status"] == "cleanup_failed" and saved["max_attempts"] == CLEANUP_MAX_ATTEMPTS
        assert any("exhausted retry limit" in event["content"] for event in app.state.db.list_events(task["id"]))
        assert await cleaner.run_once(set()) == []


async def test_preserve_network_failure_blocks_deletion_and_rework_gets_fresh_session(tmp_path, settings, monkeypatch):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path, repo), hub)
        task, handle = await owned(app, cleaner, repo="app")
        (handle.workdir / "a.txt").write_text("new work")
        app.state.db.update_task(task["id"], session_refs={"execute": {"worker_id": "mac", "thread_id": "old"}})
        finish(app, task, "failed")
        saved = hub.preserve_cleanup
        async def offline(*args, **kwargs):
            raise OSError("preserve offline")
        monkeypatch.setattr(hub, "preserve_cleanup", offline)
        assert (await cleaner.run_once(set()))[0]["errors"]
        assert handle.workdir.exists() and handle.output_dir.exists()
        monkeypatch.setattr(hub, "preserve_cleanup", saved)
        with app.state.db.transaction() as c:
            c.execute("UPDATE worker_workspaces SET next_retry_at=NULL")
        assert not (await cleaner.run_once(set()))[0]["errors"]
        updated = app.state.engine.request_rework(task["id"], "try again")
        assert "thread_id" not in updated["session_refs"]["execute"]
        restored = await cleaner.manager.prepare(updated)
        assert (restored.workdir / "a.txt").read_text() == "new work"


async def test_nested_git_paths_are_preserved(tmp_path, settings):
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        task, handle = await owned(app, cleaner)
        (handle.workdir / "clone" / ".git").mkdir(parents=True)
        finish(app, task)
        assert "nested repository" in (await cleaner.run_once(set()))[0]["errors"][0]
        assert handle.workdir.exists()


async def test_cleanup_records_multiple_owners_cancellation_and_late_finalize(tmp_path, settings, monkeypatch):
    import asyncio

    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        task, handle = await owned(app, cleaner)
        refs = app.state.db.get_task(task["id"])["session_refs"]
        refs["review"] = {"worker_id": "other", "thread_id": "old-review"}
        app.state.db.update_task(task["id"], session_refs=refs)
        await hub.register_workspace(task["id"], "other")
        finish(app, task, "failed")
        assert all(w["status"] == "pending" for w in app.state.db.worker_workspaces(task["id"]))
        fn = hub.preserve_cleanup
        async def cancelled(*args, **kwargs):
            raise asyncio.CancelledError
        monkeypatch.setattr(hub, "preserve_cleanup", cancelled)
        with pytest.raises(asyncio.CancelledError):
            await cleaner.run_once(set())
        reservation = app.state.db.cleanup_reservation(task["id"])
        assert reservation and handle.workdir.exists()
        with pytest.raises(EngineError, match="cleanup in progress"):
            app.state.engine.request_rework(task["id"], "race")
        monkeypatch.setattr(hub, "preserve_cleanup", fn)
        assert not (await cleaner.run_once(set()))[0]["errors"]
        # The second owner's workspace remains separately pending.
        other = next(w for w in app.state.db.worker_workspaces(task["id"]) if w["worker_id"] == "other")
        assert other["status"] == "pending"
        app.state.engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
            worker_id="mac", exit_code=1, session_ref={"thread_id": "late-old-session"}))
        assert "thread_id" not in app.state.db.get_task(task["id"])["session_refs"]["execute"]


async def test_push_rejection_and_queued_race_leave_both_products_intact(tmp_path, settings, monkeypatch):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path, repo), hub)
        task, handle = await owned(app, cleaner, repo="app")
        (handle.workdir / "a.txt").write_text("must preserve")
        finish(app, task, "failed")
        original = cleaner._git
        async def rejected(path, *args, **kwargs):
            if args[0] == "push":
                raise OSError("push rejected")
            return await original(path, *args, **kwargs)
        monkeypatch.setattr(cleaner, "_git", rejected)
        assert (await cleaner.run_once(set()))[0]["errors"] == ["push rejected"]
        assert handle.workdir.exists() and handle.output_dir.exists()
        monkeypatch.setattr(cleaner, "_git", original)
        with app.state.db.transaction() as c:
            c.execute("UPDATE worker_workspaces SET next_retry_at=NULL")
        original_begin = hub.begin_cleanup
        async def race(*args, **kwargs):
            app.state.engine.request_rework(task["id"], "requeued during cleanup listing")
            return await original_begin(*args, **kwargs)
        monkeypatch.setattr(hub, "begin_cleanup", race)
        await cleaner.run_once(set())
        assert app.state.db.get_task(task["id"])["status"] == "queued"
        assert handle.workdir.exists() and handle.output_dir.exists()


async def test_cleaner_ignores_shared_fetch_head_and_detects_post_preserve_writes(tmp_path, settings, monkeypatch):
    repo = _make_repo(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path, repo), hub)
        task, handle = await owned(app, cleaner, repo="app")
        (handle.workdir / "a.txt").write_text("unmerged final change")
        app.state.db.update_task(task["id"], status="done", finished_at=iso(now_dt()))
        git = cleaner._git
        async def no_shared_fetch_head(path, *args, **kwargs):
            assert "FETCH_HEAD" not in args
            return await git(path, *args, **kwargs)
        monkeypatch.setattr(cleaner, "_git", no_shared_fetch_head)
        save = hub.preserve_cleanup
        async def edit_after_preserve(*args, **kwargs):
            await save(*args, **kwargs)
            (handle.workdir / "a.txt").write_text("new data after preserve")
        monkeypatch.setattr(hub, "preserve_cleanup", edit_after_preserve)
        result = (await cleaner.run_once(set()))[0]
        assert "changed after remote preservation" in result["errors"][0]
        assert handle.workdir.exists() and handle.output_dir.exists()


async def test_daemon_cleanup_runs_at_full_agent_capacity(tmp_path, settings):
    import asyncio
    from worker.main import WorkerDaemon

    async with open_hub(settings) as (app, hub, _):
        config = config_for(tmp_path)
        config.cleanup_interval_sec = 0.02
        cleaner = TerminalArtifactCleaner(config, hub)
        task, handle = await owned(app, cleaner)
        finish(app, task)
        daemon = WorkerDaemon(config, hub, cleaner.manager, {})
        blocker = asyncio.create_task(asyncio.Event().wait())
        daemon._running["T-999"] = blocker
        daemon._running_executors["T-999"] = "codex"
        config.max_concurrency = 1
        stop = asyncio.Event()
        loop = asyncio.create_task(daemon.cleaner.run_loop(stop, daemon._running))
        try:
            assert daemon.available_executors() == []
            for _ in range(100):
                if not handle.workdir.exists():
                    break
                await asyncio.sleep(0.01)
            assert not handle.workdir.exists()
        finally:
            stop.set()
            await loop
            blocker.cancel()
            await asyncio.gather(blocker, return_exceptions=True)


async def test_cleanup_is_fenced_by_host_lock_and_owner_registration(tmp_path, settings):
    async with open_hub(settings) as (app, hub, _):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        task, handle = await owned(app, cleaner)
        finish(app, task)
        other = TerminalArtifactCleaner(cleaner.config, hub)
        with cleaner.host_lock() as locked:
            assert locked
            assert await other.run_once(set()) == []
            assert handle.workdir.exists()
        with pytest.raises(httpx.HTTPStatusError):
            await hub.register_workspace(task["id"], "not-owner")
        assert (await other.run_once(set()))[0]["errors"] == []


async def test_cleanup_git_children_inherit_restart_fence(tmp_path, settings):
    async with open_hub(settings) as (_, hub, __):
        cleaner = TerminalArtifactCleaner(config_for(tmp_path), hub)
        with cleaner.host_lock() as acquired:
            assert acquired
            # Read fdinfo from the actual Git child via its shell alias. A new
            # cleanup process must inherit a reference to the same flock.
            _, output = await cleaner._git(tmp_path, "-c", "alias.fence=!ls -l /proc/$$/fd", "fence")
            assert ".cleanup-" in output and ".lock" in output
        assert cleaner.git_runner.git_pass_fds == ()


def test_disk_warning_and_additive_migration(tmp_path, caplog):
    config = config_for(tmp_path)
    config.disk_warning_percent = 0.0001
    report = disk_report(config)
    assert report and all(r["warning"] for r in report)
    assert "disk usage" in caplog.text
    db = Database(str(tmp_path / "migrate.db"))
    db.close()
    db = Database(str(tmp_path / "migrate.db"))
    assert db.worker_workspaces() == []
    db.close()


def test_disk_warning_uses_configured_85_percent_threshold(tmp_path, caplog, monkeypatch):
    config = config_for(tmp_path)
    config.disk_warning_percent = 85.0
    monkeypatch.setattr("worker.lifecycle_cleanup.shutil.disk_usage",
                        lambda _path: shutil._ntuple_diskusage(100, 86, 14))
    report = disk_report(config)
    assert report and report[0]["used_percent"] == 86.0 and report[0]["warning"] is True
    assert "86.00% >= 85.00%" in caplog.text
