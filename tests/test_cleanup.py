from __future__ import annotations

import shutil
import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from server.cleanup import SYSTEM_EVENTS
from server.engine import EngineError
from server.main import create_app
from shared.models import TaskCreate, TaskStatus
from worker.cleanup import WorkerArtifactCleaner
from worker.config import WorkerConfig

from test_attachments import upload
from test_worker_daemon import _git, _make_repo, open_hub


def old_task(engine, db, *, status="done", age=15, repo=None, workflow_type="simple"):
    task = engine.create_task(TaskCreate(title=f"{status} {age}", repo=repo, workflow_type=workflow_type))
    # Populate historical states without waiting fourteen days or changing the clock.
    db.update_task(task["id"], status="running")
    engine.upload_attachment(task["id"], upload(b"123456"))
    return db.update_task(
        task["id"], status=status, result_summary="permanent report",
        finished_at=(datetime.now(timezone.utc) - timedelta(days=age)).isoformat(),
        artifacts={"output_dir": "/must/not/be/interpreted/as/a/deletion/path"},
    )


def test_hub_cleanup_only_expired_terminal_tasks_and_retains_records(stack):
    tasks = [old_task(stack.engine, stack.db, status=s.value) for s in TaskStatus]
    recent = old_task(stack.engine, stack.db, age=1)
    missing = old_task(stack.engine, stack.db)
    stack.db.update_task(missing["id"], finished_at=None)
    plan = stack.engine.cleanup.run()
    expected = {t["id"] for t in tasks if t["status"] in {"done", "failed", "cancelled"}}
    assert {i["task_id"] for i in plan["items"]} == expected
    assert plan["dry_run"] and plan["retention_days"] == 14
    assert plan["task_record_retention"] == "forever"
    assert plan["estimated_bytes"] == 18
    for task in tasks:
        assert stack.engine.attachments.task_dir(task["id"]).exists()
    with pytest.raises(ValueError, match="confirmation"):
        stack.engine.cleanup.run(dry_run=False)
    report = stack.engine.cleanup.run(dry_run=False, confirmation=plan["confirmation"])
    assert report["released_bytes"] == 18
    for task in tasks:
        tid = task["id"]
        assert stack.db.get_task(tid)["result_summary"] == "permanent report"
        assert stack.db.get_task(tid)["status"] == task["status"]
        assert stack.db.list_events(tid)
        assert stack.engine.attachments.task_dir(tid).exists() == (tid not in expected)
        assert len(stack.db.list_attachments(tid)) == (0 if tid in expected else 1)
    for task in [recent, missing]:
        assert stack.engine.attachments.task_dir(task["id"]).exists()
    assert any(e["payload"].get("released_bytes") == 18 for e in stack.db.list_events(SYSTEM_EVENTS))
    empty = stack.engine.cleanup.run()
    assert empty["items"] == []
    assert stack.engine.cleanup.run(False, empty["confirmation"])["released_bytes"] == 0


def test_hub_cleanup_retention_boundary_and_stale_plan(stack, monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr("server.cleanup.now_dt", lambda: now)
    boundary = old_task(stack.engine, stack.db)
    stack.db.update_task(boundary["id"], finished_at=(now - timedelta(days=14)).isoformat())
    assert stack.engine.cleanup.run()["items"] == []
    stack.settings.artifact_retention_days = 2
    plan = stack.engine.cleanup.run()
    assert len(plan["items"]) == 1
    new = old_task(stack.engine, stack.db)
    with pytest.raises(ValueError, match="plan changed"):
        stack.engine.cleanup.run(False, plan["confirmation"])
    assert stack.engine.attachments.task_dir(boundary["id"]).exists()
    assert stack.engine.attachments.task_dir(new["id"]).exists()


def test_hub_cleanup_symlinks_and_partial_failure_are_audited(stack, tmp_path, monkeypatch):
    first = old_task(stack.engine, stack.db)
    first_dir = stack.engine.attachments.task_dir(first["id"])
    shutil.rmtree(first_dir)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep").write_text("private")
    first_dir.symlink_to(outside, target_is_directory=True)
    second = old_task(stack.engine, stack.db)
    plan = stack.engine.cleanup.run()
    assert len(plan["errors"]) == 1 and "symlink" in plan["errors"][0]["error"]
    assert [i["task_id"] for i in plan["items"]] == [second["id"]]
    second_dir = stack.engine.attachments.task_dir(second["id"])
    def partial(path):
        next(path.iterdir()).unlink()
        raise OSError("disk failure")
    monkeypatch.setattr("server.cleanup.shutil.rmtree", partial)
    result = stack.engine.cleanup.run(False, plan["confirmation"])
    assert result["released_bytes"] == 6
    assert result["results"][0]["error"] == "disk failure"
    assert second_dir.exists()
    assert (outside / "keep").read_text() == "private"
    assert any(e["payload"].get("error") == "disk failure" for e in stack.db.list_events(second["id"]))


def test_cleanup_rest_auth_confirmation_and_reservation_recovery(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        task = old_task(app.state.engine, app.state.db, status="failed")
        tid = task["id"]
        admin = {"Authorization": "Bearer adm"}
        worker = {"Authorization": "Bearer work-tok"}
        for token in ("work-tok", "agent-tok", "muse-tok", ""):
            assert client.post("/api/admin/cleanup", headers={"Authorization": f"Bearer {token}"}).status_code == 401
            assert client.get("/api/admin/cleanup/events", headers={"Authorization": f"Bearer {token}"}).status_code == 401
        for token in ("adm", "agent-tok", "muse-tok", ""):
            headers = {"Authorization": f"Bearer {token}"}
            assert client.get("/api/workers/cleanup/candidates", headers=headers).status_code == 401
            assert client.post(f"/api/workers/tasks/{tid}/cleanup/begin", headers=headers,
                               json={"worker_id": "mac", "finished_at": task["finished_at"]}).status_code == 401
            assert client.post(f"/api/workers/tasks/{tid}/cleanup/finish", headers=headers,
                               json={"worker_id": "mac", "reservation_id": "x"}).status_code == 401
        plan = client.post("/api/admin/cleanup", headers=admin).json()
        assert plan["dry_run"]
        assert client.post("/api/admin/cleanup", headers=admin, json={"dry_run": False}).status_code == 400
        candidates = client.get("/api/workers/cleanup/candidates", headers=worker).json()
        assert candidates["tasks"][0]["id"] == tid
        begin = client.post(f"/api/workers/tasks/{tid}/cleanup/begin", headers=worker,
                            json={"worker_id": "mac", "finished_at": task["finished_at"]})
        reservation = begin.json()["reservation_id"]
        with pytest.raises(EngineError, match="cleanup in progress"):
            app.state.engine.request_rework(tid, "try again")
        assert client.post("/api/admin/cleanup", headers=admin,
                           json={"dry_run": False, "confirmation": plan["confirmation"]}).status_code == 400
        assert client.post(f"/api/workers/tasks/{tid}/cleanup/finish", headers=worker,
                           json={"worker_id": "wrong", "reservation_id": reservation}).status_code == 400
        release_url = f"/api/admin/cleanup/reservations/{tid}/release"
        assert client.post(release_url, headers=worker, json={}).status_code == 401
        assert client.post(release_url, headers=admin, json={"confirmation": reservation}).status_code == 400
        assert client.post(release_url, headers=admin,
                           json={"dry_run": False, "confirmation": reservation}).status_code == 200
        assert app.state.engine.request_rework(tid, "try again")["status"] == "queued"
        assert client.post(f"/api/workers/tasks/{tid}/cleanup/begin", headers=worker,
                           json={"worker_id": "mac", "finished_at": task["finished_at"]}).status_code == 400
        assert client.get("/api/admin/cleanup/events", headers=admin).json()["events"]
    app.state.db.close()


def config_for(tmp_path, repo=None):
    return WorkerConfig(worker_id="mac", hub_url="http://hub.test", worker_token="work-tok", agent_mcp_token="agent-tok",
                        worktree_root=str(tmp_path / "worktrees"), scratch_root=str(tmp_path / "scratch"),
                        repos={"app": str(repo)} if repo else {}, auto_push_branch=False)


@pytest.mark.parametrize("workflow_type", ["simple", "design_first"])
async def test_worker_cleanup_real_git_scratch_and_remote_audit(tmp_path, settings, monkeypatch, workflow_type):
    repo = _make_repo(tmp_path)
    config = config_for(tmp_path, repo)
    async with open_hub(settings) as (app, hub, _):
        task = old_task(app.state.engine, app.state.db, status="failed", repo="app", workflow_type=workflow_type)
        tid = task["id"]
        cleaner = WorkerArtifactCleaner(config, hub)
        stages = (
            [("design", "readonly"), ("develop", "workspace-write"), ("review", "readonly")]
            if workflow_type == "design_first"
            else [("execute", "workspace-write"), ("review", "readonly"), ("research", "readonly")]
        )
        for stage, permission in stages:
            stage_task = {**task, "current_stage": stage, "permission_mode": permission}
            handle = await cleaner.manager.prepare(stage_task)
            if permission == "workspace-write":
                # Review fixtures must represent a published development branch.
                await cleaner.manager.publish(handle, stage_task, require_remote=True)
        scratch = Path(config.scratch_root) / tid
        (scratch / "report.log").write_text("report outside git")
        outside = tmp_path / "outside.txt"
        outside.write_text("keep")
        (scratch / "link").symlink_to(outside)
        # Local leftovers belonging to nonterminal tasks and unlisted repos stay.
        active = old_task(app.state.engine, app.state.db, status="running", repo="app")
        review = old_task(app.state.engine, app.state.db, status="in_review", repo="app")
        unknown = old_task(app.state.engine, app.state.db, repo="not-allowed")
        protected = []
        for t in [active, review]:
            directory = Path(config.scratch_root) / t["id"]
            directory.mkdir()
            (directory / "keep").write_text("active")
            protected.append(directory)
        unknown_tree = Path(config.worktree_root) / "not-allowed" / unknown["id"]
        unknown_tree.mkdir(parents=True)
        protected.append(unknown_tree)
        preview = await cleaner.run()
        assert preview["errors"] == []
        assert len(preview["items"]) == 1 and len(preview["items"][0]["products"]) == 4
        assert all(Path(p["path"]).exists() for p in preview["items"][0]["products"])
        with pytest.raises(ValueError, match="confirmation"):
            await cleaner.run(dry_run=False)
        original = shutil.rmtree
        def assert_reserved(path, *args, **kwargs):
            with pytest.raises(EngineError, match="cleanup in progress"):
                app.state.engine.request_rework(tid, "race")
            return original(path, *args, **kwargs)
        monkeypatch.setattr("worker.cleanup.shutil.rmtree", assert_reserved)
        result = await cleaner.run(dry_run=False, confirmation=preview["confirmation"])
        assert result["results"][0]["errors"] == []
        assert result["released_bytes"] == preview["estimated_bytes"] > 0
        assert all(not Path(p["path"]).exists() for p in preview["items"][0]["products"])
        assert all(p.exists() for p in protected)
        assert outside.read_text() == "keep"
        import subprocess
        refs = subprocess.check_output(["git", "worktree", "list", "--porcelain"], cwd=repo, text=True)
        assert tid not in refs and f"worktree {repo}" in refs
        _git(repo, "show-ref", "--verify", f"refs/heads/agent/{tid}")
        assert app.state.db.get_task(tid)["result_summary"] == "permanent report"
        assert app.state.db.cleanup_reservation(tid) is None
        assert any(e["payload"].get("released_bytes") == result["released_bytes"]
                   for e in app.state.db.list_events(tid))
        assert app.state.engine.request_rework(tid, "safe now")["status"] == "queued"


async def test_worker_cleanup_rechecks_hub_before_deleting_and_fails_closed(tmp_path, settings, monkeypatch):
    config = config_for(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        task = old_task(app.state.engine, app.state.db, status="failed")
        tid = task["id"]
        directory = Path(config.scratch_root) / tid
        directory.mkdir(parents=True)
        (directory / "keep").write_text("wip")
        cleaner = WorkerArtifactCleaner(config, hub)
        plan = await cleaner.run()
        original_begin = hub.begin_cleanup
        async def race(*args, **kwargs):
            app.state.engine.request_rework(tid, "race")
            return await original_begin(*args, **kwargs)
        monkeypatch.setattr(hub, "begin_cleanup", race)
        result = await cleaner.run(dry_run=False, confirmation=plan["confirmation"])
        assert result["results"][0]["errors"]
        assert (directory / "keep").read_text() == "wip"
        assert app.state.db.cleanup_reservation(tid) is None
        # Reset as a historical failure and simulate losing the finish response.
        app.state.db.update_task(tid, status="failed", finished_at=task["finished_at"])
        monkeypatch.setattr(hub, "begin_cleanup", original_begin)
        async def offline(*args, **kwargs):
            raise OSError("offline")
        monkeypatch.setattr(hub, "finish_cleanup", offline)
        plan = await cleaner.run()
        result = await cleaner.run(dry_run=False, confirmation=plan["confirmation"])
        assert "reservation_id=" in result["results"][0]["errors"][0]
        assert not directory.exists()
        assert app.state.db.cleanup_reservation(tid)
        with pytest.raises(EngineError, match="cleanup in progress"):
            app.state.engine.request_rework(tid, "unsafe until released")


async def test_worker_cleanup_skips_unsafe_paths_and_unexpected_branches(tmp_path, settings):
    repo = _make_repo(tmp_path)
    config = config_for(tmp_path, repo)
    async with open_hub(settings) as (app, hub, _):
        task = old_task(app.state.engine, app.state.db, repo="app")
        cleaner = WorkerArtifactCleaner(config, hub)
        handle = await cleaner.manager.prepare({**task, "permission_mode": "workspace-write"})
        _git(handle.workdir, "checkout", "-b", "unrelated-branch")
        plan = await cleaner.run()
        assert not plan["items"] and "unexpected branch" in plan["errors"][0]["error"]
        assert handle.workdir.exists()
        # An exact task-name symlink may not redirect cleanup outside the root.
        other = old_task(app.state.engine, app.state.db)
        outside = tmp_path / "outside"
        outside.mkdir()
        (Path(config.scratch_root) / other["id"]).symlink_to(outside, target_is_directory=True)
        plan = await cleaner.run()
        assert any("symlink" in e["error"] for e in plan["errors"])
        assert outside.exists()
        alias = tmp_path / "alias"
        alias.symlink_to(Path(config.scratch_root), target_is_directory=True)
        bad_config = config.model_copy(update={"scratch_root": str(alias)})
        with pytest.raises(ValueError, match="symlink"):
            WorkerArtifactCleaner(bad_config, hub)


async def test_worker_cleanup_cancellation_keeps_reservation(tmp_path, settings, monkeypatch):
    config = config_for(tmp_path)
    async with open_hub(settings) as (app, hub, _):
        task = old_task(app.state.engine, app.state.db, status="failed")
        directory = Path(config.scratch_root) / task["id"]
        directory.mkdir(parents=True)
        (directory / "keep").write_text("wip")
        cleaner = WorkerArtifactCleaner(config, hub)
        plan = await cleaner.run()
        describe = cleaner._describe
        async def interrupt(tid, product):
            if app.state.db.cleanup_reservation(tid):
                raise asyncio.CancelledError()
            return await describe(tid, product)
        monkeypatch.setattr(cleaner, "_describe", interrupt)
        with pytest.raises(asyncio.CancelledError):
            await cleaner.run(dry_run=False, confirmation=plan["confirmation"])
        assert directory.exists() and app.state.db.cleanup_reservation(task["id"])
        with pytest.raises(EngineError, match="cleanup in progress"):
            app.state.engine.request_rework(task["id"], "wait for process exit")
