from __future__ import annotations

from pathlib import Path

import pytest

from worker.cleanup_backlog import ScratchBacklogCleaner
from test_cleanup import config_for, old_task
from test_worker_daemon import open_hub


async def test_backlog_confirmation_age_batches_and_live_state_protection(tmp_path, settings):
    import os
    import time

    async with open_hub(settings) as (app, hub, _):
        config = config_for(tmp_path)
        root = Path(config.scratch_root)
        root.mkdir()
        tasks = []
        for index, status in enumerate(["done", "cancelled", "failed", "running", "queued", "blocked", "in_review"]):
            task = old_task(app.state.engine, app.state.db, status=status)
            path = root / task["id"]
            path.mkdir()
            (path / "result").write_text("evidence")
            stamp = time.time() - (10-index)*86400
            os.utime(path / "result", (stamp, stamp))
            os.utime(path, (stamp, stamp))
            tasks.append((task, path))
        cleaner = ScratchBacklogCleaner(config, hub)
        plan = await cleaner.plan(min_age_days=2, batch_size=1)
        assert len(plan["selected"]) == 1 and plan["selected"][0]["task_id"] == tasks[0][0]["id"]
        assert len([i for i in plan["items"] if i["eligible"]]) == 2
        with pytest.raises(ValueError, match="confirmation"):
            await cleaner.execute(plan, "wrong")
        result = await cleaner.execute(plan, plan["confirmation"])
        assert result["released_bytes"] == 8 and result["disk_after"]
        assert not tasks[0][1].exists()
        assert all(p.exists() for _, p in tasks[1:])
        plan = await cleaner.plan(min_age_days=2, batch_size=10)
        # A task that changes state after confirmation is never deleted.
        app.state.db.update_task(tasks[1][0]["id"], status="running")
        result = await cleaner.execute(plan, plan["confirmation"])
        assert "state changed" in result["results"][0]["error"]
        assert tasks[1][1].exists()


async def test_backlog_rejects_modified_data_symlinks_nested_git_and_open_files(tmp_path, settings):
    async with open_hub(settings) as (app, hub, _):
        config = config_for(tmp_path)
        root = Path(config.scratch_root)
        root.mkdir()
        task = old_task(app.state.engine, app.state.db)
        path = root / task["id"]
        path.mkdir()
        (path / "keep").write_text("unchanged")
        cleaner = ScratchBacklogCleaner(config, hub)
        plan = await cleaner.plan(min_age_days=0)
        (path / "keep").write_text("changed")
        result = await cleaner.execute(plan, plan["confirmation"])
        assert "changed since preview" in result["results"][0]["error"]
        assert path.exists()
        (path / "clone" / ".git").mkdir(parents=True)
        assert not (await cleaner.plan(0))["selected"]
        (path / "clone" / ".git").rmdir()
        with (path / "keep").open():
            assert not (await cleaner.plan(0))["selected"]
        outside = tmp_path / "outside"
        outside.mkdir()
        other = old_task(app.state.engine, app.state.db)
        (root / other["id"]).symlink_to(outside)
        plan = await cleaner.plan(0)
        assert "symlink" in next(i for i in plan["items"] if i["task_id"] == other["id"])["reason"]
