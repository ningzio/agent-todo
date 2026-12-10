from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import httpx

from server.db import Database
from server.event_bus import event_page
from server.main import create_app
from shared.models import TaskCreate
from worker.adapters.base import ExecutionResult
from worker.config import WorkerConfig, load_worker_config
from worker.hub_client import HubClient
from worker.main import WorkerDaemon
from worker.worktree import WorktreeManager


class HeldAdapter:
    name = "codex"

    def __init__(self):
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = False
        self.closed = False

    async def run(self, task, handle, prompt, **kwargs):
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return ExecutionResult(exit_code=0, summary="completed naturally")

    async def close(self):
        self.closed = True


async def _wait_for(predicate, timeout=2.0):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(wait(), timeout)


async def _call_mcp(client, token, name, arguments):
    response = await client.post(
        "/mcp/muse",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
    )
    assert response.status_code == 200, response.text
    return response.json()["result"]["structuredContent"]


def _config(tmp_path: Path, *, timeout=3600, **overrides):
    return WorkerConfig(
        worker_id="drain-worker",
        name="Drain worker",
        hub_url="http://hub.test",
        worker_token="work-tok",
        agent_mcp_token="agent-tok",
        capabilities=["codex"],
        max_concurrency=1,
        poll_interval_sec=0.01,
        heartbeat_interval_sec=0.01,
        drain_timeout_sec=timeout,
        drain_marker_path=str(tmp_path / "worker.drain"),
        scratch_root=str(tmp_path / "scratch"),
        worktree_root=str(tmp_path / "worktrees"),
        **overrides,
    )


@asynccontextmanager
async def _hub(settings):
    app = create_app(settings)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://hub.test"
    ) as client:
        hub = HubClient("http://hub.test", settings.worker_token, client=client)
        yield app, hub, client


def test_legacy_worker_config_keeps_defaults_and_accepts_drain_settings(tmp_path):
    config_file = tmp_path / "worker.toml"
    config_file.write_text(
        '''worker_id = "legacy"
hub_url = "http://hub.test"
worker_token = "test-worker"
agent_mcp_token = "test-agent"
capabilities = ["codex"]
''',
        encoding="utf-8",
    )

    legacy = load_worker_config(config_file)
    assert legacy.drain_marker_path == str(Path("~/.agent-todo/worker.drain").expanduser())
    assert legacy.drain_timeout_sec == 3600

    config_file.write_text(
        config_file.read_text(encoding="utf-8")
        + 'drain_marker_path = "~/agent-todo/restart.drain"\n'
        + "drain_timeout_sec = 120\n",
        encoding="utf-8",
    )
    configured = load_worker_config(config_file)
    assert configured.drain_marker_path == str(Path("~/agent-todo/restart.drain").expanduser())
    assert configured.drain_timeout_sec == 120


async def test_drain_blocks_claims_is_visible_and_timeout_does_not_cancel_running_task(
    tmp_path, settings
):
    async with _hub(settings) as (app, hub, client):
        config = _config(tmp_path, timeout=0)
        adapter = HeldAdapter()
        daemon = WorkerDaemon(
            config,
            hub,
            WorktreeManager({}, config.worktree_root, config.scratch_root),
            {"codex": adapter},
        )
        running = app.state.engine.create_task(TaskCreate(title="finish naturally"))
        queued = app.state.engine.create_task(TaskCreate(title="must stay queued"))
        stop_event = asyncio.Event()
        runner = asyncio.create_task(daemon.run_forever(stop_event))

        try:
            await asyncio.wait_for(adapter.started.wait(), 2)
            assert app.state.db.get_task(running["id"])["status"] == "running"

            event_cursor = app.state.db.event_head()
            Path(config.drain_marker_path).touch()
            await _wait_for(
                lambda: bool(
                    (workers := app.state.db.list_workers())
                    and workers[0].get("draining")
                )
            )

            worker = app.state.db.list_workers()[0]
            assert worker["status"] == "draining"
            assert worker["online"] is True
            assert worker["drain_timed_out"] is True
            assert app.state.db.get_task(queued["id"])["status"] == "queued"
            assert set(daemon._running) == {running["id"]}
            assert adapter.cancelled is False

            overview = (
                await client.get(
                    "/api/ui/overview",
                    headers={"Authorization": f"Bearer {settings.admin_token}"},
                )
            ).json()
            ui_worker = next(w for w in overview["workers"] if w["id"] == config.worker_id)
            assert ui_worker["status"] == "draining"
            assert ui_worker["draining"] is True
            muse = await _call_mcp(client, settings.muse_mcp_token, "list_workers", {})
            muse_worker = next(w for w in muse["result"] if w["id"] == config.worker_id)
            assert muse_worker["status"] == "draining"
            assert muse_worker["draining"] is True

            events = app.state.db.list_events("_system")
            timeout_events = [e for e in events if e["event_type"] == "worker_drain_timeout"]
            assert len(timeout_events) == 1
            assert timeout_events[0]["payload"]["worker_id"] == config.worker_id
            public_events = event_page(app.state.db, 0)["events"]
            public_timeout = next(e for e in public_events if e["type"] == "worker.drain.timeout")
            assert public_timeout["payload"]["worker_id"] == config.worker_id
            api_events = await client.get(
                f"/api/ui/events?after_id={event_cursor}",
                headers={"Authorization": f"Bearer {settings.admin_token}"},
            )
            assert api_events.status_code == 200
            assert any(
                event["type"] == "worker.drain.timeout"
                and event["payload"]["worker_id"] == config.worker_id
                for event in api_events.json()["events"]
            )

            # Repeated heartbeats publish only one timeout event for this drain episode.
            await daemon.heartbeat_once()
            assert len(
                [e for e in app.state.db.list_events("_system")
                 if e["event_type"] == "worker_drain_timeout"]
            ) == 1

            adapter.release.set()
            await asyncio.wait_for(runner, 3)
            assert adapter.cancelled is False
            assert app.state.db.get_task(running["id"])["status"] == "in_review"
            assert app.state.db.get_task(queued["id"])["status"] == "queued"
        finally:
            adapter.release.set()
            if not runner.done():
                stop_event.set()
                await asyncio.wait_for(runner, 3)


async def test_legacy_heartbeat_defaults_to_not_draining_and_clears_stale_status(
    tmp_path, settings
):
    async with _hub(settings) as (app, _hub_client, client):
        config = _config(tmp_path)
        marker = Path(config.drain_marker_path)
        marker.touch()
        hub = HubClient("http://hub.test", settings.worker_token, client=client)
        await hub.heartbeat(
            worker_id=config.worker_id,
            name=config.name,
            capabilities=config.capabilities,
            max_concurrency=config.concurrency_limit,
            running_task_ids=[],
            draining=True,
            drain_started_at="2026-01-01T00:00:00+00:00",
        )
        assert app.state.db.list_workers()[0]["draining"] is True

        response = await client.post(
            "/api/workers/heartbeat",
            headers={"Authorization": f"Bearer {settings.worker_token}"},
            json={
                "worker_id": config.worker_id,
                "capabilities": config.capabilities,
                "running_task_ids": [],
            },
        )
        assert response.status_code == 200, response.text
        updated = app.state.db.list_workers()[0]
        assert updated["status"] == "online"
        assert updated["draining"] is False
        assert updated["drain_started_at"] is None
        assert updated["drain_timed_out"] is False


def test_existing_workers_table_gets_additive_drain_migration(tmp_path):
    path = tmp_path / "legacy.db"
    db = Database(str(path))
    db.heartbeat(
        "legacy", "Legacy worker", ["codex"], 1, [], {}, lease_seconds=90
    )
    with db.transaction() as connection:
        connection.execute("ALTER TABLE workers DROP COLUMN drain_timed_out")
        connection.execute("ALTER TABLE workers DROP COLUMN drain_started_at")
        connection.execute("ALTER TABLE workers DROP COLUMN draining")
    db.close()

    migrated = Database(str(path))
    try:
        columns = {
            row["name"]
            for row in migrated._conn.execute("PRAGMA table_info(workers)").fetchall()
        }
        assert {"draining", "drain_started_at", "drain_timed_out"} <= columns
        legacy = migrated.list_workers()[0]
        assert legacy["draining"] is False
        assert legacy["drain_started_at"] is None
        assert legacy["drain_timed_out"] is False
    finally:
        migrated.close()


async def test_drain_exit_waits_for_finalize_clears_marker_and_requests_supervisor_restart(
    tmp_path, settings
):
    async with _hub(settings) as (app, hub, _client):
        config = _config(tmp_path)
        marker = Path(config.drain_marker_path)
        adapter = HeldAdapter()
        daemon = WorkerDaemon(
            config,
            hub,
            WorktreeManager({}, config.worktree_root, config.scratch_root),
            {"codex": adapter},
        )
        task = app.state.engine.create_task(TaskCreate(title="natural finish"))
        finalize_started = asyncio.Event()
        release_finalize = asyncio.Event()
        original_finalize = hub.finalize

        async def delayed_finalize(task_id, **kwargs):
            finalize_started.set()
            await release_finalize.wait()
            return await original_finalize(task_id, **kwargs)

        hub.finalize = delayed_finalize
        stop_event = asyncio.Event()
        runner = asyncio.create_task(daemon.run_forever(stop_event))

        try:
            await asyncio.wait_for(adapter.started.wait(), 2)
            marker.touch()
            await _wait_for(lambda: app.state.db.list_workers() and app.state.db.list_workers()[0]["draining"])
            assert not stop_event.is_set()
            adapter.release.set()
            await asyncio.wait_for(finalize_started.wait(), 2)
            lease_before = app.state.db.get_task(task["id"])["lease_expires_at"]
            assert task["id"] in daemon._running
            assert daemon.running_by_executor() == {"codex": 1}
            await daemon.heartbeat_once()
            lease_during_finalize = app.state.db.get_task(task["id"])["lease_expires_at"]
            assert lease_during_finalize >= lease_before
            assert not stop_event.is_set()
            release_finalize.set()
            await asyncio.wait_for(runner, 3)

            assert stop_event.is_set()
            assert not marker.exists()
            assert adapter.cancelled is False
            assert adapter.closed is True
            assert app.state.db.get_task(task["id"])["status"] == "in_review"
            await daemon.heartbeat_once()  # The restarted worker's first normal heartbeat.
            worker = app.state.db.list_workers()[0]
            assert worker["status"] == "online"
            assert worker["draining"] is False
            assert worker["drain_started_at"] is None
            assert worker["version"] == daemon.hub.version.model_dump()
        finally:
            adapter.release.set()
            release_finalize.set()
            if not runner.done():
                stop_event.set()
                await asyncio.wait_for(runner, 3)


async def test_idle_drain_exits_without_timeout_notice(tmp_path, settings):
    async with _hub(settings) as (app, hub, _client):
        config = _config(tmp_path, timeout=0)
        marker = Path(config.drain_marker_path)
        marker.touch()
        adapter = HeldAdapter()
        daemon = WorkerDaemon(
            config,
            hub,
            WorktreeManager({}, config.worktree_root, config.scratch_root),
            {"codex": adapter},
        )
        stop_event = asyncio.Event()

        await daemon.heartbeat_once()
        worker = app.state.db.list_workers()[0]
        assert worker["draining"] is True
        assert worker["drain_timed_out"] is False
        assert not [
            event for event in app.state.db.list_events("_system")
            if event["event_type"] == "worker_drain_timeout"
        ]

        await daemon.run_forever(stop_event)
        assert stop_event.is_set()
        assert not marker.exists()
        assert adapter.closed is True
        assert not [
            event for event in app.state.db.list_events("_system")
            if event["event_type"] == "worker_drain_timeout"
        ]
