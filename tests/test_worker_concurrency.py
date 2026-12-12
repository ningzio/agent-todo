"""Concurrency gates exercised through the daemon, REST claims and Hub state."""

from __future__ import annotations

import asyncio
import json
import sqlite3

import httpx
import pytest
from pydantic import ValidationError

from server.db import Database
from server.main import create_app
from shared.models import TaskCreate
from worker.adapters.base import ExecutionResult
from worker.config import WorkerConfig, load_worker_config
from worker.hub_client import HubClient
from worker.main import WorkerDaemon
from worker.worktree import WorktreeManager


def config(tmp_path, **overrides):
    values = dict(
        worker_id="mac", hub_url="http://hub.test", worker_token="work-tok",
        agent_mcp_token="agent-tok", capabilities=["codex", "antigravity", "cue", "macos"],
        cue_webhook_url="http://127.0.0.1/hook", scratch_root=str(tmp_path / "scratch"),
        worktree_root=str(tmp_path / "worktrees"),
    )
    values.update(overrides)
    return WorkerConfig(**values)


@pytest.mark.parametrize("legacy_limit", [2, 5])
def test_legacy_toml_retains_shared_pool(tmp_path, legacy_limit):
    path = tmp_path / "worker.toml"
    caps = '["codex", "antigravity", "macos"]' if legacy_limit == 2 else '["codex", "server-ops"]'
    path.write_text(f'''worker_id = "legacy"
hub_url = "http://hub.test"
worker_token = "test-worker"
agent_mcp_token = "test-agent"
capabilities = {caps}
max_concurrency = {legacy_limit}
''')
    cfg = load_worker_config(path)
    assert cfg.executor_concurrency == {}
    assert cfg.max_concurrency == cfg.concurrency_limit == legacy_limit


@pytest.mark.parametrize("ceiling,effective", [(None, 4), (2, 2), (9, 4)])
def test_per_executor_toml_sum_and_optional_machine_ceiling(tmp_path, ceiling, effective):
    path = tmp_path / "worker.toml"
    path.write_text('''worker_id = "mac"
hub_url = "http://hub.test"
worker_token = "test-worker"
agent_mcp_token = "test-agent"
capabilities = ["codex", "antigravity", "cue", "macos"]
cue_webhook_url = "http://127.0.0.1/hook"
max_concurrency = 2
''' + (f"global_concurrency = {ceiling}\n" if ceiling is not None else "") + '''
[executor_concurrency]
codex = 2
antigravity = 1
cue = 1
''')
    cfg = load_worker_config(path)
    assert cfg.executor_concurrency == {"codex": 2, "antigravity": 1, "cue": 1}
    assert cfg.concurrency_limit == effective
    # Legacy worker files can keep their old max_concurrency line while the
    # new executor pool defaults to the sum unless global_concurrency is set.


def test_per_executor_toml_can_advertise_a_disabled_optional_executor(tmp_path):
    cfg = config(tmp_path, capabilities=["codex", "antigravity", "macos"],
                 executor_concurrency={"codex": 2, "antigravity": 1, "cue": 1})
    assert cfg.concurrency_limit == 4


@pytest.mark.parametrize("limits", [
    {"codex": 0, "antigravity": 1, "cue": 1},
    {"codex": -1, "antigravity": 1, "cue": 1},
    {"codex": True, "antigravity": 1, "cue": 1},
    {"codex": 1.5, "antigravity": 1, "cue": 1},
    {"codex": 2},
    {"codex": 2, "antigravity": 1, "cue": 1, "bad name": 1},
])
def test_invalid_or_incomplete_limits_fail_at_config_load(tmp_path, limits):
    with pytest.raises(ValidationError):
        config(tmp_path, executor_concurrency=limits)


class HeldAdapter:
    """Hold execution until the test releases it; no external process or service."""

    def __init__(self, name):
        self.name = name
        self.release = asyncio.Event()

    async def run(self, task, handle, prompt, **kwargs):
        await self.release.wait()
        if task["title"] == "raise":
            raise RuntimeError("simulated adapter failure")
        return ExecutionResult(exit_code=1 if task["title"] == "fail" else 0)

    async def close(self):
        pass


def daemon_for(cfg, hub):
    adapters = {name: HeldAdapter(name) for name in ("codex", "antigravity", "cue")}
    daemon = WorkerDaemon(cfg, hub, WorktreeManager({}, cfg.worktree_root, cfg.scratch_root), adapters)
    return daemon, adapters


async def drain(daemon, adapters):
    for adapter in adapters.values():
        adapter.release.set()
    await asyncio.wait_for(asyncio.gather(*list(daemon._running.values())), timeout=5)


async def test_full_codex_pool_does_not_block_agy_or_cue_and_preserves_capabilities(tmp_path, settings):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            daemon, adapters = daemon_for(config(tmp_path, executor_concurrency={"codex": 2, "antigravity": 1, "cue": 1}), hub)
            await daemon.heartbeat_once()  # registration advertises an effective total of four
            codex = [app.state.engine.create_task(TaskCreate(title="codex", priority="P0")) for _ in range(3)]
            # The first-stage capability pin still includes Codex; it must not
            # disappear just because that executor's own pool is full.
            agy = app.state.engine.create_task(TaskCreate(
                title="agy", stage_executor="antigravity", required_capabilities=["codex", "macos"],
            ))
            cue = app.state.engine.create_task(TaskCreate(title="cue", stage_executor="cue"))
            try:
                for _ in range(4):
                    assert await daemon.poll_once()
                assert set(daemon._running) == {codex[0]["id"], codex[1]["id"], agy["id"], cue["id"]}
                assert app.state.db.get_task(codex[2]["id"])["status"] == "queued"
                assert not await daemon.poll_once()
                await daemon.heartbeat_once()
                worker = app.state.db.list_workers()[0]
                assert worker["max_concurrency"] == worker["running_count"] == 4
                assert worker["executor_concurrency"] == {"codex": 2, "antigravity": 1, "cue": 1}
                assert worker["running_by_executor"] == {"codex": 2, "antigravity": 1, "cue": 1}
                overview = (await client.get("/api/ui/overview", headers={
                    "Authorization": f"Bearer {settings.admin_token}"
                })).json()
                public_worker = next(w for w in overview["workers"] if w["id"] == "mac")
                assert public_worker["running_count"] == public_worker["max_concurrency"] == 4
                assert public_worker["executor_concurrency"] == worker["executor_concurrency"]
                assert public_worker["running_by_executor"] == worker["running_by_executor"]
                muse_response = await client.post("/mcp/muse", headers={
                    "Authorization": f"Bearer {settings.muse_mcp_token}",
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                         "params": {"name": "list_workers", "arguments": {}}})
                assert muse_response.status_code == 200
                muse_content = muse_response.json()["result"]["structuredContent"]
                muse_workers = muse_content.get("result", muse_content)
                muse_worker = next(w for w in muse_workers if w["id"] == "mac")
                assert muse_worker["running"] == muse_worker["max_concurrency"] == 4
                assert muse_worker["executor_concurrency"] == worker["executor_concurrency"]
                assert muse_worker["running_by_executor"] == worker["running_by_executor"]
            finally:
                await drain(daemon, adapters)
            await daemon.heartbeat_once()
            assert daemon.running_by_executor() == {"codex": 0, "antigravity": 0, "cue": 0}
            assert app.state.db.list_workers()[0]["running_by_executor"] == daemon.running_by_executor()


@pytest.mark.parametrize("per_executor", [True, False])
async def test_machine_ceiling_gates_every_executor_including_legacy_pool(tmp_path, settings, per_executor):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            opts = ({"executor_concurrency": {"codex": 2, "antigravity": 1, "cue": 1},
                     "global_concurrency": 2} if per_executor else {})
            daemon, adapters = daemon_for(config(tmp_path, max_concurrency=2, **opts), hub)
            await daemon.heartbeat_once()
            codex = [app.state.engine.create_task(TaskCreate(title="codex")) for _ in range(2)]
            agy = app.state.engine.create_task(TaskCreate(title="agy", stage_executor="antigravity"))
            cue = app.state.engine.create_task(TaskCreate(title="cue", stage_executor="cue"))
            try:
                # Concurrent callers must reserve a slot before issuing another claim.
                assert sum(await asyncio.gather(*(daemon.poll_once() for _ in range(4)))) == 2
                assert set(daemon._running) == {task["id"] for task in codex}
                assert not await daemon.poll_once()
                assert app.state.db.get_task(agy["id"])["status"] == "queued"
                assert app.state.db.get_task(cue["id"])["status"] == "queued"
                adapters["codex"].release.set()
                await asyncio.gather(*list(daemon._running.values()))
                assert await daemon.poll_once()
                assert await daemon.poll_once()
                assert set(daemon._running) == {agy["id"], cue["id"]}
                assert not await daemon.poll_once()
            finally:
                await drain(daemon, adapters)


@pytest.mark.parametrize("outcome,status", [("success", "in_review"), ("fail", "failed"), ("raise", "failed"), ("cancel", "cancelled")])
async def test_counts_fall_after_completion_failure_and_abort(tmp_path, settings, outcome, status):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            daemon, adapters = daemon_for(config(tmp_path, executor_concurrency={"codex": 1, "antigravity": 1, "cue": 1}), hub)
            await daemon.heartbeat_once()
            task = app.state.engine.create_task(TaskCreate(title=outcome, max_retries=0))
            pending = app.state.engine.create_task(TaskCreate(title="next"))
            assert await daemon.poll_once()
            running = list(daemon._running.values())
            try:
                await daemon.heartbeat_once()
                assert daemon.running_by_executor()["codex"] == 1
                assert not await daemon.poll_once()
                if outcome == "cancel":
                    app.state.engine.cancel_task(task["id"], "test cancellation")
                    await daemon.heartbeat_once()
                else:
                    adapters["codex"].release.set()
                await asyncio.gather(*running, return_exceptions=True)
                assert app.state.db.get_task(task["id"])["status"] == status
                assert daemon.running_by_executor()["codex"] == 0
                # Remote aborts are intentionally not finalized by the worker;
                # the next heartbeat publishes the now-empty local occupancy.
                if outcome == "cancel":
                    await daemon.heartbeat_once()
                # Server transitions also reset occupancy before a new heartbeat.
                assert app.state.db.list_workers()[0]["running_by_executor"]["codex"] == 0
                await daemon.heartbeat_once()
                assert app.state.db.list_workers()[0]["running_count"] == 0
                assert await daemon.poll_once()
                assert pending["id"] in daemon._running
            finally:
                await drain(daemon, adapters)


async def test_recovered_external_monitor_occupies_its_executor_pool(tmp_path, settings):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            cfg = config(tmp_path, executor_concurrency={"codex": 2, "antigravity": 1, "cue": 1})
            task = app.state.engine.create_task(TaskCreate(title="external", stage_executor="cue"))
            claimed = app.state.engine.claim("mac", cfg.capabilities)
            entry = {"task_id": task["id"], "stage": "execute", "timeout_sec": 60,
                     "claim_id": claimed["session_refs"]["execute"]["claim_id"]}

            class Journal:
                def load(self):
                    return {task["id"]: entry}

            class RecoveringCue(HeldAdapter):
                journal = Journal()

                async def monitor_recovered(self, entry, **kwargs):
                    await self.release.wait()
                    return ExecutionResult(exit_code=0, skip_finalize=True)

            daemon, adapters = daemon_for(cfg, hub)
            adapters["cue"] = RecoveringCue("cue")
            assert await daemon.recover_inflight_tasks() == [task["id"]]
            try:
                await daemon.heartbeat_once()
                assert daemon.running_by_executor()["cue"] == 1
                assert app.state.db.list_workers()[0]["running_by_executor"]["cue"] == 1
                cue = app.state.engine.create_task(TaskCreate(title="cue queued", stage_executor="cue", priority="P0"))
                codex = app.state.engine.create_task(TaskCreate(title="codex"))
                assert await daemon.poll_once()
                assert codex["id"] in daemon._running
                assert app.state.db.get_task(cue["id"])["status"] == "queued"
            finally:
                await drain(daemon, adapters)
            assert daemon.running_by_executor()["cue"] == 0


def test_worker_concurrency_columns_migrate_and_survive_restart(tmp_path):
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE workers (id TEXT PRIMARY KEY, name TEXT, "
                           "capabilities_json TEXT NOT NULL DEFAULT '[]', max_concurrency INTEGER NOT NULL DEFAULT 1, "
                           "running_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'online', "
                           "last_heartbeat_at TEXT, metadata_json TEXT NOT NULL DEFAULT '{}')")
        connection.execute("INSERT INTO workers(id) VALUES ('legacy')")
    db = Database(str(path))
    try:
        assert db.list_workers()[0]["executor_concurrency"] == {}
        assert db.list_workers()[0]["running_by_executor"] == {}
        db.heartbeat("legacy", None, ["codex"], 5, [], {}, 60,
                     executor_concurrency={"codex": 5}, running_by_executor={"codex": 0})
    finally:
        db.close()
    db = Database(str(path))
    try:
        assert db.list_workers()[0]["executor_concurrency"] == {"codex": 5}
        db.heartbeat("legacy", None, ["codex"], 5, [], {}, 60)
        assert db.list_workers()[0]["executor_concurrency"] == {}
        assert db.list_workers()[0]["running_by_executor"] == {}
    finally:
        db.close()
