from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path

import httpx
import pytest

from server.main import create_app
from shared.models import TaskCreate, WorkerHeartbeatRequest
from shared.requirement_graph import canonical_json, manifest_digest
from worker.adapters.base import ExecutionResult
from worker.config import WorkerConfig
from worker.graph_attempt_journal import GraphAttemptJournal
from worker.hub_client import HubClient
from worker.main import WorkerDaemon
from worker.worktree import WorktreeManager


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=str(cwd), check=True, capture_output=True)


def _make_repo(tmp_path: Path) -> Path:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)
    repo = tmp_path / "agent-todo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "worker@test.dev")
    _git(repo, "config", "user.name", "Worker Test")
    (repo / "README.md").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-m", "initial")
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-u", "origin", "main")
    return repo


def _create_graph(engine, db, *, node_permissions: tuple[str, ...] = ("readonly", "readonly")):
    task = engine.create_task(TaskCreate(title="worker graph integration", repo="agent-todo"))
    requirement_id = f"req:{task['id']}"
    manifest = {"task_id": task["id"], "requirement_id": requirement_id}
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements(requirement_id,task_id,depth,manifest_json,manifest_sha256,"
            "status,permission_ceiling_snapshot_json,created_at) VALUES (?,?,0,?,?, 'sealed','[]',?)",
            (requirement_id, task["id"], canonical_json(manifest), manifest_digest(manifest),
             "2026-12-18T00:00:00+00:00"),
        )
        for index, permission_mode in enumerate(node_permissions, 1):
            node_id = f"node:{task['id']}:{index}"
            node_key = f"node-{index}"
            permissions = ["code.read", "task.claim", "task.submit"]
            stage = {"name": node_key, "default_executor": "codex", "required_capabilities": []}
            conn.execute(
                "INSERT INTO nodes(node_id,task_id,requirement_id,node_key,kind,execution_mode,status,"
                "can_expand,permission_mode,required_permissions_json,required_capabilities_json,"
                "session_permissions_max_json,legacy_stage_config_json) "
                "VALUES (?,?,?,?,'agent','auto','pending',0,?,?,?,?,?)",
                (node_id, task["id"], requirement_id, node_key, permission_mode,
                 canonical_json(permissions), "[]", canonical_json(permissions), canonical_json(stage)),
            )
    engine.activate_requirement_graph(
        task["id"], requirement_id,
        expected_status_revision=task["status_revision"],
        expected_plan_sha256=engine._graph_plan_sha256(task),
    )
    return task, [f"node:{task['id']}:1", f"node:{task['id']}:2"]


@pytest.mark.asyncio
async def test_worker_runs_ready_graph_siblings_concurrently_with_isolated_worktrees(
    tmp_path, settings,
):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db)
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Graph worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=2, running_task_ids=[],
            )

            class ConcurrentAdapter:
                name = "codex"
                external_execution = False

                def __init__(self):
                    self.started: list[str] = []
                    self.handles = []
                    self.both_started = asyncio.Event()

                async def run(self, current_task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                    self.started.append(current_task["_graph_execution"]["node_id"])
                    self.handles.append(handle)
                    if len(self.started) == 2:
                        self.both_started.set()
                    await asyncio.wait_for(self.both_started.wait(), timeout=3)
                    assert "Node instruction" in prompt
                    assert "submit_stage_result" in prompt
                    return ExecutionResult(exit_code=0, summary="node completed")

                async def close(self):
                    return None

            adapter = ConcurrentAdapter()
            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"], concurrency_limit=2,
                scratch_root=str(tmp_path / "scratch"),
                worktree_root=str(tmp_path / "worktrees"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": adapter},
            )
            candidates = app.state.engine.graph_authorized_candidates(task["id"], node_ids[0])
            assert candidates, {
                "worker": app.state.db.list_workers(),
                "task": app.state.db.get_task(task["id"]),
                "node": app.state.engine._decode_graph_node(app.state.db.query_one(
                    "SELECT * FROM nodes WHERE node_id=?", (node_ids[0],),
                )),
            }
            assert await daemon.poll_once()
            assert await daemon.poll_once()
            await asyncio.wait_for(adapter.both_started.wait(), timeout=3)
            await daemon.heartbeat_once()
            await asyncio.gather(*list(daemon._running.values()))

            assert set(adapter.started) == set(node_ids)
            assert len({str(handle.workdir) for handle in adapter.handles}) == 2
            assert len({str(handle.output_dir) for handle in adapter.handles}) == 2
            assert not daemon.graph_journal.load()
            with app.state.db.read_snapshot():
                statuses = app.state.db._conn.execute(
                    "SELECT node_id,status FROM nodes WHERE task_id=? ORDER BY node_id",
                    (task["id"],),
                ).fetchall()
                result_count = app.state.db._conn.execute(
                    "SELECT COUNT(*) FROM result_summaries WHERE task_id=?", (task["id"],),
                ).fetchone()[0]
            assert {row["node_id"] for row in statuses if row["status"] == "succeeded"} == set(node_ids)
            assert result_count == 2


@pytest.mark.asyncio
async def test_restart_recovery_settles_attempt_and_late_result_cannot_replace_new_attempt(
    tmp_path, settings,
):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db, node_permissions=("readonly",))
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Restart worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=2, running_task_ids=[],
            )
            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"],
                scratch_root=str(tmp_path / "restart-scratch"),
                worktree_root=str(tmp_path / "restart-worktrees"),
            )
            journal = GraphAttemptJournal(config.scratch_root, config.worker_id)
            first = await hub.claim_requirement_graph_node(
                config.worker_id, available_executors=["codex"],
            )
            assert first is not None
            journal.put(first["attempt_id"], {
                "task_id": task["id"], "node_id": node_ids[0],
                "fence": first["fence"], "session_ref": {},
            })
            daemon = WorkerDaemon(
                config, hub, WorktreeManager({}, config.worktree_root, config.scratch_root), {},
            )

            assert await daemon.recover_graph_attempts() == [first["attempt_id"]]
            row = app.state.db.query_one(
                "SELECT outcome FROM attempt_history WHERE attempt_id=?", (first["attempt_id"],),
            )
            assert row["outcome"] == "failed"
            assert not journal.load()

            second = await hub.claim_requirement_graph_node(
                config.worker_id, available_executors=["codex"],
            )
            assert second is not None and second["attempt_id"] != first["attempt_id"]
            with pytest.raises(httpx.HTTPStatusError):
                await hub.report_requirement_graph_node_result(
                    task["id"], node_ids[0], worker_id=config.worker_id,
                    attempt_id=first["attempt_id"], fence=first["fence"],
                    exit_code=0, summary="late result must be fenced",
                )
            # The old finalize endpoint only acknowledges durable state and cannot
            # change the newer attempt's running Node.
            old_ack = await hub.finalize_requirement_graph_node(
                task["id"], node_ids[0], worker_id=config.worker_id,
                attempt_id=first["attempt_id"], fence=first["fence"],
            )
            assert old_ack["ok"] is True
            current = await hub.get_requirement_graph_attempt_state(
                task["id"], node_ids[0], worker_id=config.worker_id,
                attempt_id=second["attempt_id"], fence=second["fence"],
            )
            assert current["outcome"] == "running"
            await hub.report_requirement_graph_node_result(
                task["id"], node_ids[0], worker_id=config.worker_id,
                attempt_id=second["attempt_id"], fence=second["fence"],
                exit_code=1, summary="test complete",
            )
            assert (await hub.finalize_requirement_graph_node(
                task["id"], node_ids[0], worker_id=config.worker_id,
                attempt_id=second["attempt_id"], fence=second["fence"],
            ))["ok"] is True


@pytest.mark.asyncio
async def test_worker_fails_closed_when_required_node_verdict_is_missing(tmp_path, settings):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db, node_permissions=("readonly",))
            with app.state.db.transaction() as conn:
                conn.execute("UPDATE nodes SET require_verdict=1 WHERE node_id=?", (node_ids[0],))
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Verdict worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )

            class MissingVerdictAdapter:
                name = "codex"
                external_execution = False

                async def run(self, current_task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                    return ExecutionResult(exit_code=0, summary="finished without a verdict")

                async def close(self):
                    return None

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"],
                scratch_root=str(tmp_path / "verdict-scratch"),
                worktree_root=str(tmp_path / "verdict-worktrees"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": MissingVerdictAdapter()},
            )

            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))
            attempt = app.state.db.query_one(
                "SELECT outcome FROM attempt_history WHERE node_id=?", (node_ids[0],),
            )
            node = app.state.db.query_one("SELECT status FROM nodes WHERE node_id=?", (node_ids[0],))
            assert attempt["outcome"] == "failed"
            assert node["status"] == "ready"
