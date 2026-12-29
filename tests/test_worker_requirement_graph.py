from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from server.main import create_app
from shared.agent_plugin import SKILLS, VERSION, codex_settings
from shared.models import TaskCreate, WorkerHeartbeatRequest
from shared.requirement_graph import Requirement, canonical_json, graph_attempt_branch, manifest_digest
from worker.adapters.base import ExecutionResult
from worker.adapters.cue_webhook import CueWebhookAdapter
from worker.config import WorkerConfig
from worker.graph_attempt_journal import GraphAttemptJournal
from worker.hub_client import HubClient
from worker.main import WorkerDaemon, _graph_server_ops_allowed, build_adapters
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


def _create_dependent_write_graph(engine, db, *, max_retries: int = 2):
    task = engine.create_task(TaskCreate(
        title="worker graph delivery integration", repo="agent-todo", max_retries=max_retries,
    ))
    requirement_id = f"req:{task['id']}"
    manifest = {"task_id": task["id"], "requirement_id": requirement_id}
    writer_id = f"node:{task['id']}:writer"
    verifier_id = f"node:{task['id']}:verifier"
    write_permissions = ["code.read", "code.write", "task.claim", "task.submit"]
    readonly_permissions = ["code.read", "task.claim", "task.submit"]
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements(requirement_id,task_id,depth,manifest_json,manifest_sha256,"
            "status,permission_ceiling_snapshot_json,created_at) VALUES (?,?,0,?,?, 'sealed','[]',?)",
            (requirement_id, task["id"], canonical_json(manifest), manifest_digest(manifest),
             "2026-12-18T00:00:00+00:00"),
        )
        conn.execute(
            "INSERT INTO nodes(node_id,task_id,requirement_id,node_key,kind,execution_mode,status,"
            "can_expand,permission_mode,required_permissions_json,required_capabilities_json,"
            "session_permissions_max_json,legacy_stage_config_json) "
            "VALUES (?,?,?,?,'agent','auto','pending',0,?,?,?,?,?)",
            (writer_id, task["id"], requirement_id, "writer", "workspace-write",
             canonical_json(write_permissions), "[]", canonical_json(write_permissions),
             canonical_json({"name": "writer", "default_executor": "codex", "required_capabilities": []})),
        )
        conn.execute(
            "INSERT INTO nodes(node_id,task_id,requirement_id,node_key,kind,execution_mode,status,"
            "can_expand,permission_mode,required_permissions_json,required_capabilities_json,"
            "session_permissions_max_json,legacy_stage_config_json) "
            "VALUES (?,?,?,?,'agent','auto','pending',0,?,?,?,?,?)",
            (verifier_id, task["id"], requirement_id, "verifier", "readonly",
             canonical_json(readonly_permissions), "[]", canonical_json(readonly_permissions),
             canonical_json({"name": "verifier", "default_executor": "codex", "required_capabilities": []})),
        )
        conn.execute(
            "INSERT INTO node_dependencies(requirement_id,node_id,depends_on_node_id,created_at) "
            "VALUES (?,?,?,?)",
            (requirement_id, verifier_id, writer_id, "2026-12-18T00:00:00+00:00"),
        )
    engine.activate_requirement_graph(
        task["id"], requirement_id,
        expected_status_revision=task["status_revision"],
        expected_plan_sha256=engine._graph_plan_sha256(task),
    )
    return task, writer_id, verifier_id


@pytest.mark.asyncio
async def test_rerouted_graph_model_reaches_codex_adapter_command(tmp_path, settings):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    codex_bin = tmp_path / "bin" / "codex"
    codex_bin.parent.mkdir()
    argv_path = tmp_path / "codex-argv.json"
    codex_bin.write_text(f"""#!{sys.executable}
import json, sys
from pathlib import Path
args = sys.argv[1:]
Path({str(argv_path)!r}).write_text(json.dumps(args), encoding="utf-8")
Path(args[args.index("-o") + 1]).write_text("node completed", encoding="utf-8")
print(json.dumps({{"type": "thread.started", "thread_id": "rerouted-thread"}}))
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "node completed"}}}}))
""", encoding="utf-8")
    codex_bin.chmod(0o755)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, writer_id, _verifier_id = _create_dependent_write_graph(
                app.state.engine, app.state.db, max_retries=0,
            )
            with app.state.db.transaction() as conn:
                config = json.loads(conn.execute(
                    "SELECT legacy_stage_config_json FROM nodes WHERE node_id=?", (writer_id,),
                ).fetchone()["legacy_stage_config_json"])
                config["model"] = "previous-model"
                conn.execute(
                    "UPDATE nodes SET legacy_stage_config_json=? WHERE node_id=?",
                    (canonical_json(config), writer_id),
                )
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Osaka Codex",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )
            failed = app.state.engine.claim_requirement_graph_node(
                task["id"], writer_id, "osaka-a1-01", executor="codex",
            )
            assert failed["model"] == "previous-model"
            app.state.engine.finish_requirement_graph_node(
                task["id"], writer_id, failed["attempt_id"], failed["fence"],
                "osaka-a1-01", "simulated provider failure", outcome="failed",
            )
            app.state.engine.reroute_requirement_graph_node(
                task["id"], writer_id, "gpt-6.3-astra", "Route the retry to Astra.", actor="muse",
            )
            app.state.engine.request_rework(
                task["id"], "Retry after the requested model change.", actor="muse", node_id=writer_id,
            )

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"], concurrency_limit=1,
                codex_bin=str(codex_bin), worktree_root=str(tmp_path / "worktrees"),
                scratch_root=str(tmp_path / "scratch"), repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                build_adapters(config),
            )
            await daemon.heartbeat_once()
            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))

            argv = json.loads(argv_path.read_text(encoding="utf-8"))
            model_indices = [index for index, arg in enumerate(argv) if arg == "-m"]
            assert len(model_indices) == 1
            assert argv[model_indices[0] + 1] == "gpt-6.3-astra"
            assert "previous-model" not in argv
            latest = app.state.db.query_one(
                "SELECT outcome,session_ref_json FROM attempt_history WHERE node_id=? "
                "ORDER BY ordinal DESC LIMIT 1", (writer_id,),
            )
            assert latest["outcome"] == "completed"
            assert json.loads(latest["session_ref_json"])["model"] == "gpt-6.3-astra"

            history = app.state.db.query_all(
                "SELECT outcome,session_ref_json FROM attempt_history WHERE node_id=? ORDER BY ordinal",
                (writer_id,),
            )
            assert history[0]["outcome"] == "failed"
            assert json.loads(history[0]["session_ref_json"])["model"] == "previous-model"


async def test_default_graph_runs_isolated_deployment_probes(tmp_path, settings, monkeypatch):
    """One worker runs ops and ordinary writers separately, and refuses read-only exec."""
    monkeypatch.setenv("HOME", str(tmp_path))
    repo = _make_repo(tmp_path)
    tools = tmp_path / "bin"
    tools.mkdir()
    # These commands must never reach a Docker daemon or a network endpoint.
    for name in ("docker", "getent", "curl"):
        tool = tools / name
        tool.write_text('#!/bin/sh\necho "${0##*/} $*"\n')
        tool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tools}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret-sentinel")
    record = tmp_path / "probes.json"
    launches = tmp_path / "launches"
    codex = tools / "codex"
    codex.write_text(f"""#!{sys.executable}
import json, os, shutil, subprocess, sys
from pathlib import Path

args = sys.argv[1:]
mode = args[args.index("-s") + 1]
with Path({str(launches)!r}).open("a") as log:
    print(mode, file=log)
if mode == "workspace-write":
    assert 'approval_policy="never"' in args
    assert "sandbox_workspace_write.network_access=false" in args
    assert "No host operations" in args[-1]
    Path(args[args.index("-o") + 1]).write_text("Work completed.\\nAgentTodo acceptance: satisfied")
    sys.exit(0)
assert mode == "danger-full-access"
assert "configured origin" in args[-1]
assert 'approval_policy="on-request"' in args and 'approvals_reviewer="auto_review"' in args
assert "AWS_SECRET_ACCESS_KEY" not in os.environ
assert os.environ["AGENT_TODO_MCP_TOKEN"] not in " ".join(args)
assert Path.cwd() == Path(args[args.index("-C") + 1])
results = []
for cmd in (["docker", "compose", "ps"], ["getent", "hosts", "deploy.test"],
            ["curl", "-fsS", "https://deploy.test/health"]):
    assert Path(shutil.which(cmd[0])).parent == Path(__file__).parent
    results.append(subprocess.check_output(cmd, text=True).strip())
subprocess.run(["git", "-c", "protocol.allow=never", "-c", "protocol.file.allow=always",
                "fetch", "origin", "main"], check=True)
results.append(subprocess.check_output(["git", "rev-parse", "FETCH_HEAD"], text=True).strip())
Path({str(record)!r}).write_text(json.dumps(results))
Path(args[args.index("-o") + 1]).write_text("Probes completed.\\nAgentTodo acceptance: satisfied")
""")
    codex.chmod(0o755)

    settings.requirement_graph_default_routing_enabled = True
    app = create_app(settings)
    config = WorkerConfig(
        worker_id="osaka-a1-01", hub_url="http://hub.test", worker_token=settings.worker_token,
        agent_mcp_token=settings.agent_mcp_token, capabilities=["codex", "linux", "server-ops"],
        codex_bin=str(codex), worktree_root=str(tmp_path / "worktrees"),
        scratch_root=str(tmp_path / "scratch"), repos={"agent-todo": str(repo)},
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=config.hub_url) as client:
            hub = HubClient(config.hub_url, config.worker_token, client=client)
            daemon = WorkerDaemon(
                config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                build_adapters(config),
            )
            task = app.state.engine.create_task(TaskCreate(
                title="Deployment probes", repo="agent-todo", workflow_type="simple",
                required_capabilities=["server-ops"], acceptance_criteria="Report probe results.",
            ))
            await daemon.heartbeat_once()
            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))
            state = app.state.engine.get_requirement_graph_state(task["id"])
            assert state["root_status"] == "needs_review", state
            assert state["task_status"] == "in_review"
            assert app.state.db.get_task(task["id"])["result_summary"].startswith(
                "Node execute (blocked)"
            )
            assert "structured evidence attachment" in app.state.db.get_task(task["id"])["blocking_question"]
            assert state["graph"]["nodes"][0]["permission_mode"] == "workspace-write"
            assert "server-ops" in state["graph"]["nodes"][0]["required_capabilities"]
            assert not daemon.graph_journal.load()
            attempt = app.state.db.query_one(
                "SELECT session_ref_json FROM attempt_history WHERE task_id=?", (task["id"],),
            )
            session = json.loads(attempt["session_ref_json"])
            assert session["fence"] == 1
            delivery = session["execution_session_ref"]
            assert delivery["published_branch"].startswith(f"agent/{task['id']}/nodes/")
            assert subprocess.check_output(
                ["git", "rev-parse", delivery["published_branch"]], cwd=tmp_path / "origin.git",
                text=True,
            ).strip() == delivery["commit_sha"]

            ordinary = app.state.engine.create_task(TaskCreate(
                title="Ordinary writer", repo="agent-todo", workflow_type="simple",
            ))
            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))
            ordinary_state = app.state.engine.get_requirement_graph_state(ordinary["id"])
            assert ordinary_state["root_status"] == "awaiting_acceptance"
            assert ordinary_state["task_status"] == "in_review"

            # A read-only claim on the same privileged worker must never start the CLI.
            # Keep the T-658 worker fail-closed assertion as an explicit batch
            # graph case. Default readonly research now remains on legacy dispatch.
            readonly = app.state.engine.create_task(TaskCreate(
                title="Read-only probes", repo="agent-todo", workflow_type="research",
                stage_executor="codex", model="gpt-6.3-astra", max_retries=0, draft=True,
            ))
            settings.requirement_graph_batch_enabled = True
            settings.requirement_graph_batch_rollout_id = "explicit-readonly-fail-closed"
            settings.requirement_graph_batch_task_ids = readonly["id"]
            app.state.engine.create_requirement_graph_draft(readonly["id"])
            app.state.engine.approve_proposal(readonly["id"])
            explicit_state = app.state.engine.seal_requirement_graph(readonly["id"], 0)
            assert explicit_state["active"] is True
            assert app.state.db.requirement_graph_batch_rollout_id_for_task(readonly["id"])
            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))
            failure = app.state.db.query_one(
                "SELECT outcome,summary FROM result_summaries WHERE task_id=?", (readonly["id"],),
            )
            assert failure["outcome"] == "failed"
            assert "cannot verify filesystem isolation" in failure["summary"]
            assert not daemon.graph_journal.load()
            assert launches.read_text().splitlines() == ["danger-full-access", "workspace-write"]
            assert (repo / "README.md").read_text() == "base\n"
    assert json.loads(record.read_text()) == [
        "docker compose ps", "getent hosts deploy.test", "curl -fsS https://deploy.test/health",
        subprocess.check_output(["git", "rev-parse", "main"], cwd=repo, text=True).strip(),
    ]


def test_graph_host_access_uses_the_claimed_node_and_worker(settings):
    config = WorkerConfig(
        worker_id="osaka-a1-01", hub_url="http://hub.test", worker_token=settings.worker_token,
        agent_mcp_token=settings.agent_mcp_token, capabilities=["codex", "server-ops"],
    )
    node = {
        "task_id": "T-1", "node_id": "node:T-1:1", "permission_mode": "workspace-write",
        "required_capabilities": ["server-ops"],
    }
    claim = {
        "task_id": "T-1", "task": {"id": "T-1", "repo": "app", "required_capabilities": ["server-ops"]},
        "node_id": node["node_id"], "node": node, "permission_mode": "workspace-write",
        "worker_id": config.worker_id, "capabilities": ["codex", "server-ops"],
    }
    assert _graph_server_ops_allowed(claim, config)
    for caps in ([], ["codex"], "not-server-ops", None):
        assert not _graph_server_ops_allowed({**claim, "node": {**node, "required_capabilities": caps}}, config)
        assert not _graph_server_ops_allowed({**claim, "capabilities": caps}, config)
    assert not _graph_server_ops_allowed(
        {**claim, "permission_mode": "readonly", "node": {**node, "permission_mode": "readonly"}},
        config,
    )
    assert not _graph_server_ops_allowed(claim, config.model_copy(update={"capabilities": ["codex"]}))
    for override in (
        {"worker_id": "other"}, {"task_id": "T-2"}, {"node_id": "other"},
        {"permission_mode": "readonly"},
    ):
        with pytest.raises(PermissionError, match="graph claim does not match"):
            _graph_server_ops_allowed({**claim, **override}, config)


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
                    assert "Worker ID osaka-a1-01" in prompt
                    graph_attempt = current_task["_graph_execution"]
                    assert (
                        f"Attempt {graph_attempt['attempt_id']} | Fence {graph_attempt['fence']}"
                        in prompt
                    )
                    assert "same task_id, node_id" in prompt
                    assert "omitting worker_id" in prompt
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
async def test_worker_graph_downstream_checkout_inherits_predecessor_delivery(
    tmp_path, settings,
):
    """A downstream graph Node must inspect the published predecessor commit."""
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, writer_id, verifier_id = _create_dependent_write_graph(
                app.state.engine, app.state.db,
            )
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Graph delivery worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )

            class SequentialAdapter:
                name = "codex"
                external_execution = False

                def __init__(self):
                    self.calls: list[tuple[str, Path, dict, str]] = []

                async def run(self, current_task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                    node_id = current_task["_graph_execution"]["node_id"]
                    self.calls.append((
                        node_id, handle.workdir, current_task["_graph_execution"], prompt,
                    ))
                    if node_id == writer_id:
                        (handle.workdir / "from-developer.txt").write_text(
                            "published by writer\n", encoding="utf-8",
                        )
                    else:
                        assert node_id == verifier_id
                        assert current_task["_graph_execution"]["upstream_artifacts"]
                        current_delivery = current_task["_graph_execution"]["current_delivery"]
                        assert current_delivery["commit_sha"] == (
                            current_task["_graph_execution"]["upstream_artifacts"][0]["commit_sha"]
                        )
                        assert f"Checkout commit {current_delivery['commit_sha']}" in prompt
                        assert "This structured binding alone selects the checkout" in prompt
                        assert (handle.workdir / "from-developer.txt").read_text(encoding="utf-8") == (
                            "published by writer\n"
                        )
                    return ExecutionResult(exit_code=0, summary=f"{node_id} complete")

                async def close(self):
                    return None

            adapter = SequentialAdapter()
            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"], concurrency_limit=1,
                scratch_root=str(tmp_path / "scratch"),
                worktree_root=str(tmp_path / "worktrees"),
                drain_marker_path=str(tmp_path / "worker.drain"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": adapter},
            )
            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))
            writer_state = app.state.db.query_one(
                "SELECT status FROM nodes WHERE node_id=?", (writer_id,),
            )
            assert writer_state["status"] == "succeeded"

            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))
            verifier_state = app.state.db.query_one(
                "SELECT status FROM nodes WHERE node_id=?", (verifier_id,),
            )
            assert verifier_state["status"] == "succeeded"
            assert [item[0] for item in adapter.calls] == [writer_id, verifier_id]
            delivery = json.loads(app.state.db.query_one(
                "SELECT session_ref_json FROM attempt_history WHERE node_id=?",
                (writer_id,),
            )["session_ref_json"])["execution_session_ref"]
            assert delivery["commit_sha"]
            assert adapter.calls[1][2]["current_delivery"]["commit_sha"] == delivery["commit_sha"]
            assert delivery["published_branch"].startswith(f"agent/{task['id']}/nodes/")
            assert subprocess.check_output(
                ["git", "rev-parse", delivery["published_branch"]],
                cwd=tmp_path / "origin.git", text=True,
            ).strip() == delivery["commit_sha"]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["clean", "dirty", "committed"])
async def test_worker_non_code_nodes_never_publish_and_block_checkout_changes(tmp_path, settings, change):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            engine = app.state.engine
            task = engine.create_task(TaskCreate(title="Non-code graph output", repo="agent-todo"))
            rid = f"req:{task['id']}"
            manifest = {"task_id": task["id"]}
            root = Requirement(
                requirement_id=rid, task_id=task["id"], depth=0, status="sealed",
                manifest=manifest, manifest_sha256=manifest_digest(manifest), created_at="2026-12-23T00:00:00Z",
            )
            nodes, edges = engine._compile_requirement_node_specs(task["id"], rid, [{
                "node_key": "report", "permission_mode": "workspace-write", "code_input": "task_base",
                "code_output": "none", "required_capabilities": ["server-ops"],
                "required_permissions": ["code.read", "code.write", "task.claim", "task.submit"],
            }])
            with engine.db.transaction() as conn:
                engine._insert_graph_requirement_locked(conn, root)
                engine._insert_graph_node_locked(conn, nodes[0])
                engine._insert_graph_dependencies_locked(conn, edges)
            engine.activate_requirement_graph(
                task["id"], rid, expected_status_revision=task["status_revision"],
                expected_plan_sha256=engine._graph_plan_sha256(task),
            )
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Non-code output worker",
                capabilities=["codex", "linux", "server-ops"], max_concurrency=1, running_task_ids=[],
            )

            class ReportAdapter:
                name = "codex"
                external_execution = False

                async def run(self, current_task, handle, prompt, **kwargs):
                    assert "This Node produces no repository code" in prompt
                    (handle.output_dir / "report.md").write_text("Report evidence.\n")
                    if change != "clean":
                        (handle.workdir / "changed-code.txt").write_text("forbidden repository change\n")
                    if change == "committed":
                        _git(handle.workdir, "add", "changed-code.txt")
                        _git(handle.workdir, "commit", "-m", "Local code must not be published")
                    return ExecutionResult(
                        exit_code=0, summary="Report complete.",
                        session_ref={"no_code_changes_verified": True, "published_branch": "forged",
                                     "commit_sha": "f" * 40},
                    )

                async def close(self):
                    return None

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test", worker_token=settings.worker_token,
                agent_mcp_token=settings.agent_mcp_token, capabilities=["codex", "linux", "server-ops"],
                concurrency_limit=1, scratch_root=str(tmp_path / "scratch"),
                worktree_root=str(tmp_path / "worktrees"), drain_marker_path=str(tmp_path / "worker.drain"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": ReportAdapter()},
            )
            assert await daemon.poll_once()
            await asyncio.wait_for(asyncio.gather(*list(daemon._running.values())), timeout=15)
            state = engine.get_requirement_graph_state(task["id"])
            attempt, = state["graph"]["attempt_history"]
            execution = attempt["session_ref"]["execution_session_ref"]
            assert "published_branch" not in execution and "commit_sha" not in execution
            branch = graph_attempt_branch(task["id"], nodes[0].node_id, attempt["attempt_id"])
            assert subprocess.check_output(
                ["git", "ls-remote", "origin", f"refs/heads/{branch}"], cwd=repo, text=True,
            ).strip() == ""
            assert state["graph"]["deliverables"] == []
            if change == "clean":
                assert state["graph"]["nodes"][0]["status"] == "succeeded"
                assert execution["no_code_changes_verified"] is True
            else:
                assert state["task_status"] == "blocked" and attempt["outcome"] == "blocked"
                assert execution["code_input_error"] is True
                assert "no_code_changes_verified" not in execution
                assert "checkout contract failed" in engine._get(task["id"])["blocking_question"]
                assert not await daemon.poll_once()
                assert len(engine.get_requirement_graph_state(task["id"])["graph"]["attempt_history"]) == 1


@pytest.mark.asyncio
async def test_worker_retries_graph_result_while_renewing_lease(
    tmp_path, settings, monkeypatch,
):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db, node_permissions=("readonly",))
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Graph worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )

            class ImmediateAdapter:
                name = "codex"
                external_execution = False

                async def run(self, current_task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                    return ExecutionResult(
                        exit_code=0,
                        summary="research node completed",
                        session_ref={"executor": "codex", "thread_id": "codex-thread-602"},
                    )

                async def close(self):
                    return None

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"],
                scratch_root=str(tmp_path / "retry-scratch"),
                worktree_root=str(tmp_path / "retry-worktrees"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": ImmediateAdapter()},
            )
            monkeypatch.setattr(
                "worker.main.GRAPH_RESULT_RETRY_DELAYS", (0.0,), raising=False,
            )

            result_started = asyncio.Event()
            release_first_result = asyncio.Event()
            result_calls = 0
            graph_renewals = 0
            renewals_at_result_start = 0
            original_report = hub.report_requirement_graph_node_result
            original_renew = hub.heartbeat_requirement_graph_node

            async def fail_first_result(*args, **kwargs):
                nonlocal result_calls, renewals_at_result_start
                result_calls += 1
                if result_calls == 1:
                    renewals_at_result_start = graph_renewals
                    result_started.set()
                    await release_first_result.wait()
                    request = httpx.Request("POST", "http://hub.test/graph-result")
                    response = httpx.Response(500, request=request)
                    raise httpx.HTTPStatusError(
                        "synthetic Hub 500", request=request, response=response,
                    )
                return await original_report(*args, **kwargs)

            async def count_renewal(*args, **kwargs):
                nonlocal graph_renewals
                graph_renewals += 1
                return await original_renew(*args, **kwargs)

            monkeypatch.setattr(hub, "report_requirement_graph_node_result", fail_first_result)
            monkeypatch.setattr(hub, "heartbeat_requirement_graph_node", count_renewal)

            assert await daemon.poll_once()
            await asyncio.wait_for(result_started.wait(), timeout=3)
            try:
                await daemon.heartbeat_once()
                renewals_during_result_retry = graph_renewals - renewals_at_result_start
            finally:
                release_first_result.set()
            await asyncio.gather(*list(daemon._running.values()))

            assert renewals_during_result_retry == 1
            assert result_calls == 2
            assert not daemon.graph_journal.load()
            attempt = app.state.db.query_one(
                "SELECT outcome FROM attempt_history WHERE node_id=?", (node_ids[0],),
            )
            assert attempt["outcome"] == "completed"


@pytest.mark.asyncio
async def test_worker_does_not_cancel_graph_result_ack_when_lease_ends_after_commit(
    tmp_path, settings, monkeypatch,
):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db, node_permissions=("readonly",))
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Graph worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )

            class ImmediateAdapter:
                name = "codex"
                external_execution = False

                async def run(self, current_task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                    return ExecutionResult(
                        exit_code=0, summary="research node completed",
                        session_ref={"executor": "codex", "thread_id": "codex-thread-602-race"},
                    )

                async def close(self):
                    return None

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"],
                scratch_root=str(tmp_path / "race-scratch"),
                worktree_root=str(tmp_path / "race-worktrees"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": ImmediateAdapter()},
            )
            monkeypatch.setattr("worker.main.GRAPH_RESULT_RETRY_DELAYS", (0.0,), raising=False)

            first_result_started = asyncio.Event()
            release_first_result = asyncio.Event()
            result_committed = asyncio.Event()
            release_success_response = asyncio.Event()
            result_calls = 0
            original_report = hub.report_requirement_graph_node_result

            async def delay_result_ack(*args, **kwargs):
                nonlocal result_calls
                result_calls += 1
                if result_calls == 1:
                    first_result_started.set()
                    await release_first_result.wait()
                    request = httpx.Request("POST", "http://hub.test/graph-result")
                    response = httpx.Response(500, request=request)
                    raise httpx.HTTPStatusError(
                        "synthetic Hub 500", request=request, response=response,
                    )
                saved = await original_report(*args, **kwargs)
                result_committed.set()
                await release_success_response.wait()
                return saved

            monkeypatch.setattr(hub, "report_requirement_graph_node_result", delay_result_ack)

            assert await daemon.poll_once()
            await asyncio.wait_for(first_result_started.wait(), timeout=3)
            await daemon.heartbeat_once()  # Renewal succeeds during the retry window.
            release_first_result.set()
            await asyncio.wait_for(result_committed.wait(), timeout=3)

            # The Hub has committed the result, so this in-flight renewal now
            # receives a stale-attempt response while the worker awaits its ack.
            await daemon.heartbeat_once()
            release_success_response.set()
            await asyncio.gather(*list(daemon._running.values()))

            assert result_calls == 2
            assert app.state.db.query_one(
                "SELECT outcome FROM attempt_history WHERE node_id=?", (node_ids[0],),
            )["outcome"] == "completed"
            assert not daemon.graph_journal.load()
            assert not daemon._graph_claims


@pytest.mark.asyncio
async def test_worker_retains_and_renews_graph_attempt_after_result_retries_exhaust(
    tmp_path, settings, monkeypatch, caplog,
):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db, node_permissions=("readonly",))
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Graph worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )

            class ImmediateAdapter:
                name = "codex"
                external_execution = False

                async def run(self, current_task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                    return ExecutionResult(
                        exit_code=0, summary="research node completed",
                        session_ref={"executor": "codex", "thread_id": "codex-thread-602-pending"},
                    )

                async def close(self):
                    return None

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"],
                scratch_root=str(tmp_path / "pending-scratch"),
                worktree_root=str(tmp_path / "pending-worktrees"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": ImmediateAdapter()},
            )
            monkeypatch.setattr("worker.main.GRAPH_RESULT_RETRY_DELAYS", (0.0,), raising=False)
            caplog.set_level("ERROR", logger="agent_todo.worker")
            result_calls = 0
            original_report = hub.report_requirement_graph_node_result

            async def fail_result(*args, **kwargs):
                nonlocal result_calls
                result_calls += 1
                request = httpx.Request("POST", "http://hub.test/graph-result")
                response = httpx.Response(500, request=request)
                raise httpx.HTTPStatusError("synthetic Hub 500", request=request, response=response)

            monkeypatch.setattr(hub, "report_requirement_graph_node_result", fail_result)
            assert await daemon.poll_once()
            await asyncio.gather(*list(daemon._running.values()))

            assert result_calls == 2
            assert len(daemon.graph_journal.load()) == 1
            execution_id = f"graph:{next(iter(daemon.graph_journal.load()))}"
            assert execution_id in daemon._graph_claims
            assert execution_id not in daemon._running
            assert "graph result submission exhausted" in caplog.text
            assert "graph result remains uncommitted" in caplog.text

            renewals = 0
            original_renew = hub.heartbeat_requirement_graph_node

            async def count_renewal(*args, **kwargs):
                nonlocal renewals
                renewals += 1
                return await original_renew(*args, **kwargs)

            monkeypatch.setattr(hub, "heartbeat_requirement_graph_node", count_renewal)
            await daemon.heartbeat_once()
            assert renewals == 1
            assert execution_id in daemon._graph_claims

            monkeypatch.setattr(hub, "report_requirement_graph_node_result", original_report)
            assert not await daemon.poll_once()  # Recovery commits the saved result first.
            assert not daemon.graph_journal.load()
            assert not daemon._graph_claims
            assert app.state.db.query_one(
                "SELECT outcome FROM attempt_history WHERE node_id=?", (node_ids[0],),
            )["outcome"] == "completed"


@pytest.mark.asyncio
async def test_worker_drain_replays_pending_graph_result_without_claiming_more_work(
    tmp_path, settings, monkeypatch,
):
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            task, node_ids = _create_graph(app.state.engine, app.state.db)
            legacy_task = app.state.engine.create_task(TaskCreate(
                title="legacy task must stay queued during drain",
                stage_executor="codex",
            ))
            await hub.heartbeat(
                worker_id="osaka-a1-01", name="Graph drain worker",
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, running_task_ids=[],
            )

            class ImmediateAdapter:
                name = "codex"
                external_execution = False

                async def run(
                    self, current_task, handle, prompt, *, is_resume, session_ref,
                    on_progress=None,
                ):
                    return ExecutionResult(
                        exit_code=0,
                        summary=(
                            "research node completed\nEvidence: synthetic result.\n"
                            "AgentTodo acceptance: satisfied"
                        ),
                        session_ref={"executor": "codex", "thread_id": "drain-pending-result"},
                    )

                async def close(self):
                    return None

            marker = tmp_path / "worker.drain"
            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"],
                max_concurrency=1, poll_interval_sec=0.15, heartbeat_interval_sec=0.05,
                drain_marker_path=str(marker),
                scratch_root=str(tmp_path / "drain-scratch"),
                worktree_root=str(tmp_path / "drain-worktrees"),
                repos={"agent-todo": str(repo)},
            )
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": ImmediateAdapter()},
            )
            monkeypatch.setattr("worker.main.GRAPH_RESULT_RETRY_DELAYS", (0.0,), raising=False)
            original_report = hub.report_requirement_graph_node_result
            report_calls = 0
            exhausted_recovery = asyncio.Event()
            release_final_failure = asyncio.Event()

            async def fail_first_six_results(*args, **kwargs):
                nonlocal report_calls
                report_calls += 1
                if report_calls <= 6:
                    if report_calls == 6:
                        exhausted_recovery.set()
                        await release_final_failure.wait()
                    request = httpx.Request("POST", "http://hub.test/graph-result")
                    response = httpx.Response(500, request=request)
                    raise httpx.HTTPStatusError(
                        "synthetic Hub 500", request=request, response=response,
                    )
                return await original_report(*args, **kwargs)

            monkeypatch.setattr(
                hub, "report_requirement_graph_node_result", fail_first_six_results,
            )
            assert await daemon.poll_once()
            await asyncio.wait_for(asyncio.gather(*list(daemon._running.values())), 2)
            assert report_calls == 2
            assert len(daemon.graph_journal.load()) == 1
            pending_attempt_id = next(iter(daemon.graph_journal.load()))
            execution_id = f"graph:{pending_attempt_id}"
            assert execution_id in daemon._graph_claims

            original_graph_claim = hub.claim_requirement_graph_node
            original_legacy_claim = hub.claim
            graph_claim_calls = 0
            legacy_claim_calls = 0

            async def count_graph_claims(*args, **kwargs):
                nonlocal graph_claim_calls
                graph_claim_calls += 1
                return await original_graph_claim(*args, **kwargs)

            async def count_legacy_claims(*args, **kwargs):
                nonlocal legacy_claim_calls
                legacy_claim_calls += 1
                return await original_legacy_claim(*args, **kwargs)

            monkeypatch.setattr(hub, "claim_requirement_graph_node", count_graph_claims)
            monkeypatch.setattr(hub, "claim", count_legacy_claims)
            marker.touch()
            stop_event = asyncio.Event()
            saved_claim = daemon._graph_claims[execution_id]
            runner = asyncio.create_task(daemon._poll_loop(stop_event))
            try:
                await asyncio.wait_for(exhausted_recovery.wait(), 2)
                assert report_calls == 6
                assert not stop_event.is_set()
                assert len(daemon.graph_journal.load()) == 1
                assert execution_id in daemon._graph_claims
                assert app.state.db.list_workers()[0]["draining"] is True
                assert app.state.engine.claim_next_requirement_graph_node(
                    config.worker_id, available_executors=["codex"],
                ) is None
                release_final_failure.set()
                await asyncio.sleep(0.02)
                assert report_calls == 6  # The next bounded recovery cycle waits for polling.
                assert not stop_event.is_set()
                assert len(daemon.graph_journal.load()) == 1
                assert execution_id in daemon._graph_claims

                await asyncio.wait_for(runner, 3)
                assert stop_event.is_set()
                assert not marker.exists()
                assert report_calls == 7
                assert graph_claim_calls == 0
                assert legacy_claim_calls == 0
                assert not daemon.graph_journal.load()
                assert not daemon._graph_claims
                assert app.state.db.query_one(
                    "SELECT outcome FROM attempt_history WHERE attempt_id=?", (pending_attempt_id,),
                )["outcome"] == "completed"
                assert app.state.db.query_one(
                    "SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (node_ids[1],),
                )["n"] == 0
                assert app.state.db.get_task(legacy_task["id"])["status"] == "queued"
                assert app.state.db.get_task(task["id"])["status"] == "running"
            finally:
                release_final_failure.set()
                if not runner.done():
                    stop_event.set()
                    await asyncio.wait_for(runner, 3)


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


def _create_code_handoff_chain(engine, db, *, parent_only=False):
    task = engine.create_task(TaskCreate(title="immutable handoff", repo="agent-todo"))
    tid = task["id"]
    root = f"req:{tid}"
    read = ["code.read", "task.claim", "task.submit"]
    write = [*read, "code.write"]
    specs = [
        {"node_key": "dev", "permission_mode": "workspace-write", "required_permissions": write,
         "workspace_policy": "isolated_checkout", "code_input": "task_base"},
        {"node_key": "test", "depends_on": ["dev"], "required_permissions": read,
         "workspace_policy": "isolated_checkout", "code_input": "inherit"},
        {"node_key": "human", "depends_on": ["test"], "kind": "approval",
         "execution_mode": "interactive", "required_gate": True, "workspace_policy": "none"},
        {"node_key": "deploy", "depends_on": ["human"], "permission_mode": "workspace-write",
         "required_permissions": write, "code_input": {"from_node": "dev"}},
    ]
    if parent_only:
        specs = [{**specs[0], "session_permissions_max": [*write, "code.push"]}]
    manifest = {"nodes": specs}
    nodes, edges = engine._compile_requirement_node_specs(tid, root, specs)
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements(requirement_id,task_id,depth,manifest_json,manifest_sha256,"
            "status,created_at) VALUES (?,?,0,?,?,'sealed',?)",
            (root, tid, canonical_json(manifest), manifest_digest(manifest), task["created_at"]),
        )
        for node in nodes:
            engine._insert_graph_node_locked(conn, node)
        engine._insert_graph_dependencies_locked(conn, edges)
    engine.activate_requirement_graph(
        tid, root, expected_status_revision=task["status_revision"],
        expected_plan_sha256=engine._graph_plan_sha256(task),
    )
    return tid, {node.node_key: node.node_id for node in nodes}


@pytest.mark.parametrize("fault", [None, "removed", "advanced", "wrong_head", "dirty", "missing_input"])
async def test_worker_handoff_through_readonly_test_and_human_gate(tmp_path, settings, monkeypatch, fault):
    """Real publication, restricted second clone and separate attempt checkouts. No deployment."""
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    consumer = tmp_path / "consumer"
    origin = tmp_path / "origin.git"
    _git(tmp_path, "clone", "--single-branch", "--branch", "main", str(origin), str(consumer))

    def head(path, ref="HEAD"):
        return subprocess.check_output(["git", "rev-parse", ref], cwd=path, text=True).strip()

    base = head(consumer)
    observed = {}
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            hub = HubClient("http://hub.test", settings.worker_token, client=client)
            tid, ids = _create_code_handoff_chain(app.state.engine, app.state.db)

            class Adapter:
                name = "codex"

                async def run(self, task, handle, prompt, **kwargs):
                    stage = task["current_stage"]
                    observed[stage] = (head(handle.workdir), handle.workdir)
                    if stage == "dev":
                        (handle.workdir / "candidate").write_text("S1")
                    else:
                        assert (handle.workdir / "candidate").read_text() == "S1"
                        assert head(handle.workdir) in prompt
                    return ExecutionResult(exit_code=0, summary=f"{stage} passed")

            config = WorkerConfig(
                worker_id="osaka-a1-01", hub_url="http://hub.test",
                worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
                capabilities=["codex", "linux", "server-ops"], scratch_root=str(tmp_path / "scratch"),
                worktree_root=str(tmp_path / "worktrees"), repos={"agent-todo": str(repo)},
                drain_marker_path=str(tmp_path / "worker.drain"),
            )
            daemon = WorkerDaemon(
                config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": Adapter()},
            )

            async def run_one():
                assert await daemon.poll_once()
                await asyncio.gather(*list(daemon._running.values()))

            await daemon.heartbeat_once()
            await run_one()
            writer = app.state.db.query_one(
                "SELECT session_ref_json FROM attempt_history WHERE node_id=?", (ids["dev"],),
            )
            published = json.loads(writer["session_ref_json"])["execution_session_ref"]
            branch, sha = published["published_branch"], published["commit_sha"]
            assert sha == head(origin, branch) != base
            assert not (consumer / "candidate").exists()
            manager = WorktreeManager({"agent-todo": str(consumer)}, tmp_path / "second", config.scratch_root)
            daemon.worktrees = manager
            await run_one()
            assert observed["test"][0] == sha
            assert not await daemon.poll_once()  # The required human gate is still closed.
            decision = app.state.engine.decide_requirement_graph_approval(tid, ids["human"], approved=True)
            assert decision["verdict"] == "approved"
            if fault == "advanced":
                workdir = observed["dev"][1]
                _git(workdir, "commit", "--allow-empty", "-m", "branch moved after approval")
                _git(workdir, "push", "origin", branch)
            elif fault == "removed":
                _git(origin, "update-ref", "-d", f"refs/heads/{branch}")
            elif fault in {"wrong_head", "dirty"}:
                prepare = manager.prepare

                async def switch_checkout(task):
                    handle = await prepare(task)
                    if fault == "wrong_head":
                        _git(handle.workdir, "checkout", "--detach", base)
                    else:
                        (handle.workdir / "candidate").write_text("different bytes")
                    return handle

                monkeypatch.setattr(manager, "prepare", switch_checkout)
            elif fault == "missing_input":
                claim_next = hub.claim_requirement_graph_node

                async def drop_inputs(*args, **kwargs):
                    claim = await claim_next(*args, **kwargs)
                    claim["upstream_artifacts"] = []
                    claim["current_delivery"] = None
                    return claim

                monkeypatch.setattr(hub, "claim_requirement_graph_node", drop_inputs)

            await run_one()
            state = app.state.engine.get_requirement_graph_state(tid)
            attempts = {a["node_id"]: a for a in state["graph"]["attempt_history"]}
            for key in ("test", "human", "deploy"):
                delivery, = attempts[ids[key]]["session_ref"]["upstream_artifacts"]
                assert delivery["commit_sha"] == sha and delivery["node_id"] == ids["dev"]
                assert delivery["attempt_id"] == attempts[ids["dev"]]["attempt_id"]
            if fault:
                assert "deploy" not in observed
                assert state["task_status"] == "blocked"
                reason = app.state.db.get_task(tid)["blocking_question"]
                assert {"removed": "fetch", "advanced": "expected delivery SHA",
                        "wrong_head": "workspace HEAD", "dirty": "not clean",
                        "missing_input": "missing frozen upstream"}[fault] in reason
            else:
                assert state["root_status"] == "awaiting_acceptance"
                assert observed["deploy"][0] == sha
                assert len({path for _, path in observed.values()}) == 3
                for key in ("test", "deploy"):
                    ref = attempts[ids[key]]["session_ref"]["execution_session_ref"]
                    assert ref["observed_head"] == sha
            assert head(origin, "main") == base
            assert not daemon.graph_journal.load()


@pytest.mark.asyncio
async def test_graph_node_runs_past_task_timeout_when_worker_lease_is_live(tmp_path, settings):
    repo = _make_repo(tmp_path)
    app = create_app(settings)

    class SlowAdapter:
        name = "codex"
        external_execution = False

        async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress):
            assert task["timeout_sec"] == 0.01
            await asyncio.sleep(0.04)
            return ExecutionResult(
                exit_code=0,
                summary="long-running node completed\nAgentTodo acceptance: satisfied",
            )

        async def close(self):
            return None

    config = WorkerConfig(
        worker_id="osaka-a1-01", hub_url="http://hub.test",
        worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
        capabilities=["codex", "linux", "server-ops"], concurrency_limit=1,
        worktree_root=str(tmp_path / "worktrees"), scratch_root=str(tmp_path / "scratch"),
        repos={"agent-todo": str(repo)},
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=config.hub_url) as client:
            hub = HubClient(config.hub_url, config.worker_token, client=client)
            task, node_ids = _create_graph(
                app.state.engine, app.state.db, node_permissions=("readonly",),
            )
            app.state.db.update_task(task["id"], timeout_sec=0.01)
            daemon = WorkerDaemon(
                config, hub,
                WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": SlowAdapter()},
            )
            await daemon.heartbeat_once()
            assert await daemon.poll_once()
            await asyncio.gather(*daemon._running.values())
            latest = app.state.db.query_one(
                "SELECT outcome FROM attempt_history WHERE node_id=?", (node_ids[0],),
            )
            assert latest["outcome"] == "completed"


async def test_expand_plan_real_parent_branch_parallel_children_and_integration(tmp_path, settings):
    """Exercise real MCP, lease and Git paths with a scripted writer and Cue route."""
    app = create_app(settings)
    repo = _make_repo(tmp_path)
    remote = tmp_path / "origin.git"

    def head(path, ref="HEAD"):
        return subprocess.check_output(["git", "rev-parse", ref], cwd=path, text=True).strip()

    base = head(remote, "main")
    config = WorkerConfig(
        worker_id="osaka-a1-01", hub_url="http://hub.test",
        worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
        capabilities=["codex", "linux", "server-ops"], concurrency_limit=3,
        worktree_root=str(tmp_path / "worktrees"), scratch_root=str(tmp_path / "scratch"),
        repos={"agent-todo": str(repo)},
    )
    cue_config = WorkerConfig(
        worker_id="mac-local", hub_url=config.hub_url,
        worker_token=settings.worker_token, agent_mcp_token=settings.agent_mcp_token,
        capabilities=["cue", "macos"], concurrency_limit=1,
        worktree_root=str(tmp_path / "cue-worktrees"), scratch_root=str(tmp_path / "cue-scratch"),
        repos={"agent-todo": str(repo)}, cue_webhook_url="https://cue.test/hook",
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=config.hub_url) as client:
            hub = HubClient(config.hub_url, config.worker_token, client=client)
            engine, db = app.state.engine, app.state.db
            tid, ids = _create_code_handoff_chain(engine, db, parent_only=True)
            checkouts = {}
            branches = {}
            cue_dispatch_started = asyncio.Event()
            cue_tasks = set()

            # Use the same endpoint supplied by the installed plugin to Codex.
            endpoint = codex_settings(config.hub_url)["mcp_servers.agent_todo.url"]

            async def agent_call(name, args):
                response = await client.post(endpoint, headers={
                    "Accept": "application/json, text/event-stream",
                    "Authorization": f"Bearer {settings.agent_mcp_token}",
                }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                         "params": {"name": name, "arguments": args}})
                result = response.json()["result"]
                assert not result.get("isError"), result
                return result["structuredContent"]

            async def submit_cue_result(data):
                args = {
                    "task_id": tid,
                    "node_id": data["node_id"],
                    "attempt_id": data["attempt_id"],
                    "fence": data["fence"],
                    "worker_id": data["worker_id"],
                    "summary": "inspect verified\nAgentTodo acceptance: satisfied",
                }
                await agent_call("submit_requirement_graph_node_result", args)

            def receive_cue(request):
                payload = json.loads(request.content)
                data = payload["data"]
                assert data["stage"] == "inspect"
                assert SKILLS["credentials"] in data["instructions"]
                assert SKILLS["dispatch"] not in data["instructions"]
                assert "submit_requirement_graph_node_result" in data["instructions"]
                assert data["permission_mode"] == "readonly"
                assert data["current_delivery"]["commit_sha"] == branches["checkpoint_sha"]
                inspect_workdir = Path(data["workdir"])
                assert (inspect_workdir / "parent.txt").read_text(encoding="utf-8") == "checkpoint"
                checkouts["inspect"] = head(inspect_workdir)
                cue_dispatch_started.set()
                cue_tasks.add(asyncio.create_task(submit_cue_result(data)))
                return httpx.Response(202)

            cue_http = httpx.AsyncClient(transport=httpx.MockTransport(receive_cue))
            cue_adapter = CueWebhookAdapter(
                hub=hub, worker_id="mac-local", webhook_url=cue_config.cue_webhook_url,
                inflight_state_path=tmp_path / "cue-inflight.json", http_client=cue_http,
            )
            cue_daemon = WorkerDaemon(
                cue_config, hub,
                WorktreeManager(cue_config.repos, cue_config.worktree_root, cue_config.scratch_root),
                {"cue": cue_adapter},
            )

            class Adapter:
                name = "codex"

                async def run(self, task, handle, prompt, **kwargs):
                    graph = task["_graph_execution"]
                    key = task["current_stage"]
                    if key == "dev" and graph["fence"] == 1:
                        assert f"AgentTodo plugin {VERSION}" in prompt
                        assert "expand_plan" in prompt and SKILLS["brief"] in prompt
                        assert "parent_commit_sha" in prompt
                        (handle.workdir / "parent.txt").write_text("checkpoint")
                        _git(handle.workdir, "add", "parent.txt")
                        _git(handle.workdir, "commit", "-m", "parent checkpoint")
                        _git(handle.workdir, "push", "origin", handle.branch_name)
                        branches["checkpoint"] = handle.branch_name
                        branches["checkpoint_sha"] = head(handle.workdir)
                        read = ["task.claim", "task.submit", "code.read"]
                        args = {k: graph[k] for k in ("node_id", "attempt_id", "worker_id", "fence")}
                        args["task_id"] = tid
                        view = await agent_call("get_my_requirement_graph_node", args)
                        assert view["node"]["can_expand"] and view["requirement"]["depth"] == 0
                        args.update(expected_revision=view["root_revision"], parent_commit_sha=head(handle.workdir),
                                    manifest={"goal": "implement and independently inspect"}, nodes=[
                            {"node_key": "implement", "instruction": "Add the implementation file.",
                             "acceptance": "The file contains the new feature.",
                             "permission_mode": "workspace-write", "required_permissions": [*read, "code.write"]},
                            {"node_key": "inspect", "instruction": "Check the checkpoint file.",
                             "acceptance": "The file contains the expected text.",
                             "required_permissions": read,
                             "legacy_stage_config": {"name": "inspect", "role": "reviewer",
                                                     "default_executor": "cue"}},
                        ])
                        result = await agent_call("expand_plan", args)
                        assert result["ok"] and result["node_status"] == "waiting_children"
                        return ExecutionResult(exit_code=0, summary="yielded")
                    assert SKILLS["dispatch"] not in prompt
                    assert SKILLS["worktree"] in prompt and SKILLS["evidence"] in prompt
                    assert (SKILLS["integrate"] in prompt) == (key == "dev")
                    branches[key] = handle.branch_name
                    checkouts[key] = head(handle.workdir)
                    assert (handle.workdir / "parent.txt").read_text() == "checkpoint"
                    if key == "dev":
                        assert "SETTLED CHILD REQUIREMENT RESULTS" in prompt
                        assert "inspect verified" in prompt
                        assert (handle.workdir / "feature.txt").read_text() == "implemented"
                        (handle.workdir / "integrated.txt").write_text("accepted")
                    else:
                        assert key == "implement"
                        await asyncio.wait_for(cue_dispatch_started.wait(), timeout=10)
                        (handle.workdir / "feature.txt").write_text("implemented")
                    return ExecutionResult(exit_code=0, summary=f"{key} verified\nAgentTodo acceptance: satisfied")

            daemon = WorkerDaemon(
                config, hub, WorktreeManager(config.repos, config.worktree_root, config.scratch_root),
                {"codex": Adapter()},
            )
            await daemon.heartbeat_once()
            await cue_daemon.heartbeat_once()
            assert await daemon.poll_once()
            await asyncio.gather(*daemon._running.values())
            assert not daemon._graph_claims and not daemon.graph_journal.load()
            assert db.query_one("SELECT status FROM nodes WHERE node_id=?", (ids["dev"],))["status"] == "waiting_children"
            assert await daemon.poll_once()
            assert await cue_daemon.poll_once()
            await asyncio.gather(*daemon._running.values(), *cue_daemon._running.values())
            await asyncio.gather(*cue_tasks)
            assert checkouts["inspect"] == checkouts["implement"] == head(remote, branches["checkpoint"]) != base
            assert await daemon.poll_once()
            await asyncio.gather(*daemon._running.values())
            assert checkouts["dev"] == head(remote, branches["implement"])
            final = head(remote, branches["dev"])
            _git(remote, "merge-base", "--is-ancestor", checkouts["dev"], final)
            assert final != checkouts["dev"] and head(remote, "main") == base
            with db.read_snapshot():
                deliveries = engine._current_graph_code_deliveries_locked(db._conn, db.get_task(tid))
            assert [delivery["commit_sha"] for delivery in deliveries] == [final]
            assert "inspect verified" not in db.get_task(tid)["result_summary"]
            assert engine.accept_requirement_graph(tid, "Integrated", actor="admin")["status"] == "done"
            await cue_adapter.close()
            await cue_http.aclose()
