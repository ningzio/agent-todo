from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from worker.adapters.antigravity import AntigravityAdapter, AntigravityCliAdapter
from worker.config import WorkerConfig
from worker.main import build_adapters
from worker.worktree import WorktreeHandle


@dataclass
class FakeConfig:
    workspaces: list[str]
    mcp_servers: list[Any]
    model: str
    system_instructions: str
    capabilities: Any = None


@dataclass
class FakeCapabilities:
    write: bool = True


@dataclass
class FakeMcpHttp:
    name: str
    url: str
    headers: dict[str, str] = field(default_factory=dict)


def make_fake_sdk():
    created: list[Any] = []
    exited: list[Any] = []

    class FakeResp:
        def __init__(self, body: str) -> None:
            self._body = body

        async def text(self) -> str:
            return self._body

    class FakeAgent:
        def __init__(self, config: FakeConfig) -> None:
            self.config = config
            self.prompts: list[str] = []
            created.append(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            exited.append(self)

        async def chat(self, prompt: str):
            self.prompts.append(prompt)
            return FakeResp(f"reply #{len(self.prompts)}")

    def loader():
        return {
            "Agent": FakeAgent,
            "LocalAgentConfig": FakeConfig,
            "CapabilitiesConfig": FakeCapabilities,
            "McpStreamableHttpServer": FakeMcpHttp,
        }

    return loader, created, exited


async def test_antigravity_pool_reuses_warm_session_across_turns(tmp_path):
    loader, created, exited = make_fake_sdk()
    adapter = AntigravityAdapter(
        hub_url="https://todo.ningzio.com",
        agent_mcp_token="agent-tok",
        sdk_loader=loader,
    )
    h = WorktreeHandle(workdir=tmp_path, repo_path=None, branch_name="agent/T-1", is_git=True)
    task = {"id": "T-1", "current_stage": "dev", "permission_mode": "workspace-write"}

    r1 = await adapter.run(task, h, "turn 1", is_resume=False, session_ref={})
    r2 = await adapter.run(task, h, "turn 2", is_resume=True, session_ref=r1.session_ref)

    assert len(created) == 1
    assert created[0].prompts == ["turn 1", "turn 2"]
    assert created[0].config.capabilities == FakeCapabilities(write=True)
    assert created[0].config.mcp_servers[0].url == "https://todo.ningzio.com/mcp/agent"
    assert r1.summary == "reply #1" and r2.summary == "reply #2"

    # Different stage gets a separate session with readonly permissions
    rev_task = {"id": "T-1", "current_stage": "review", "permission_mode": "readonly"}
    await adapter.run(rev_task, h, "review", is_resume=False, session_ref={})
    assert len(created) == 2
    assert created[1].config.capabilities is None

    await adapter.close()
    assert len(exited) == 2


async def test_antigravity_pool_evicts_lru_and_expired_sessions(tmp_path):
    loader, created, exited = make_fake_sdk()
    now = [100.0]
    adapter = AntigravityAdapter(
        hub_url="http://127.0.0.1:8080",
        agent_mcp_token="tok",
        max_sessions=2,
        idle_ttl_sec=60.0,
        sdk_loader=loader,
        clock=lambda: now[0],
    )
    h = WorktreeHandle(workdir=tmp_path, repo_path=None, branch_name=None, is_git=False)

    for tid in ("T-1", "T-2", "T-3"):
        await adapter.run(
            {"id": tid, "current_stage": "research", "permission_mode": "readonly"},
            h,
            "go",
            is_resume=False,
            session_ref={},
        )
    # T-1 evicted due to max_sessions=2
    assert len(adapter.pool) == 2 and len(exited) == 1 and exited[0] is created[0]

    # Advance past idle TTL -> both remaining sessions expire on next access
    now[0] += 120.0
    await adapter.run(
        {"id": "T-4", "current_stage": "research", "permission_mode": "readonly"},
        h,
        "go",
        is_resume=False,
        session_ref={},
    )
    assert len(adapter.pool) == 1 and len(exited) == 3
    await adapter.close()


async def test_antigravity_fresh_review_replaces_pooled_session(tmp_path):
    loader, created, exited = make_fake_sdk()
    adapter = AntigravityAdapter(
        hub_url="http://hub.test", agent_mcp_token="agent-tok", sdk_loader=loader,
    )
    handle = WorktreeHandle(workdir=tmp_path, repo_path=None, branch_name=None, is_git=False)
    task = {"id": "T-1", "current_stage": "review", "permission_mode": "readonly"}
    await adapter.run(task, handle, "failed review", is_resume=False, session_ref={})
    # retry_review clears the Hub reference while this worker may still have a
    # warm SDK session. The next non-resume run must discard that local session.
    fresh = await adapter.run(task, handle, "retry review", is_resume=False, session_ref={})
    assert len(created) == 2 and exited == [created[0]]
    assert created[1].prompts == ["retry review"]
    assert fresh.summary == "reply #1"
    await adapter.close()


async def test_antigravity_missing_sdk_raises_clear_error(tmp_path):
    def missing():
        raise RuntimeError("google-antigravity is not installed")

    adapter = AntigravityAdapter(
        hub_url="http://127.0.0.1:8080",
        agent_mcp_token="tok",
        sdk_loader=missing,
    )
    h = WorktreeHandle(workdir=tmp_path, repo_path=None, branch_name=None, is_git=False)
    with pytest.raises(RuntimeError, match="not installed"):
        await adapter.run(
            {"id": "T-1", "current_stage": "research", "permission_mode": "readonly"},
            h,
            "hi",
            is_resume=False,
            session_ref={},
        )


def test_real_sdk_local_agent_config_builds_when_installed(tmp_path):
    pytest.importorskip("google.antigravity")
    from google.antigravity import BuiltinTools
    from worker.adapters.antigravity import _default_sdk_loader

    adapter = AntigravityAdapter(
        hub_url="https://todo.ningzio.com",
        agent_mcp_token="tok",
    )
    sdk = _default_sdk_loader()
    h = WorktreeHandle(workdir=tmp_path, repo_path=None, branch_name="agent/T-9", is_git=True)

    ro_cfg = adapter._build_config(
        sdk, {"id": "T-9", "permission_mode": "readonly"}, h, "gemini-4-hydrogen"
    )
    assert ro_cfg.capabilities.disabled_tools == [
        BuiltinTools.CREATE_FILE,
        BuiltinTools.EDIT_FILE,
    ]
    assert ro_cfg.policies and ro_cfg.policies[0].name == "allow_all"

    rw_cfg = adapter._build_config(
        sdk, {"id": "T-9", "permission_mode": "workspace-write"}, h, "gemini-4-hydrogen"
    )
    assert rw_cfg.capabilities.disabled_tools is None
    assert rw_cfg.policies and rw_cfg.policies[0].name == "allow_all"


def _write_agy_stub(tmp_path: Path, body: str) -> Path:
    stub = tmp_path / "fake_agy.py"
    stub.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    stub.chmod(0o755)
    return stub


async def test_agy_cli_initial_resume_and_scoped_mcp_cleanup(tmp_path, monkeypatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret-sentinel")
    monkeypatch.setenv("HTTPS_PROXY", "http://user:secret@proxy.invalid")
    monkeypatch.setenv("XDG_CONFIG_HOME", "/tmp/agy-config")
    monkeypatch.setenv("TASK_NON_SECRET", "allowlisted-sentinel")
    rec_file = tmp_path / "agy_calls.json"
    stub = _write_agy_stub(
        tmp_path,
        f"""
import json, os, sys
from pathlib import Path
argv = sys.argv[1:]
mcp = json.loads(Path(".agents/mcp_config.json").read_text())
calls = json.loads(Path({str(rec_file)!r}).read_text()) if Path({str(rec_file)!r}).exists() else []
calls.append({{"argv": argv, "cwd": os.getcwd(), "mcp": mcp, "aws": os.environ.get("AWS_SECRET_ACCESS_KEY"), "proxy": os.environ.get("HTTPS_PROXY"), "xdg": os.environ.get("XDG_CONFIG_HOME"), "pass": os.environ.get("TASK_NON_SECRET"), "token": os.environ.get("AGENT_TODO_MCP_TOKEN")}})
Path({str(rec_file)!r}).write_text(json.dumps(calls))
print(json.dumps({{
    "conversation_id": "conv-123",
    "status": "SUCCESS",
    "response": "reviewed PR and approved",
}}))
""",
    )
    repo = tmp_path / "repo"
    (repo / ".git" / "info").mkdir(parents=True)
    workdir = tmp_path / "wt"
    workdir.mkdir()
    handle = WorktreeHandle(
        workdir=workdir, repo_path=repo, branch_name="agent/T-10", is_git=True
    )
    adapter = AntigravityCliAdapter(
        agy_bin=str(stub),
        hub_url="https://todo.ningzio.com",
        agent_mcp_token="secret-tok",
        env_passthrough=["TASK_NON_SECRET"],
    )

    # 1) Initial readonly run
    r1 = await adapter.run(
        {"id": "T-10", "permission_mode": "readonly", "model": "gemini-4-neon-high"},
        handle,
        "review PR",
        is_resume=False,
        session_ref={},
    )
    assert r1.exit_code == 0
    assert r1.summary == "reviewed PR and approved"
    assert r1.session_ref == {"executor": "antigravity", "session_id": "conv-123"}
    # Temporary MCP config is cleaned up after run and excluded from git
    assert not (workdir / ".agents" / "mcp_config.json").exists()
    assert not (workdir / ".agents").exists()
    assert ".agents/mcp_config.json" in (repo / ".git" / "info" / "exclude").read_text()

    # 2) Resume write run
    r2 = await adapter.run(
        {"id": "T-10", "permission_mode": "workspace-write"},
        handle,
        "fix it",
        is_resume=True,
        session_ref=r1.session_ref,
    )
    assert r2.session_ref["session_id"] == "conv-123"

    calls = json.loads(rec_file.read_text())
    c1, c2 = calls[0], calls[1]
    assert c1["argv"][:2] == ["-p", "review PR"]
    assert "--output-format" in c1["argv"] and "json" in c1["argv"]
    assert c1["argv"][c1["argv"].index("--mode") + 1] == "plan"
    assert c1["argv"][c1["argv"].index("--model") + 1] == "gemini-4-neon-high"
    assert "--dangerously-skip-permissions" in c1["argv"]
    assert "--conversation" not in c1["argv"]
    assert c1["mcp"]["mcpServers"]["agent_todo"]["serverUrl"] == "https://todo.ningzio.com/mcp/agent"
    assert c1["mcp"]["mcpServers"]["agent_todo"]["headers"]["Authorization"] == "Bearer secret-tok"
    assert c1["aws"] is None
    assert c1["proxy"] is None
    assert c1["xdg"] == "/tmp/agy-config"
    assert c1["pass"] == "allowlisted-sentinel"
    assert c1["token"] == "secret-tok"

    assert c2["argv"][c2["argv"].index("--mode") + 1] == "accept-edits"
    assert c2["argv"][c2["argv"].index("--conversation") + 1] == "conv-123"


async def test_agy_cli_cancellation_terminates_subprocess(tmp_path):
    pid_file = tmp_path / "agy.pid"
    stub = _write_agy_stub(
        tmp_path,
        f"import os, time\nopen({str(pid_file)!r}, 'w').write(str(os.getpid()))\ntime.sleep(30)\n",
    )
    workdir = tmp_path / "wt_cancel"
    workdir.mkdir()
    handle = WorktreeHandle(workdir=workdir, repo_path=None, branch_name=None, is_git=False)
    adapter = AntigravityCliAdapter(
        agy_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok"
    )

    t = asyncio.create_task(
        adapter.run(
            {"id": "T-11", "permission_mode": "readonly"},
            handle,
            "hang",
            is_resume=False,
            session_ref={},
        )
    )
    while not pid_file.exists():
        await asyncio.sleep(0.02)
    pid = int(pid_file.read_text())
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    assert not (workdir / ".agents").exists()


def test_build_adapters_selects_cli_or_sdk():
    base = dict(
        worker_id="w",
        hub_url="https://todo.ningzio.com",
        worker_token="wt",
        agent_mcp_token="at",
        capabilities=["antigravity"],
    )
    cli_adapters = build_adapters(WorkerConfig(**base, antigravity_mode="cli"))
    assert isinstance(cli_adapters["antigravity"], AntigravityCliAdapter)

    pass_through = WorkerConfig(
        **base,
        antigravity_mode="cli",
        adapter_env_passthrough={"antigravity": ["EXACT_AUTH_VAR"]},
    )
    configured_adapter = build_adapters(pass_through)["antigravity"]
    assert isinstance(configured_adapter, AntigravityCliAdapter)
    assert configured_adapter.env_passthrough == ["EXACT_AUTH_VAR"]

    sdk_adapters = build_adapters(WorkerConfig(**base, antigravity_mode="sdk"))
    assert isinstance(sdk_adapters["antigravity"], AntigravityAdapter)


async def test_agy_cli_research_uses_auto_mode_and_preserves_long_summary(tmp_path):
    long_report = "R" * 25_000
    rec_file = tmp_path / "agy_research.json"
    stub = _write_agy_stub(
        tmp_path,
        f"""
import json, sys
from pathlib import Path
Path({str(rec_file)!r}).write_text(json.dumps(sys.argv[1:]))
print(json.dumps({{
    "conversation_id": "conv-res",
    "status": "SUCCESS",
    "response": {long_report!r},
}}))
""",
    )
    scratch = tmp_path / "scratch" / "T-20"
    scratch.mkdir(parents=True)
    handle = WorktreeHandle(
        workdir=scratch, repo_path=None, branch_name=None, is_git=False, output_dir=scratch
    )
    adapter = AntigravityCliAdapter(
        agy_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok"
    )
    res = await adapter.run(
        {"id": "T-20", "current_stage": "research", "permission_mode": "readonly"},
        handle,
        "do research",
        is_resume=False,
        session_ref={},
    )
    assert res.exit_code == 0
    assert res.summary == long_report
    argv = json.loads(rec_file.read_text())
    assert argv[argv.index("--mode") + 1] == "accept-edits"
    assert "--dangerously-skip-permissions" in argv

    # Repo-attached research task adds distinct output_dir via --add-dir
    repo_wt = tmp_path / "wt" / "T-21-research"
    out_dir = tmp_path / "scratch" / "T-21"
    repo_handle = WorktreeHandle(
        workdir=repo_wt,
        repo_path=tmp_path / "repo",
        branch_name=None,
        is_git=True,
        output_dir=out_dir,
    )
    cmd = adapter.build_command(
        {"id": "T-21", "current_stage": "research", "permission_mode": "readonly"},
        "inspect repo",
        is_resume=False,
        session_id=None,
        handle=repo_handle,
    )
    assert cmd[cmd.index("--mode") + 1] == "accept-edits"
    assert "--add-dir" in cmd and cmd[cmd.index("--add-dir") + 1] == str(out_dir)


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("permission,grant", [
    ("readonly", {"server_ops": True}),
    ("readonly", {}),
    ("workspace-write", {}),
    ("workspace-write", {"server_ops": "true"}),
])
async def test_antigravity_rejects_ordinary_graph_nodes_before_cli_or_sdk(
    tmp_path, monkeypatch, permission, grant, resume,
):
    handle = WorktreeHandle(
        workdir=tmp_path / "checkout", repo_path=tmp_path / "repo",
        branch_name=None, is_git=True, output_dir=tmp_path / "output",
    )
    task = {
        "id": "T-658", "permission_mode": permission,
        "required_capabilities": ["server-ops"],
        "_graph_execution": {"node_id": "n", "attempt_id": "a", **grant},
    }
    cli = AntigravityCliAdapter(hub_url="http://hub.test", agent_mcp_token="tok")
    monkeypatch.setattr(cli, "_scoped_mcp_config", lambda *_: pytest.fail("wrote CLI config"))
    sdk = AntigravityAdapter(
        hub_url="http://hub.test", agent_mcp_token="tok",
        sdk_loader=lambda: pytest.fail("loaded SDK"),
    )
    for adapter in (cli, sdk):
        with pytest.raises(PermissionError, match="cannot verify filesystem isolation"):
            await adapter.run(task, handle, "node", is_resume=resume, session_ref={"session_id": "s"})
    loader, _, _ = make_fake_sdk()
    with pytest.raises(PermissionError, match="cannot verify filesystem isolation"):
        sdk._build_config(loader(), task, handle, "model")
    assert not handle.workdir.exists()
