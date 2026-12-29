"""Offline protocol and permission tests. Never contact the provider."""
import asyncio
import os
import sys

import pytest

from worker.adapters.app_server import CodexAppServerAdapter, MODEL
from worker.adapters.codex import CodexAdapter
from worker.adapters.codex_rpc import denial
from worker.worktree import WorktreeHandle


def adapter(tmp_path, sandbox="workspace-write", binary="codex"):
    home = tmp_path.parent / (tmp_path.name + "-home")
    home.mkdir(exist_ok=True)
    return CodexAppServerAdapter(CodexAdapter(
        codex_bin=str(binary), hub_url="http://127.0.0.1:1",
        agent_mcp_token="synthetic", write_sandbox=sandbox,
    ), home)


def handle(tmp_path):
    return WorktreeHandle(tmp_path, None, None, False)


TASK = {"id": "T-test", "permission_mode": "workspace-write", "model": MODEL}


@pytest.mark.parametrize("mode", ["workspace-write", "bypass", "danger-full-access"])
def test_graph_policy(tmp_path, mode):
    a = adapter(tmp_path, mode)
    h = WorktreeHandle(tmp_path, tmp_path / "repo", None, True, tmp_path / "out")
    t = dict(TASK, _graph_execution={"server_ops": False})
    p = a.params(t, h)
    assert p["sandbox"] == "workspace-write" and p["approvalPolicy"] == "never"
    assert p["config"]["sandbox_workspace_write"] == {
        "writable_roots": [str(h.output_dir)], "network_access": False,
        "exclude_slash_tmp": True, "exclude_tmpdir_env_var": True,
    }
    t["_graph_execution"]["server_ops"] = True
    p = a.params(t, h)
    assert p["approvalPolicy"] == ("never" if mode == "bypass" else "on-request")
    assert p["approvalsReviewer"] == ("user" if mode == "bypass" else "auto_review")
    assert p["sandbox"] == ("danger-full-access" if mode == "bypass" else mode)
    with pytest.raises(PermissionError):
        a.params(dict(t, permission_mode="readonly"), h)
    h.output_dir = None
    assert a.params(dict(TASK, permission_mode="readonly"), h)["sandbox"] == "read-only"


@pytest.mark.parametrize("method,expected", [
    ("item/commandExecution/requestApproval", {"decision": "decline"}),
    ("item/fileChange/requestApproval", {"decision": "decline"}),
    ("item/tool/requestUserInput", {"answers": {}}),
    ("mcpServer/elicitation/request", {"action": "decline"}),
    ("item/permissions/requestApproval", {"permissions": {}}),
    ("applyPatchApproval", {"decision": "abort"}),
    ("execCommandApproval", {"decision": "abort"}),
])
def test_no_implicit_consent(method, expected):
    assert denial(method) == {"result": expected}


STUB = r"""
import json, sys, os, time
from pathlib import Path
def send(**obj):
    print(json.dumps(obj), flush=True)
def read():
    return json.loads(input())
Path("pid").write_text(str(os.getpid()))
m = read()
assert m["params"]["clientInfo"]["name"] == "agenttodo-worker"
send(id=m["id"], result={"userAgent":"agenttodo-worker/0.174.0 (test)"})
assert read()["method"] == "initialized"
m = read()
p = m["params"]
assert m["method"] == ("thread/resume" if "threadId" in p else "thread/start")
assert p.get("threadId","th") == "th"
workspace = p["config"]["sandbox_workspace_write"]
p["sandbox"] = dict(type="workspaceWrite", writableRoots=[],
                    excludeSlashTmp=workspace["exclude_slash_tmp"],
                    excludeTmpdirEnvVar=workspace["exclude_tmpdir_env_var"])
send(id=m["id"], result=dict(p,thread=dict(id="th")))
m = read()
action = m["params"]["input"][0]["text"]
base = dict(threadId="th",turnId="t")
def event(method, **data):
    send(method=method,params={**base,**data})
event("item/agentMessage/delta",itemId="a",delta="4")
send(id=m["id"],result={"turn":{"id":"t"}})
if action=="crash": sys.exit(2)
if action in ("cancel","timeout"):
    Path("ready").touch()
    msg = read()
    assert msg["method"] == "turn/interrupt" and msg["params"] == base
    Path("interrupted").touch()
    send(id=msg["id"], result={})
    time.sleep(20)
send(method="unknown" if action=="unknown" else "item/fileChange/requestApproval",id=12,params={})
reply = read()
if action=="unknown":
    assert reply["error"]["code"]==-32601
    sys.exit()
assert reply == {"id":12,"result":{"decision":"decline"}}
event("item/agentMessage/delta",itemId="a",delta="2")
event("item/completed",item=dict(type="fileChange",id="b",changes=[dict(path="x.py")]))
event("item/completed",item=dict(type="commandExecution",id="c",command="echo ok",exitCode=0,aggregatedOutput="x"*120000))
event("item/completed",threadId="other",item=dict(type="agentMessage",id="d",text="bad"))
event("thread/tokenUsage/updated",tokenUsage={"total":{"totalTokens":21},"last":{"totalTokens":7}})
if action=="fail":
    event("error",willRetry=False,error={"message":"403 private detail"})
event("turn/completed",turn=dict(id="t",status="failed" if action=="fail" else "completed"))
"""


@pytest.fixture
def fake(tmp_path):
    binary = tmp_path / "fake"
    binary.write_text("#!" + sys.executable + "\n" + STUB)
    binary.chmod(0o700)
    return adapter(tmp_path, binary=binary)


async def test_graph_app_server_ignores_legacy_deadline(tmp_path, fake):
    task = dict(TASK, _graph_execution={"server_ops": False}, timeout_sec=0.001)
    result = await fake.run(task, handle(tmp_path), "ok", is_resume=False, session_ref={})
    assert result.exit_code == 0 and result.summary == "42"


async def test_events_failure_and_resume(tmp_path, fake):
    seen = []
    async def run(prompt, ref=None):
        return await fake.run(TASK, handle(tmp_path), prompt, is_resume=bool(ref),
                              session_ref=ref or {}, on_progress=lambda m,k: seen.append((m,k)))
    r = await run("ok")
    assert r.exit_code == 0 and r.summary == "42"
    assert ("ran: echo ok", "command") in seen and ("edited files: x.py", "file_change") in seen
    assert r.session_ref["token_usage"]["total"]["totalTokens"] == 21
    assert r.session_ref["item_counts"]["denied"] == 1
    r = await run("fail", r.session_ref)
    assert r.exit_code and "403" in r.summary and "private" not in r.summary
    r = await run("crash")
    assert r.exit_code and r.session_ref["thread_id"] == "th"
    assert (await run("ok", r.session_ref)).exit_code == 0
    assert "unsupported" in (await run("unknown")).summary


@pytest.mark.parametrize("action", ["cancel", "timeout"])
async def test_interrupt_and_reap(tmp_path, fake, action):
    t = asyncio.create_task(fake.run(dict(TASK, timeout_sec=1 if action=="timeout" else 10),
                            handle(tmp_path), action, is_resume=False, session_ref={}))
    async with asyncio.timeout(4):
        while not (tmp_path / "ready").exists():
            await asyncio.sleep(.01)
        if action == "cancel":
            t.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t
        else:
            assert (await t).exit_code == 124
    assert (tmp_path / "interrupted").exists()
    with pytest.raises(ProcessLookupError):
        os.kill(int((tmp_path / "pid").read_text()), 0)


async def test_pilot_routing_and_rollback(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    from worker.config import WorkerConfig
    from worker.main import build_adapters
    from worker.adapters.base import ExecutionResult

    base = dict(worker_id="local", hub_url="http://localhost", worker_token="fake",
                agent_mcp_token="fake")
    assert type(build_adapters(WorkerConfig(**base))["codex"]) is CodexAdapter
    with pytest.raises(ValueError):
        WorkerConfig(**base, codex_provider="keyruo")
    config = WorkerConfig(**base, codex_provider="keyruo", keyruo_codex_home=tmp_path,
                          keyruo_task_ids=[TASK["id"]])
    pilot = build_adapters(config)["codex"]
    app = AsyncMock(return_value=ExecutionResult(1, "denied"))
    cli = AsyncMock(return_value=ExecutionResult(0, "exec"))
    monkeypatch.setattr(pilot.app, "run", app)
    monkeypatch.setattr(pilot.app.cli, "run", cli)
    for t in (dict(TASK, id="elsewhere"), dict(TASK, model=None), dict(TASK, model="other")):
        assert (await pilot.run(t, handle(tmp_path), "", is_resume=False, session_ref={})).summary == "exec"
    assert (await pilot.run(TASK, handle(tmp_path), "", is_resume=False, session_ref={})).exit_code
    assert cli.await_count == 3 and app.await_count == 1
    config.codex_provider = "exec"
    assert type(build_adapters(config)["codex"]) is CodexAdapter
    print("default=exec allowlisted=app-server unlisted=exec incompatible=exec failure_replays=0 rollback=exec")


async def test_version_mismatch_before_thread(tmp_path, fake):
    from pathlib import Path
    binary = Path(fake.cli.codex_bin)
    binary.write_text(binary.read_text().replace("0.174.0", "0.174.01"))
    r = await fake.run(TASK, handle(tmp_path), "ok", is_resume=False, session_ref={})
    assert r.exit_code and "unsupported" in r.summary and "thread_id" not in r.session_ref


@pytest.mark.parametrize("override", [
    {"approvalPolicy": "on-request"}, {"modelProvider": "other"},
    {"sandbox": {"type": "dangerFullAccess"}}, {"runtimeWorkspaceRoots": ["/"]},
    {"sandbox": {"type": "workspaceWrite", "networkAccess": True}},
    {"sandbox": {"type": "workspaceWrite", "writableRoots": ["/"]}},
])
def test_unexpected_effective_policy(tmp_path, override):
    from worker.adapters.codex_rpc import ProtocolError, check_policy
    params = adapter(tmp_path).params(TASK, handle(tmp_path))
    reply = {**params, "sandbox": {"type": "workspaceWrite"}, **override}
    with pytest.raises(ProtocolError):
        check_policy(params, reply)


async def test_cross_task_resume_and_wrong_model_refused(tmp_path, fake):
    ref = dict(thread_id="th", provider="keyruo", task_id="other")
    r = await fake.run(TASK, handle(tmp_path), "ok", is_resume=True, session_ref=ref)
    assert r.exit_code and not (tmp_path / "pid").exists()
    r = await fake.run(dict(TASK, model="other"), handle(tmp_path), "ok",
                       is_resume=False, session_ref={})
    assert r.exit_code and not (tmp_path / "pid").exists()
    args = fake.command()
    assert "synthetic" not in " ".join(args)
    assert 'model_providers.keyruo.base_url="https://api.keyruo.com/v1"' in args
    assert 'mcp_servers.agent_todo.url="http://127.0.0.1:1/mcp/agent"' in args
    assert 'mcp_servers.agent_todo.bearer_token_env_var="AGENT_TODO_MCP_TOKEN"' in args
    assert 'mcp_servers.agent_todo.default_tools_approval_mode="approve"' in args
