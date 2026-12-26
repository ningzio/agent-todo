"""Real Codex binary and shell with a synthetic loopback Responses stream."""
import asyncio
import hashlib
import json
import os
import shutil
import socket
import subprocess
from contextlib import asynccontextmanager

import pytest
import uvicorn

from server.main import create_app
from test_mcp_and_api import AGENT_TOOLS
from worker.adapters import app_server
from worker.adapters.app_server import CodexAppServerAdapter, MODEL
from worker.adapters.codex import CodexAdapter
from worker.adapters.codex_rpc import SUPPORTED_VERSION
from worker.worktree import WorktreeHandle


@pytest.fixture
def installed(tmp_path):
    binary = shutil.which("codex")
    if not binary:
        pytest.skip("requires Codex CLI 0.174.0")
    home = tmp_path / "isolated"
    home.mkdir()
    env = {"PATH": os.environ["PATH"], "CODEX_HOME": str(home), "HOME": str(home)}
    version = subprocess.check_output([binary, "--version"], env=env, cwd=tmp_path,
                                      timeout=10, text=True).strip()
    if version != f"codex-cli {SUPPORTED_VERSION}":
        pytest.skip("requires pinned CLI, runtime rejects any other version")
    return binary, home, env


def test_generated_schema(installed, tmp_path):
    binary, _, env = installed
    target = tmp_path / "schema"
    subprocess.run([binary, "app-server", "generate-json-schema", "--out", str(target)],
                   env=env, cwd=tmp_path, timeout=20, check=True)
    digest = hashlib.sha256((target / "codex_app_server_protocol.schemas.json").read_bytes()).hexdigest()
    print("Codex", SUPPORTED_VERSION, "schema", digest)
    assert digest == "9a50f1440295bacab3456d16cf2e894ae9cf97fac92b428f96093cf1d4a67078"


@asynccontextmanager
async def local_hub(settings):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(create_app(settings), log_level="error"))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        await task
                        raise RuntimeError("isolated Hub exited before startup")
                    await asyncio.sleep(0.01)
            yield f"http://127.0.0.1:{listener.getsockname()[1]}"
        finally:
            server.should_exit = True
            await task


async def test_local_responses(installed, tmp_path, monkeypatch, settings):
    binary, home, _ = installed
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("HOME", str(home))
    seen = []
    tool_lists = []
    started = asyncio.Event()
    mode = "qa"

    async def respond(reader, writer):
        try:
            header = await reader.readuntil(b"\r\n\r\n")
            length = next(int(s.split(b":")[1]) for s in header.lower().splitlines()
                          if s.startswith(b"content-length:"))
            body = json.loads(await reader.readexactly(length))
            seen.append(body["model"])
            tool_lists.append({
                tool["name"]
                for namespace in body["tools"]
                if namespace.get("type") == "namespace" and namespace["name"] == "mcp__agent_todo"
                for tool in namespace["tools"]
            })
            started.set()
            if mode in ("cancel", "timeout"):
                await reader.read()
                return
            if mode == "tool" and not (work / "proof").exists():
                item = dict(type="function_call", id="fc_1", call_id="call_1", name="exec_command",
                            arguments=json.dumps({"cmd": "printf 42 > proof"}))
            else:
                item = dict(type="message", id="msg_1", role="assistant", phase="final_answer",
                            content=[dict(type="output_text", text="42", annotations=[])])
            events = [
                dict(type="response.created", response=dict(id="resp_1", status="in_progress")),
                dict(type="response.output_item.added", output_index=0, item=item),
                dict(type="response.output_item.done", output_index=0, item=item),
                dict(type="response.completed", response=dict(
                    id="resp_1", status="completed", output=[item],
                    usage=dict(input_tokens=10, output_tokens=2, total_tokens=12))),
            ]
            data = "".join("event: " + e["type"] + "\ndata: " + json.dumps(e) + "\n\n"
                           for e in events).encode()
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n"
                         + f"Content-Length: {len(data)}\r\n\r\n".encode() + data)
            await writer.drain()
        finally:
            writer.close()

    async with local_hub(settings) as hub_url, await asyncio.start_server(respond, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        monkeypatch.setattr(app_server, "BASE_URL", f"http://127.0.0.1:{port}/v1")
        a = CodexAppServerAdapter(CodexAdapter(
            codex_bin=binary, hub_url=hub_url, agent_mcp_token=settings.agent_mcp_token,
            write_sandbox="workspace-write"), home)
        task = dict(id="local", permission_mode="workspace-write", model=MODEL, timeout_sec=15)
        h = WorktreeHandle(work, None, None, False)
        ref = {}
        for mode in ("qa", "tool", "cancel", "timeout"):
            started.clear()
            t = asyncio.create_task(a.run(dict(task, timeout_sec=3 if mode=="timeout" else 15),
                h, mode, is_resume=mode=="tool", session_ref=ref if mode=="tool" else {}))
            if mode == "cancel":
                await asyncio.wait_for(started.wait(), 10)
                t.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await t
                print("cancel propagated")
                continue
            result = await t
            print(mode, result.exit_code, result.summary, result.session_ref, len(seen))
            assert started.is_set()
            if mode == "timeout":
                assert result.exit_code == 124
                continue
            assert result.exit_code == 0 and result.summary == "42"
            assert result.session_ref["token_usage"]["last"]["totalTokens"] == 12
            if mode == "tool":
                assert (work / "proof").read_text() == "42"
                assert result.session_ref["thread_id"] == ref["thread_id"]
                assert result.session_ref["item_counts"]["commandExecution"] == 1
            ref = result.session_ref
        assert set(seen) == {MODEL}
        assert all(names == AGENT_TOOLS for names in tool_lists)
        print("Model-facing mcp__agent_todo namespace:", ", ".join(sorted(tool_lists[0])))
