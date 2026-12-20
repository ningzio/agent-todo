from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import pytest

from worker.adapters.codex import CodexAdapter
from worker.worktree import WorktreeHandle


def _write_stub(tmp_path: Path, body: str) -> Path:
    stub = tmp_path / "fake_codex.py"
    stub.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    stub.chmod(0o755)
    return stub


async def test_codex_initial_exec_flags_env_and_output(tmp_path, monkeypatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret-sentinel")
    monkeypatch.setenv("HTTP_PROXY", "http://user:secret@proxy.invalid")
    monkeypatch.setenv("XDG_CACHE_HOME", "/tmp/codex-cache")
    monkeypatch.setenv("TASK_NON_SECRET", "allowlisted-sentinel")
    record_file = tmp_path / "call.json"
    stub = _write_stub(
        tmp_path,
        f"""
import json, os, sys
argv = sys.argv[1:]
out_path = argv[argv.index("-o") + 1]
with open(out_path, "w") as f:
    f.write("implemented login and ran pytest")
with open({str(record_file)!r}, "w") as f:
    json.dump({{"argv": argv, "cwd": os.getcwd(), "token": os.environ.get("AGENT_TODO_MCP_TOKEN"), "aws": os.environ.get("AWS_SECRET_ACCESS_KEY"), "proxy": os.environ.get("HTTP_PROXY"), "xdg": os.environ.get("XDG_CACHE_HOME"), "pass": os.environ.get("TASK_NON_SECRET")}}, f)
print(json.dumps({{"type": "thread.started", "thread_id": "th_abc123"}}))
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "done"}}}}))
""",
    )
    workdir = tmp_path / "wt"
    workdir.mkdir()
    handle = WorktreeHandle(workdir=workdir, repo_path=None, branch_name="agent/T-1", is_git=True)
    adapter = CodexAdapter(
        codex_bin=str(stub),
        hub_url="https://todo.ningzio.com/",
        agent_mcp_token="secret-agent-tok",
        env_passthrough=["TASK_NON_SECRET"],
    )
    res = await adapter.run(
        {"id": "T-1", "permission_mode": "workspace-write", "model": "o3"},
        handle,
        "do work",
        is_resume=False,
        session_ref={},
    )
    assert res.exit_code == 0
    assert res.summary == "implemented login and ran pytest"
    assert res.session_ref == {"executor": "codex", "thread_id": "th_abc123"}

    rec = json.loads(record_file.read_text())
    argv = rec["argv"]
    assert argv[0] == "exec"
    assert "-C" in argv and argv[argv.index("-C") + 1] == str(workdir)
    assert "-s" in argv and argv[argv.index("-s") + 1] == "danger-full-access"
    assert "--trust" in argv
    assert 'approval_policy="never"' in argv
    assert 'mcp_servers.agent_todo.default_tools_approval_mode="approve"' in argv
    assert "-m" in argv and argv[argv.index("-m") + 1] == "o3"
    assert "--json" in argv
    assert 'mcp_servers.agent_todo.url="https://todo.ningzio.com/mcp/agent"' in argv
    assert 'mcp_servers.agent_todo.bearer_token_env_var="AGENT_TODO_MCP_TOKEN"' in argv
    assert "secret-agent-tok" not in " ".join(argv)
    assert rec["token"] == "secret-agent-tok"
    assert rec["aws"] is None
    assert rec["proxy"] is None
    assert rec["xdg"] == "/tmp/codex-cache"
    assert rec["pass"] == "allowlisted-sentinel"
    assert rec["cwd"] == str(workdir.resolve())


async def test_codex_resume_omits_cwd_and_sandbox_flags(tmp_path):
    record_file = tmp_path / "resume_call.json"
    stub = _write_stub(
        tmp_path,
        f"""
import json, os, sys
argv = sys.argv[1:]
with open({str(record_file)!r}, "w") as f:
    json.dump({{"argv": argv, "cwd": os.getcwd()}}, f)
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "fixed review notes"}}}}))
""",
    )
    workdir = tmp_path / "wt2"
    workdir.mkdir()
    output_dir = tmp_path / "scratch" / "T-2"
    output_dir.mkdir(parents=True)
    handle = WorktreeHandle(
        workdir=workdir, repo_path=None, branch_name="agent/T-2", is_git=True,
        output_dir=output_dir,
    )
    from worker.prompt import build_prompt
    task = {"id": "T-2", "permission_mode": "workspace-write", "current_stage": "dev"}
    prompt = build_prompt(task, handle, is_resume=True)
    adapter = CodexAdapter(codex_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")

    res = await adapter.run(
        task,
        handle,
        prompt,
        is_resume=True,
        session_ref={"thread_id": "th_prev"},
    )
    assert res.exit_code == 0
    assert res.summary == "fixed review notes"
    assert res.session_ref["thread_id"] == "th_prev"

    rec = json.loads(record_file.read_text())
    argv = rec["argv"]
    assert argv[:2] == ["exec", "resume"]
    assert "-C" not in argv and "-s" not in argv and "--add-dir" not in argv
    assert "--trust" in argv
    assert 'approval_policy="never"' in argv
    assert 'mcp_servers.agent_todo.default_tools_approval_mode="approve"' in argv
    assert 'sandbox_mode="danger-full-access"' in argv
    assert argv[-2:] == ["th_prev", prompt]
    assert str(output_dir) in argv[-1]
    assert rec["cwd"] == str(workdir.resolve())


@pytest.mark.parametrize("error_event", [
    {"type": "turn.failed", "error": {
        "code": "session_turn_limit_exceeded", "message": "Start a new session.",
    }},
    {"type": "error", "message": "session_turn_limit_exceeded"},
    {"type": "error", "code": "session_turn_limit_exceeded", "message": "Start a new session."},
    {"type": "turn.failed", "error": {"code": "session_turn_limit_exceeded"}},
])
async def test_codex_failed_turn_surfaces_final_error_over_stale_output(tmp_path, error_event):
    stub = _write_stub(tmp_path, f"""
import json, sys
argv = sys.argv[1:]
out_path = argv[argv.index("-o") + 1]
with open(out_path, "w") as f:
    f.write("stale assistant output before provider error")
print(json.dumps({{"type": "thread.started", "thread_id": "exhausted-thread"}}))
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "still working"}}}}))
print(json.dumps({error_event!r}))
sys.exit(1)
""")
    handle = WorktreeHandle(workdir=tmp_path, repo_path=None, branch_name=None, is_git=False)
    adapter = CodexAdapter(codex_bin=str(stub), hub_url="http://hub.test", agent_mcp_token="test-token")
    result = await adapter.run(
        {"id": "T-test", "permission_mode": "workspace-write"}, handle, "continue",
        is_resume=False, session_ref={},
    )
    assert result.exit_code == 1
    assert "session_turn_limit_exceeded" in result.summary
    assert "stale assistant output" not in result.summary
    assert result.session_ref["thread_id"] == "exhausted-thread"


def test_codex_sandbox_modes_and_readonly(tmp_path):
    workdir = tmp_path / "wt"
    repo_path = tmp_path / "repo"
    handle = WorktreeHandle(
        workdir=workdir, repo_path=repo_path, branch_name="agent/T-4", is_git=True
    )
    out = tmp_path / "out.txt"

    ro = CodexAdapter(hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")
    ro_cmd = ro.build_command(
        {"id": "T-4", "permission_mode": "readonly"},
        handle,
        "review",
        out_file=out,
        is_resume=False,
        thread_id=None,
    )
    assert "-s" in ro_cmd and ro_cmd[ro_cmd.index("-s") + 1] == "read-only"
    assert "--trust" in ro_cmd and 'approval_policy="never"' in ro_cmd
    assert 'mcp_servers.agent_todo.default_tools_approval_mode="approve"' in ro_cmd

    ws = CodexAdapter(
        hub_url="http://127.0.0.1:8080",
        agent_mcp_token="tok",
        write_sandbox="workspace-write",
    )
    ws_cmd = ws.build_command(
        {"id": "T-4", "permission_mode": "workspace-write"},
        handle,
        "dev",
        out_file=out,
        is_resume=False,
        thread_id=None,
    )
    assert "-s" in ws_cmd and ws_cmd[ws_cmd.index("-s") + 1] == "workspace-write"
    assert "--add-dir" in ws_cmd and ws_cmd[ws_cmd.index("--add-dir") + 1] == str(
        repo_path / ".git"
    )

    bp = CodexAdapter(
        hub_url="http://127.0.0.1:8080",
        agent_mcp_token="tok",
        write_sandbox="bypass",
    )
    bp_exec = bp.build_command(
        {"id": "T-4", "permission_mode": "workspace-write"},
        handle,
        "dev",
        out_file=out,
        is_resume=False,
        thread_id=None,
    )
    bp_resume = bp.build_command(
        {"id": "T-4", "permission_mode": "workspace-write"},
        handle,
        "fix",
        out_file=out,
        is_resume=True,
        thread_id="th-1",
    )
    assert "--dangerously-bypass-approvals-and-sandbox" in bp_exec and "-s" not in bp_exec
    assert "--dangerously-bypass-approvals-and-sandbox" in bp_resume and "-s" not in bp_resume


async def test_codex_cancellation_terminates_subprocess(tmp_path):
    pid_file = tmp_path / "child.pid"
    stub = _write_stub(
        tmp_path,
        f"""
import os, time
open({str(pid_file)!r}, "w").write(str(os.getpid()))
time.sleep(30)
""",
    )
    workdir = tmp_path / "wt3"
    workdir.mkdir()
    handle = WorktreeHandle(workdir=workdir, repo_path=None, branch_name=None, is_git=False)
    adapter = CodexAdapter(codex_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")

    t = asyncio.create_task(
        adapter.run(
            {"id": "T-3", "permission_mode": "readonly"},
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

    # Process should no longer be alive
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_codex_research_and_scratch_tasks_get_writable_sandbox(tmp_path):
    scratch = tmp_path / "scratch" / "T-10"
    scratch.mkdir(parents=True)
    out = tmp_path / "out.txt"

    # Non-repo research task with permission_mode="readonly" gets writable sandbox
    scratch_handle = WorktreeHandle(
        workdir=scratch, repo_path=None, branch_name=None, is_git=False, output_dir=scratch
    )
    adapter = CodexAdapter(hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")
    cmd = adapter.build_command(
        {"id": "T-10", "current_stage": "research", "permission_mode": "readonly"},
        scratch_handle,
        "research",
        out_file=out,
        is_resume=False,
        thread_id=None,
    )
    assert "-s" in cmd and cmd[cmd.index("-s") + 1] == "danger-full-access"
    assert 'mcp_servers.agent_todo.default_tools_approval_mode="approve"' in cmd

    # Repo-attached research task with workspace-write adds output_dir via --add-dir
    repo_wt = tmp_path / "wt" / "T-11-research"
    repo_path = tmp_path / "repo"
    out_dir = tmp_path / "scratch" / "T-11"
    repo_handle = WorktreeHandle(
        workdir=repo_wt,
        repo_path=repo_path,
        branch_name=None,
        is_git=True,
        output_dir=out_dir,
    )
    ws = CodexAdapter(
        hub_url="http://127.0.0.1:8080",
        agent_mcp_token="tok",
        write_sandbox="workspace-write",
    )
    ws_cmd = ws.build_command(
        {"id": "T-11", "current_stage": "research", "permission_mode": "readonly"},
        repo_handle,
        "research repo",
        out_file=out,
        is_resume=False,
        thread_id=None,
    )
    assert "-s" in ws_cmd and ws_cmd[ws_cmd.index("-s") + 1] == "workspace-write"
    add_dirs = [ws_cmd[i + 1] for i, flag in enumerate(ws_cmd) if flag == "--add-dir"]
    assert str(out_dir) in add_dirs


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("sandbox", ["danger-full-access", "workspace-write", "bypass"])
@pytest.mark.parametrize("server_ops", [False, True])
def test_graph_codex_only_uses_worker_sandbox_for_authorized_ops(
    tmp_path, server_ops, sandbox, resume,
):
    handle = WorktreeHandle(
        workdir=tmp_path / "checkout", repo_path=tmp_path / "repo",
        branch_name=None, is_git=True, output_dir=tmp_path / "scratch",
    )
    task = {
        "id": "T-655", "permission_mode": "workspace-write",
        "required_capabilities": ["server-ops"],  # Task routing alone grants nothing.
        "_graph_execution": {
            "node_id": "node:T-655:check", "attempt_id": "attempt-1", "server_ops": server_ops,
        },
    }
    cmd = CodexAdapter(
        hub_url="http://hub.test", agent_mcp_token="tok", write_sandbox=sandbox,
    ).build_command(
        task, handle, "check", out_file=tmp_path / "out",
        is_resume=resume, thread_id="thread" if resume else None,
    )
    assert "--trust" in cmd
    assert "--approve-for-me" not in cmd  # This preset would force workspace-write.
    assert 'mcp_servers.agent_todo.default_tools_approval_mode="approve"' in cmd
    if resume:
        assert cmd[:3] == ["codex", "exec", "resume"]
        assert not {"-s", "-C", "--add-dir"}.intersection(cmd)
    else:
        assert cmd[cmd.index("-C") + 1] == str(handle.workdir)
        add_dirs = [cmd[i + 1] for i, flag in enumerate(cmd) if flag == "--add-dir"]
        if not server_ops:
            assert add_dirs == [str(handle.output_dir)]
        elif sandbox == "workspace-write":
            assert add_dirs == [str(handle.repo_path / ".git"), str(handle.output_dir)]
        else:
            assert not add_dirs
    if not server_ops:
        assert "--dangerously-bypass-approvals-and-sandbox" not in cmd
        assert 'approval_policy="never"' in cmd
        assert not any(arg.startswith("approvals_reviewer=") for arg in cmd)
        assert "sandbox_workspace_write.network_access=false" in cmd
        assert "sandbox_workspace_write.exclude_slash_tmp=true" in cmd
        assert "sandbox_workspace_write.exclude_tmpdir_env_var=true" in cmd
        assert str(handle.repo_path / ".git") not in " ".join(cmd)
        if resume:
            assert 'sandbox_mode="workspace-write"' in cmd
            assert f'sandbox_workspace_write.writable_roots={json.dumps([str(handle.output_dir)])}' in cmd
        else:
            assert cmd[cmd.index("-s") + 1] == "workspace-write"
    elif sandbox == "bypass":
        assert "--dangerously-bypass-approvals-and-sandbox" in cmd
        assert 'approval_policy="never"' in cmd
        assert "-s" not in cmd and not any(arg.startswith("sandbox_mode=") for arg in cmd)
    else:
        assert "--dangerously-bypass-approvals-and-sandbox" not in cmd
        if resume:
            assert f'sandbox_mode="{sandbox}"' in cmd
        else:
            assert cmd[cmd.index("-s") + 1] == sandbox
        assert 'approval_policy="on-request"' in cmd
        assert 'approvals_reviewer="auto_review"' in cmd
        assert 'approval_policy="never"' not in cmd


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("sandbox", ["danger-full-access", "workspace-write", "bypass"])
@pytest.mark.parametrize("repo", [False, True])
async def test_graph_codex_refuses_readonly_before_launch(tmp_path, monkeypatch, repo, sandbox, resume):
    output = tmp_path / "output"
    handle = WorktreeHandle(
        workdir=tmp_path / "checkout" if repo else output,
        repo_path=tmp_path / "repo" if repo else None, branch_name=None,
        is_git=repo, output_dir=output,
    )
    adapter = CodexAdapter(hub_url="http://hub.test", agent_mcp_token="tok", write_sandbox=sandbox)
    task = {
        "id": "T-658", "permission_mode": "readonly", "current_stage": "research",
        "_graph_execution": {"node_id": "n", "attempt_id": "a", "server_ops": True},
    }
    monkeypatch.setattr(asyncio, "create_subprocess_exec", lambda *a, **kw: pytest.fail("launched"))
    with pytest.raises(PermissionError, match="cannot verify filesystem isolation"):
        await adapter.run(task, handle, "review", is_resume=resume, session_ref={"thread_id": "tid"})


async def test_codex_preserves_long_summary_and_spills_oversized_to_disk(tmp_path):
    long_report = "A" * 25_000
    stub = _write_stub(
        tmp_path,
        f"""
import sys
argv = sys.argv[1:]
out_path = argv[argv.index("-o") + 1]
with open(out_path, "w", encoding="utf-8") as f:
    f.write({long_report!r})
""",
    )
    scratch = tmp_path / "scratch_long"
    scratch.mkdir()
    handle = WorktreeHandle(
        workdir=scratch, repo_path=None, branch_name=None, is_git=False, output_dir=scratch
    )
    adapter = CodexAdapter(codex_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")
    res = await adapter.run(
        {"id": "T-12", "current_stage": "research", "permission_mode": "readonly"},
        handle,
        "write report",
        is_resume=False,
        session_ref={},
    )
    assert res.exit_code == 0
    assert len(res.summary) == 25_000
    assert res.summary == long_report
    assert res.artifacts == {}

    # Oversized (> 50_000 chars) spills full output to disk with pointer
    huge_report = "B" * 55_000
    stub_huge = _write_stub(
        tmp_path,
        f"""
import sys
argv = sys.argv[1:]
out_path = argv[argv.index("-o") + 1]
with open(out_path, "w", encoding="utf-8") as f:
    f.write({huge_report!r})
""",
    )
    adapter_huge = CodexAdapter(
        codex_bin=str(stub_huge), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok"
    )
    res_huge = await adapter_huge.run(
        {"id": "T-13", "current_stage": "research", "permission_mode": "readonly"},
        handle,
        "write huge report",
        is_resume=False,
        session_ref={},
    )
    assert res_huge.exit_code == 0
    assert "summary_file" in res_huge.artifacts
    saved_path = Path(res_huge.artifacts["summary_file"])
    assert saved_path.exists()
    assert saved_path.read_text(encoding="utf-8") == huge_report
    assert str(saved_path) in res_huge.summary
    assert str(saved_path) in res_huge.artifacts["output_files"]


async def test_codex_streams_progress_before_exit_and_skips_report_progress(tmp_path):
    gate = tmp_path / "release.flag"
    stub = _write_stub(
        tmp_path,
        f"""
import json, sys, time
from pathlib import Path

def emit(obj):
    print(json.dumps(obj), flush=True)

emit({{"type": "thread.started", "thread_id": "th_stream"}})
emit({{"type": "item.started", "item": {{"type": "command_execution", "command": "ls -la"}}}})
emit({{"type": "item.completed", "item": {{"type": "command_execution", "command": "ls -la", "exit_code": 0}}}})
emit({{"type": "item.started", "item": {{"type": "mcp_tool_call", "server": "agent_todo", "tool": "report_progress"}}}})
emit({{"type": "item.completed", "item": {{"type": "mcp_tool_call", "server": "agent_todo", "tool": "report_progress"}}}})
emit({{"type": "item.completed", "item": {{"type": "reasoning", "text": "checking sqlite cache"}}}})
emit({{"type": "item.completed", "item": {{"type": "file_change", "changes": [{{"path": "a.py"}}, {{"path": "b.py"}}]}}}})
emit({{"type": "item.completed", "item": {{"type": "agent_message", "text": "found 42 feeds"}}}})

while not Path({str(gate)!r}).exists():
    time.sleep(0.02)
""",
    )
    workdir = tmp_path / "wt_stream"
    workdir.mkdir()
    handle = WorktreeHandle(workdir=workdir, repo_path=None, branch_name=None, is_git=False)
    adapter = CodexAdapter(codex_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")

    seen: list[tuple[str, str | None]] = []
    got_agent_msg = asyncio.Event()

    def on_progress(msg: str, kind: str | None) -> None:
        seen.append((msg, kind))
        if kind == "message":
            got_agent_msg.set()

    task = asyncio.create_task(
        adapter.run(
            {"id": "T-5", "permission_mode": "readonly"},
            handle,
            "inspect",
            is_resume=False,
            session_ref={},
            on_progress=on_progress,
        )
    )
    # Events must arrive while subprocess is still blocked on gate
    await asyncio.wait_for(got_agent_msg.wait(), timeout=5.0)
    assert not task.done()
    assert any(k == "lifecycle" and "th_stream" in m for m, k in seen)
    assert any(m == "running: ls -la" and k == "command" for m, k in seen)
    assert any(m == "ran: ls -la" and k == "command" for m, k in seen)
    assert any(m == "thinking: checking sqlite cache" and k == "reasoning" for m, k in seen)
    assert any(m == "edited files: a.py, b.py" and k == "file_change" for m, k in seen)
    assert any(m == "found 42 feeds" and k == "message" for m, k in seen)
    assert not any("report_progress" in m for m, _ in seen)

    gate.write_text("go", encoding="utf-8")
    res = await task
    assert res.exit_code == 0
    assert res.session_ref["thread_id"] == "th_stream"


async def test_codex_handles_oversized_jsonl_line_without_limit_error(tmp_path):
    big_output = "x" * 100_000
    stub = _write_stub(
        tmp_path,
        f"""
import json
print(json.dumps({{"type": "thread.started", "thread_id": "th_big"}}), flush=True)
print(json.dumps({{"type": "item.completed", "item": {{"type": "command_execution", "command": "cat big", "aggregated_output": {big_output!r}, "exit_code": 0}}}}), flush=True)
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "all good"}}}}), flush=True)
""",
    )
    workdir = tmp_path / "wt_big"
    workdir.mkdir()
    handle = WorktreeHandle(workdir=workdir, repo_path=None, branch_name=None, is_git=False)
    adapter = CodexAdapter(codex_bin=str(stub), hub_url="http://127.0.0.1:8080", agent_mcp_token="tok")

    seen: list[tuple[str, str | None]] = []
    res = await adapter.run(
        {"id": "T-6", "permission_mode": "readonly"},
        handle,
        "big",
        is_resume=False,
        session_ref={},
        on_progress=lambda m, k: seen.append((m, k)),
    )
    assert res.exit_code == 0
    assert res.summary == "all good"
    assert any(m == "ran: cat big" for m, _ in seen)
