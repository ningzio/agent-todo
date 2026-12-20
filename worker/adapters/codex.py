"""Codex CLI (0.174.0+) adapter supporting `codex exec` and `codex exec resume`."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
from collections import deque
from pathlib import Path
from typing import Any

from ..progress import iter_stream_lines, one_line
from ..worktree import WorktreeHandle, is_strictly_readonly
from .base import (
    MAX_SUMMARY_CHARS,
    ExecutionResult,
    ProgressCallback,
    extract_explicit_verdict,
    finalize_summary,
)
from .environment import build_adapter_environment


def _extract_thread_id(event: dict[str, Any]) -> str | None:
    for key in ("thread_id", "session_id", "conversation_id"):
        val = event.get(key)
        if isinstance(val, str) and val:
            return val
    for nested_key in ("thread", "session"):
        nested = event.get(nested_key)
        if isinstance(nested, dict):
            tid = nested.get("id")
            if isinstance(tid, str) and tid:
                return tid
    return None


def _extract_error_text(event: dict[str, Any]) -> str | None:
    if event.get("type") in ("error", "turn.failed"):
        error = event.get("error") or event
        if isinstance(error, dict):
            parts = [error.get("code"), error.get("message")]
            text = ": ".join(part.strip() for part in parts if isinstance(part, str) and part.strip())
            if text:
                return text
        elif isinstance(error, str) and error.strip():
            return error.strip()
        message = event.get("message")
        if isinstance(message, str) and message.strip():
            return message.strip()
    return None


def _extract_text(event: dict[str, Any]) -> str | None:
    item = event.get("item")
    if isinstance(item, dict):
        if item.get("type") in ("agent_message", "assistant_message", "message"):
            text = item.get("text")
            if isinstance(text, str) and text.strip():
                return text.strip()
    for key in ("last_message", "text", "message"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def _mcp_tool_label(item: dict[str, Any]) -> tuple[str | None, str | None, str]:
    server = item.get("server") if isinstance(item.get("server"), str) else None
    tool = item.get("tool") if isinstance(item.get("tool"), str) else None
    if server and tool:
        label = f"{server}.{tool}"
    else:
        label = tool or server or "mcp tool"
    return server, tool, one_line(label, 120)


def _extract_progress(event: dict[str, Any]) -> tuple[str, str] | None:
    ev_type = event.get("type")
    if ev_type == "thread.started":
        tid = _extract_thread_id(event)
        msg = f"codex session started ({tid})" if tid else "codex session started"
        return (msg, "lifecycle")

    if ev_type in ("error", "turn.failed"):
        err = event.get("error")
        err_msg = err.get("message") if isinstance(err, dict) else None
        raw = err_msg or event.get("message") or ""
        clean = one_line(str(raw), 180)
        return (f"error: {clean}", "error") if clean else ("codex turn failed", "error")

    item = event.get("item")
    if not isinstance(item, dict):
        return None
    item_type = item.get("type")

    if ev_type == "item.started":
        if item_type == "command_execution":
            cmd = one_line(str(item.get("command") or ""), 140)
            return (f"running: {cmd}", "command") if cmd else ("running command", "command")
        if item_type == "mcp_tool_call":
            server, tool, label = _mcp_tool_label(item)
            if server == "agent_todo" and tool == "report_progress":
                return None
            return (f"calling tool: {label}", "tool")
        if item_type == "web_search":
            q = one_line(str(item.get("query") or ""), 140)
            return (f"searching: {q}", "tool") if q else ("web search", "tool")
        return None

    if ev_type == "item.completed":
        if item_type in ("agent_message", "assistant_message", "message"):
            txt = one_line(str(item.get("text") or ""), 180)
            return (txt, "message") if txt else None
        if item_type == "reasoning":
            txt = one_line(str(item.get("text") or ""), 180)
            return (f"thinking: {txt}", "reasoning") if txt else None
        if item_type == "command_execution":
            cmd = one_line(str(item.get("command") or ""), 120)
            rc = item.get("exit_code")
            if rc is not None and rc != 0:
                return (
                    f"command failed (exit {rc}): {cmd}" if cmd else f"command failed (exit {rc})",
                    "command",
                )
            return (f"ran: {cmd}", "command") if cmd else None
        if item_type == "file_change":
            changes = item.get("changes")
            paths: list[str] = []
            if isinstance(changes, list):
                for ch in changes:
                    if isinstance(ch, dict) and isinstance(ch.get("path"), str):
                        paths.append(ch["path"])
            if paths:
                shown = ", ".join(paths[:3])
                if len(paths) > 3:
                    shown += f" (+{len(paths) - 3} more)"
                return (f"edited files: {one_line(shown, 160)}", "file_change")
            return ("edited files", "file_change")
        if item_type == "mcp_tool_call":
            server, tool, label = _mcp_tool_label(item)
            if server == "agent_todo" and tool == "report_progress":
                return None
            if item.get("status") == "failed" or item.get("error"):
                return (f"tool failed: {label}", "error")
            return (f"called tool: {label}", "tool")
        if item_type == "todo_list":
            items = item.get("items")
            if isinstance(items, list) and items:
                done = sum(1 for it in items if isinstance(it, dict) and it.get("completed"))
                return (f"checklist: {done}/{len(items)} done", "plan")
            return None
        if item_type == "error":
            msg = one_line(str(item.get("message") or item.get("text") or ""), 180)
            return (f"error: {msg}", "error") if msg else None

    return None


VALID_WRITE_SANDBOXES = {"danger-full-access", "workspace-write", "bypass"}


class CodexAdapter:
    name = "codex"

    def __init__(
        self,
        *,
        codex_bin: str = "codex",
        hub_url: str,
        agent_mcp_token: str,
        write_sandbox: str = "danger-full-access",
        env_passthrough: list[str] | None = None,
    ) -> None:
        if write_sandbox not in VALID_WRITE_SANDBOXES:
            raise ValueError(
                f"invalid write_sandbox {write_sandbox!r}; expected one of {sorted(VALID_WRITE_SANDBOXES)}"
            )
        self.codex_bin = codex_bin
        self.hub_url = hub_url.rstrip("/")
        self.agent_mcp_token = agent_mcp_token
        self.write_sandbox = write_sandbox
        self.env_passthrough = env_passthrough or []

    def build_command(
        self,
        task: dict[str, Any],
        handle: WorktreeHandle,
        prompt: str,
        *,
        out_file: Path,
        is_resume: bool,
        thread_id: str | None,
    ) -> list[str]:
        mcp_url = f"{self.hub_url}/mcp/agent"
        execution = task.get("_graph_execution")
        if "_graph_execution" in task and task.get("permission_mode") != "workspace-write":
            # Both built-in restricted modes still allow reads outside the checkout.
            raise PermissionError(
                "Codex cannot verify filesystem isolation for a read-only graph Node "
                "(external files remain readable). Refusing to launch."
            )
        server_ops = isinstance(execution, dict) and execution.get("server_ops") is True
        confined = "_graph_execution" in task and not server_ops
        sandbox_mode = "read-only" if is_strictly_readonly(task, handle) else self.write_sandbox
        policy_flags = ["-c", 'approval_policy="never"']
        if confined:
            sandbox_mode = "workspace-write"
            # Override additional roots inherited from the worker's CLI configuration.
            # Fresh exec uses --add-dir. Resume accepts the equivalent config only.
            roots = []
            if is_resume and thread_id and handle.output_dir and handle.output_dir != handle.workdir:
                roots.append(str(handle.output_dir))
            policy_flags.extend([
                "-c", "sandbox_workspace_write.network_access=false",
                "-c", "sandbox_workspace_write.exclude_slash_tmp=true",
                "-c", "sandbox_workspace_write.exclude_tmpdir_env_var=true",
                "-c", f"sandbox_workspace_write.writable_roots={json.dumps(roots)}",
            ])
        elif server_ops and sandbox_mode != "bypass":
            policy_flags = [
                "-c", 'approval_policy="on-request"',
                "-c", 'approvals_reviewer="auto_review"',
            ]
        shared_flags = [
            "--json",
            "-o",
            str(out_file),
            "--skip-git-repo-check",
            "--trust",
            *policy_flags,
            "-c",
            f"mcp_servers.agent_todo.url={json.dumps(mcp_url)}",
            "-c",
            'mcp_servers.agent_todo.bearer_token_env_var="AGENT_TODO_MCP_TOKEN"',
            "-c",
            'mcp_servers.agent_todo.default_tools_approval_mode="approve"',
        ]
        if task.get("model"):
            shared_flags.extend(["-m", str(task["model"])])

        if is_resume and thread_id:
            # Note: `codex exec resume` does NOT accept `-C`, `-s`, or `--add-dir`;
            # cwd is passed via Popen and sandbox is configured via `-c` (or bypass).
            resume_flags: list[str] = []
            if sandbox_mode == "bypass":
                resume_flags.append("--dangerously-bypass-approvals-and-sandbox")
            else:
                resume_flags.extend(["-c", f'sandbox_mode="{sandbox_mode}"'])
            return [
                self.codex_bin,
                "exec",
                "resume",
                *shared_flags,
                *resume_flags,
                thread_id,
                prompt,
            ]

        exec_flags = ["-C", str(handle.workdir)]
        if sandbox_mode == "bypass":
            exec_flags.append("--dangerously-bypass-approvals-and-sandbox")
        else:
            exec_flags.extend(["-s", sandbox_mode])
            if sandbox_mode == "workspace-write":
                if handle.repo_path and not confined:
                    exec_flags.extend(["--add-dir", str(handle.repo_path / ".git")])
                if handle.output_dir and handle.output_dir != handle.workdir:
                    exec_flags.extend(["--add-dir", str(handle.output_dir)])

        return [
            self.codex_bin,
            "exec",
            *exec_flags,
            *shared_flags,
            prompt,
        ]

    async def run(
        self,
        task: dict[str, Any],
        handle: WorktreeHandle,
        prompt: str,
        *,
        is_resume: bool,
        session_ref: dict[str, Any],
        on_progress: ProgressCallback | None = None,
    ) -> ExecutionResult:
        existing_tid = session_ref.get("thread_id")
        with tempfile.TemporaryDirectory(prefix="agent-todo-codex-") as tmpdir:
            out_file = Path(tmpdir) / "last_message.txt"
            cmd = self.build_command(
                task,
                handle,
                prompt,
                out_file=out_file,
                is_resume=is_resume,
                thread_id=existing_tid,
            )
            env = build_adapter_environment(
                os.environ,
                injected={"AGENT_TODO_MCP_TOKEN": self.agent_mcp_token},
                passthrough=self.env_passthrough,
            )
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(handle.workdir),
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )

            thread_id = existing_tid
            last_jsonl_text = ""
            last_error_text = ""
            stdout_tail: deque[str] = deque()
            stdout_tail_chars = 0
            stderr_tail = bytearray()
            max_tail = 65536

            async def _read_stdout() -> None:
                nonlocal thread_id, last_jsonl_text, last_error_text, stdout_tail_chars
                if proc.stdout is None:
                    return
                async for raw_line in iter_stream_lines(proc.stdout):
                    stdout_tail.append(raw_line)
                    stdout_tail_chars += len(raw_line) + 1
                    while stdout_tail and stdout_tail_chars > max_tail:
                        dropped = stdout_tail.popleft()
                        stdout_tail_chars -= len(dropped) + 1

                    line = raw_line.strip()
                    if not line or not line.startswith("{"):
                        continue
                    try:
                        ev = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(ev, dict):
                        continue
                    tid = _extract_thread_id(ev)
                    if tid:
                        thread_id = tid
                    txt = _extract_text(ev)
                    if txt:
                        last_jsonl_text = txt
                    error_text = _extract_error_text(ev)
                    if error_text:
                        last_error_text = error_text
                    if on_progress is not None:
                        prog = _extract_progress(ev)
                        if prog is not None:
                            on_progress(prog[0], prog[1])

            async def _read_stderr() -> None:
                if proc.stderr is None:
                    return
                while True:
                    chunk = await proc.stderr.read(65536)
                    if not chunk:
                        break
                    stderr_tail.extend(chunk)
                    if len(stderr_tail) > max_tail:
                        del stderr_tail[:-max_tail]

            stdout_task = asyncio.create_task(_read_stdout())
            stderr_task = asyncio.create_task(_read_stderr())
            try:
                await asyncio.gather(stdout_task, stderr_task)
                await proc.wait()
            except asyncio.CancelledError:
                for rt in (stdout_task, stderr_task):
                    rt.cancel()
                await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
                if proc.returncode is None:
                    proc.terminate()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=5.0)
                    except asyncio.TimeoutError:
                        proc.kill()
                        await proc.wait()
                raise

            rc = proc.returncode if proc.returncode is not None else 1
            stdout_text = "\n".join(stdout_tail)
            stderr_text = bytes(stderr_tail).decode(errors="replace")

            summary = ""
            if out_file.exists():
                summary = out_file.read_text(encoding="utf-8", errors="replace").strip()
            if rc != 0 and last_error_text:
                # A final provider error must survive stale assistant output
                # and last_message.txt so the Hub can choose a safe retry.
                summary = last_error_text
            if not summary:
                summary = last_jsonl_text
            if not summary:
                tail = (stderr_text or stdout_text).strip()
                summary = tail[-MAX_SUMMARY_CHARS:] if tail else ""
            verdict = extract_explicit_verdict(summary)
            summary, summary_artifacts = finalize_summary(
                summary, output_dir=handle.output_dir
            )

            ref: dict[str, Any] = {"executor": "codex"}
            if thread_id:
                ref["thread_id"] = thread_id

            return ExecutionResult(
                exit_code=rc,
                summary=summary,
                session_ref=ref,
                artifacts=summary_artifacts,
                verdict=verdict,
            )

    async def close(self) -> None:
        return None
