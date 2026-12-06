"""Codex CLI (0.174.0+) adapter supporting `codex exec` and `codex exec resume`."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from ..worktree import WorktreeHandle, is_strictly_readonly
from .base import MAX_SUMMARY_CHARS, ExecutionResult, finalize_summary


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
    ) -> None:
        if write_sandbox not in VALID_WRITE_SANDBOXES:
            raise ValueError(
                f"invalid write_sandbox {write_sandbox!r}; expected one of {sorted(VALID_WRITE_SANDBOXES)}"
            )
        self.codex_bin = codex_bin
        self.hub_url = hub_url.rstrip("/")
        self.agent_mcp_token = agent_mcp_token
        self.write_sandbox = write_sandbox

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
        readonly = is_strictly_readonly(task, handle)
        shared_flags = [
            "--json",
            "-o",
            str(out_file),
            "--skip-git-repo-check",
            "--trust",
            "-c",
            'approval_policy="never"',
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
            if readonly:
                resume_flags.extend(["-c", 'sandbox_mode="read-only"'])
            elif self.write_sandbox == "bypass":
                resume_flags.append("--dangerously-bypass-approvals-and-sandbox")
            else:
                resume_flags.extend(["-c", f'sandbox_mode="{self.write_sandbox}"'])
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
        if readonly:
            exec_flags.extend(["-s", "read-only"])
        elif self.write_sandbox == "bypass":
            exec_flags.append("--dangerously-bypass-approvals-and-sandbox")
        else:
            exec_flags.extend(["-s", self.write_sandbox])
            if self.write_sandbox == "workspace-write":
                if handle.repo_path:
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
            env = {**os.environ, "AGENT_TODO_MCP_TOKEN": self.agent_mcp_token}
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(handle.workdir),
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                out_b, err_b = await proc.communicate()
            except asyncio.CancelledError:
                if proc.returncode is None:
                    proc.terminate()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=5.0)
                    except asyncio.TimeoutError:
                        proc.kill()
                        await proc.wait()
                raise

            rc = proc.returncode if proc.returncode is not None else 1
            stdout_text = out_b.decode(errors="replace")
            stderr_text = err_b.decode(errors="replace")

            thread_id = existing_tid
            last_jsonl_text = ""
            for raw_line in stdout_text.splitlines():
                line = raw_line.strip()
                if not line or not line.startswith("{"):
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(ev, dict):
                    tid = _extract_thread_id(ev)
                    if tid:
                        thread_id = tid
                    txt = _extract_text(ev)
                    if txt:
                        last_jsonl_text = txt

            summary = ""
            if out_file.exists():
                summary = out_file.read_text(encoding="utf-8", errors="replace").strip()
            if not summary:
                summary = last_jsonl_text
            if not summary:
                tail = (stderr_text or stdout_text).strip()
                summary = tail[-MAX_SUMMARY_CHARS:] if tail else ""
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
            )

    async def close(self) -> None:
        return None
