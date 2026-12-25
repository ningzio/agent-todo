"""Codex experimental app-server adapter with fail-closed RPC handling."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

from .base import ExecutionResult, ProgressCallback, extract_explicit_verdict, finalize_summary
from .codex_rpc import Connection, ProtocolError, Turn, reap
from .environment import build_adapter_environment
from ..worktree import WorktreeHandle, is_strictly_readonly

SUPPORTED_CODEX_VERSION = "0.174.0"


class CodexAppServerAdapter:
    """Run one app-server process and one thread for each task attempt."""

    name = "keyruo"

    def __init__(self, *, codex_bin: str = "codex", hub_url: str,
                 agent_mcp_token: str, provider: str = "keyruo",
                 provider_base_url: str | None = None,
                 model: str = "gpt-6.3-astra", write_sandbox: str = "danger-full-access",
                 env_passthrough: list[str] | None = None,
                 expected_version: str = SUPPORTED_CODEX_VERSION,
                 codex_home: str | None = None) -> None:
        if model != "gpt-6.3-astra":
            raise ValueError("keyruo app-server only supports gpt-6.3-astra")
        if write_sandbox not in {"danger-full-access", "workspace-write"}:
            raise ValueError("app-server supports danger-full-access or workspace-write")
        self.codex_bin, self.hub_url = codex_bin, hub_url.rstrip("/")
        self.agent_mcp_token, self.provider = agent_mcp_token, provider
        self.provider_base_url, self.model = provider_base_url, model
        self.write_sandbox, self.env_passthrough = write_sandbox, env_passthrough or []
        self.expected_version, self.codex_home = expected_version, codex_home

    def build_command(self) -> list[str]:
        cmd = [self.codex_bin, "app-server", "--stdio", "--strict-config"]
        if self.provider_base_url:
            cmd += ["-c", f"model_providers.{self.provider}.name={json.dumps(self.provider)}",
                    "-c", f"model_providers.{self.provider}.base_url={json.dumps(self.provider_base_url)}",
                    "-c", f"model_provider={json.dumps(self.provider)}"]
        return cmd

    def _params(self, task: dict[str, Any], handle: WorktreeHandle) -> dict[str, Any]:
        mode = "read-only" if is_strictly_readonly(task, handle) else self.write_sandbox
        roots = [str(handle.workdir.resolve())]
        if handle.output_dir and handle.output_dir.resolve() != handle.workdir.resolve():
            roots.append(str(handle.output_dir.resolve()))
        config = {"sandbox_workspace_write": {"network_access": False,
            "exclude_slash_tmp": True, "exclude_tmpdir_env_var": True,
            "writable_roots": roots if mode == "workspace-write" else []}}
        return {"model": self.model, "modelProvider": self.provider,
                "cwd": str(handle.workdir.resolve()), "approvalPolicy": "never",
                "approvalsReviewer": "user", "sandbox": mode, "config": config}

    async def run(self, task: dict[str, Any], handle: WorktreeHandle, prompt: str, *,
                  is_resume: bool, session_ref: dict[str, Any],
                  on_progress: ProgressCallback | None = None) -> ExecutionResult:
        if task.get("model") and task["model"] != self.model:
            return ExecutionResult(2, "keyruo app-server refuses unsupported model")
        if is_resume and not session_ref.get("thread_id"):
            return ExecutionResult(2, "keyruo app-server resume requires thread_id")
        env = build_adapter_environment(os.environ,
            injected={"AGENT_TODO_MCP_TOKEN": self.agent_mcp_token},
            passthrough=self.env_passthrough)
        if self.codex_home:
            env["CODEX_HOME"] = self.codex_home
        proc = None
        turn = Turn(on_progress)
        try:
            proc = await asyncio.create_subprocess_exec(*self.build_command(),
                cwd=str(handle.workdir), env=env, stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                start_new_session=True)
            conn = Connection(proc, turn)
            params = self._params(task, handle)
            if is_resume:
                params = {"threadId": session_ref["thread_id"], **params}
            await conn.run(params, prompt)
            summary = turn.text.strip() or turn.error or "codex app-server completed without a message"
            rc = 0 if turn.status == "completed" and not turn.error else (130 if turn.status == "interrupted" else 1)
            ref = {"executor": self.name, "thread_id": turn.thread_id, "app_server": True,
                   "codex_version": self.expected_version, "token_usage": turn.usage,
                   "item_counts": dict(turn.counts)}
            summary, artifacts = finalize_summary(summary, output_dir=handle.output_dir)
            return ExecutionResult(rc, summary, ref, artifacts, verdict=extract_explicit_verdict(summary))
        except (ProtocolError, asyncio.TimeoutError, json.JSONDecodeError) as exc:
            return ExecutionResult(1, f"codex app-server failed: {str(exc)}",
                {"executor": self.name, "app_server": True, "codex_version": self.expected_version})
        finally:
            if proc is not None:
                await reap(proc)

    async def close(self) -> None:
        return None
