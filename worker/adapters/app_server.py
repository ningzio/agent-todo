"""Opt-in Codex app-server transport. Each attempt owns its process group."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from ..worktree import WorktreeHandle, is_strictly_readonly
from .base import ExecutionResult, ProgressCallback, extract_explicit_verdict, finalize_summary
from .codex import CodexAdapter
from .codex_rpc import SUPPORTED_VERSION, Connection, ProtocolError, Turn
from .environment import build_adapter_environment

log = logging.getLogger(__name__)
MODEL = "gpt-6.3-astra"
BASE_URL = "https://api.keyruo.com/v1"


class CodexAppServerAdapter:
    name = "codex"

    def __init__(self, cli: CodexAdapter, home: Path):
        self.cli = cli
        self.home = home.resolve()
        if (not home.is_absolute() or not self.home.is_dir()
                or self.home == (Path.home() / ".codex").resolve()):
            raise ValueError("keyruo requires an isolated absolute Codex home")

    def command(self) -> list[str]:
        settings = {
            "model_provider": "keyruo",
            "model_providers.keyruo.name": "keyruo",
            "model_providers.keyruo.base_url": BASE_URL,
            "model_providers.keyruo.wire_api": "responses",
            "model_providers.keyruo.request_max_retries": 0,
            "model_providers.keyruo.stream_max_retries": 0,
            "mcp_servers.agent_todo.url": self.cli.hub_url + "/mcp/agent",
            "mcp_servers.agent_todo.bearer_token_env_var": "AGENT_TODO_MCP_TOKEN",
            "mcp_servers.agent_todo.default_tools_approval_mode": "approve",
        }
        args = [self.cli.codex_bin, "app-server", "--stdio", "--strict-config"]
        for key, value in settings.items():
            args.extend(["-c", f"{key}={json.dumps(value)}"])
        return args

    def params(self, task: dict[str, Any], handle: WorktreeHandle) -> dict[str, Any]:
        graph = "_graph_execution" in task
        if graph and task.get("permission_mode") != "workspace-write":
            raise PermissionError("Codex cannot verify filesystem isolation for read-only graph Nodes")
        execution = task.get("_graph_execution")
        ops = isinstance(execution, dict) and execution.get("server_ops") is True
        confined = graph and not ops
        mode = "read-only" if is_strictly_readonly(task, handle) else self.cli.write_sandbox
        if confined:
            mode = "workspace-write"
        review = ops and mode != "bypass"
        roots = []
        if mode == "workspace-write":
            if handle.repo_path and not confined:
                roots.append(str(handle.repo_path.resolve() / ".git"))
            if handle.output_dir and handle.output_dir != handle.workdir:
                roots.append(str(handle.output_dir.resolve()))
        return {
            "model": MODEL, "modelProvider": "keyruo", "cwd": str(handle.workdir.resolve()),
            "approvalPolicy": "on-request" if review else "never",
            "approvalsReviewer": "auto_review" if review else "user",
            "sandbox": "danger-full-access" if mode == "bypass" else mode,
            "config": {"sandbox_workspace_write": {
                "network_access": False, "exclude_slash_tmp": confined,
                "exclude_tmpdir_env_var": confined, "writable_roots": roots,
            }},
        }

    async def run(
        self, task: dict[str, Any], handle: WorktreeHandle, prompt: str, *,
        is_resume: bool, session_ref: dict[str, Any], on_progress: ProgressCallback | None = None,
    ) -> ExecutionResult:
        params = self.params(task, handle)
        if task.get("model") != MODEL:
            return ExecutionResult(2, "keyruo requires gpt-6.3-astra")
        if is_resume:
            if (session_ref.get("provider") != "keyruo" or not session_ref.get("thread_id")
                    or session_ref.get("task_id") != task["id"]
                    or session_ref.get("stage") != task.get("current_stage")):
                return ExecutionResult(2, "incompatible keyruo session")
            params.update(threadId=session_ref["thread_id"], excludeTurns=True)
        env = build_adapter_environment(
            os.environ, injected={"AGENT_TODO_MCP_TOKEN": self.cli.agent_mcp_token,
                                  "CODEX_HOME": str(self.home)},
            passthrough=self.cli.env_passthrough,
        )
        if any(self.home.is_relative_to(path.resolve())
               for path in (handle.workdir, handle.output_dir) if path):
            return ExecutionResult(2, "pilot home must be outside task directories")
        started = time.monotonic()
        turn = Turn(on_progress)
        error = ""
        rc = 1
        try:
            deadline = None if "_graph_execution" in task else float(task.get("timeout_sec") or 3600)
            async with asyncio.timeout(deadline):
                proc = await asyncio.create_subprocess_exec(
                    *self.command(), cwd=handle.workdir, env=env, start_new_session=True,
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL, limit=16 * 1024 * 1024,
                )
                conn = Connection(proc, turn)
                try:
                    await conn.run(params, prompt)
                finally:
                    await conn.close()
            if turn.status == "interrupted":
                rc, error = 130, "codex turn interrupted"
            elif turn.error:
                error = turn.error
            elif turn.status == "completed" and turn.text.strip():
                rc = 0
            else:
                error = "codex app-server missing final message"
        except TimeoutError:
            rc, error = 124, "codex app-server timed out"
        except ProtocolError as exc:
            error = str(exc)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            error = "codex app-server transport or protocol error"
        finally:
            elapsed = round(time.monotonic() - started, 3)
            log.info("app-server task=%s thread=%s turn=%s status=%s seconds=%s usage=%s items=%s",
                     task["id"], turn.thread_id, turn.turn_id, turn.status or "aborted",
                     elapsed, turn.usage, dict(turn.counts))
        ref = {"executor": self.name, "provider": "keyruo", "task_id": task["id"],
               "stage": task.get("current_stage"), "codex_version": SUPPORTED_VERSION,
               "turn_id": turn.turn_id, "token_usage": turn.usage,
               "elapsed_sec": elapsed, "item_counts": dict(turn.counts)}
        if turn.thread_id:
            ref["thread_id"] = turn.thread_id
        summary, artifacts = finalize_summary(error or turn.text, output_dir=handle.output_dir)
        return ExecutionResult(rc, summary, ref, artifacts,
                               verdict=extract_explicit_verdict(turn.text) if rc == 0 else None)

    async def close(self) -> None:
        # WorkerDaemon cancels/awaits each run before closing the adapters.
        pass


class CodexPilot:
    """Keep one Codex claim pool. Never replay a failed attempt on another provider."""

    name = "codex"

    def __init__(self, app: CodexAppServerAdapter, task_ids: list[str]):
        self.app = app
        self.task_ids = frozenset(task_ids)

    def selected(self, task: dict[str, Any]) -> bool:
        return task["id"] in self.task_ids and task.get("model") == MODEL

    async def run(
        self, task: dict[str, Any], handle: WorktreeHandle, prompt: str, *,
        is_resume: bool, session_ref: dict[str, Any], on_progress: ProgressCallback | None = None,
    ) -> ExecutionResult:
        selected = self.selected(task) and (
            not is_resume or session_ref.get("provider") == "keyruo"
        )
        adapter = self.app if selected else self.app.cli
        return await adapter.run(task, handle, prompt, is_resume=is_resume,
                                 session_ref=session_ref, on_progress=on_progress)

    async def close(self) -> None:
        await self.app.close()
        await self.app.cli.close()
