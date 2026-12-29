"""Google Antigravity adapters: subscription-backed `agy` CLI & optional Python SDK."""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections import OrderedDict
from contextlib import AsyncExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator

from shared.agent_plugin import HARNESSES, MCP, mcp_url

from ..progress import iter_stream_lines
from ..worktree import WorktreeHandle, is_strictly_readonly
from .base import (
    MAX_SUMMARY_CHARS,
    ExecutionResult,
    ProgressCallback,
    extract_explicit_verdict,
    finalize_summary,
)
from .environment import build_adapter_environment

SDK_DEFAULT_MODEL = "gemini-4-hydrogen"


def _check_graph_access(task: dict[str, Any]) -> None:
    # CLI modes and SDK tool switches apply to the whole session, not individual paths.
    execution = task.get("_graph_execution")
    if "_graph_execution" in task and not (
        task.get("permission_mode") == "workspace-write"
        and isinstance(execution, dict) and execution.get("server_ops") is True
    ):
        raise PermissionError(
            "Antigravity cannot verify filesystem isolation for an ordinary graph Node "
            "(checkout, output and external files). Refusing to launch."
        )


def _default_sdk_loader() -> dict[str, Any]:
    try:
        from google.antigravity import Agent, LocalAgentConfig
    except ImportError as exc:
        raise RuntimeError(
            "google-antigravity is not installed; install with `uv sync --extra antigravity`"
        ) from exc

    caps_cls = None
    try:
        from google.antigravity import CapabilitiesConfig  # type: ignore[attr-defined]

        caps_cls = CapabilitiesConfig
    except ImportError:
        pass

    builtin_tools = None
    try:
        from google.antigravity import BuiltinTools  # type: ignore[attr-defined]

        builtin_tools = BuiltinTools
    except ImportError:
        pass

    policy_mod = None
    try:
        from google.antigravity import policy  # type: ignore[attr-defined]

        policy_mod = policy
    except ImportError:
        pass

    http_server_cls = None
    try:
        from google.antigravity.types import (  # type: ignore[attr-defined]
            McpStreamableHttpServer,
        )

        http_server_cls = McpStreamableHttpServer
    except ImportError:
        pass

    return {
        "Agent": Agent,
        "LocalAgentConfig": LocalAgentConfig,
        "CapabilitiesConfig": caps_cls,
        "BuiltinTools": builtin_tools,
        "policy": policy_mod,
        "McpStreamableHttpServer": http_server_cls,
    }


def _ensure_git_exclude(handle: WorktreeHandle, pattern: str) -> None:
    if not handle.is_git or handle.repo_path is None:
        return
    exclude_file = handle.repo_path / ".git" / "info" / "exclude"
    if not exclude_file.parent.exists():
        return
    existing = exclude_file.read_text(encoding="utf-8") if exclude_file.exists() else ""
    lines = existing.splitlines()
    if pattern not in lines:
        prefix = "" if (not existing or existing.endswith("\n")) else "\n"
        exclude_file.write_text(
            existing + prefix + pattern + "\n", encoding="utf-8"
        )


def _parse_agy_json(stdout_text: str) -> dict[str, Any] | None:
    stripped = stdout_text.strip()
    if not stripped:
        return None
    try:
        data = json.loads(stripped)
        if isinstance(data, dict):
            return data
    except json.JSONDecodeError:
        pass
    for line in reversed(stripped.splitlines()):
        s = line.strip()
        if not s.startswith("{"):
            continue
        try:
            data = json.loads(s)
            if isinstance(data, dict):
                return data
        except json.JSONDecodeError:
            continue
    return None


class AntigravityCliAdapter:
    """Runs `agy -p` headlessly using the user's Google AI subscription login."""

    name = "antigravity"

    def __init__(
        self,
        *,
        agy_bin: str = "agy",
        hub_url: str,
        agent_mcp_token: str,
        default_model: str | None = None,
        env_passthrough: list[str] | None = None,
    ) -> None:
        self.agy_bin = agy_bin
        self.hub_url = hub_url.rstrip("/")
        self.agent_mcp_token = agent_mcp_token
        self.default_model = default_model
        self.env_passthrough = env_passthrough or []

    def build_command(
        self,
        task: dict[str, Any],
        prompt: str,
        *,
        is_resume: bool,
        session_id: str | None,
        handle: WorktreeHandle | None = None,
    ) -> list[str]:
        _check_graph_access(task)
        if handle is not None:
            readonly = is_strictly_readonly(task, handle)
        else:
            readonly = (
                task.get("permission_mode") == "readonly"
                and task.get("current_stage") != "research"
            )
        mode = "plan" if readonly else "accept-edits"
        cmd = [
            self.agy_bin,
            "-p",
            prompt,
            "--output-format",
            "json",
            "--mode",
            mode,
            "--dangerously-skip-permissions",
        ]
        if (
            handle is not None
            and handle.output_dir is not None
            and handle.output_dir != handle.workdir
            and not readonly
        ):
            cmd.extend(["--add-dir", str(handle.output_dir)])
        model = task.get("model") or self.default_model
        if model:
            cmd.extend(["--model", str(model)])
        if is_resume and session_id:
            cmd.extend(["--conversation", session_id])
        return cmd

    @contextmanager
    def _scoped_mcp_config(self, handle: WorktreeHandle) -> Iterator[None]:
        """Temporarily injects `.agents/mcp_config.json` in workdir without leaking to git."""
        _ensure_git_exclude(handle, ".agents/mcp_config.json")
        agents_dir = handle.workdir / ".agents"
        cfg_path = agents_dir / "mcp_config.json"

        had_dir = agents_dir.exists()
        had_file = cfg_path.exists()
        prev_bytes = cfg_path.read_bytes() if had_file else None

        data: dict[str, Any] = {}
        if prev_bytes:
            try:
                loaded = json.loads(prev_bytes.decode("utf-8"))
                if isinstance(loaded, dict):
                    data = loaded
            except (UnicodeDecodeError, json.JSONDecodeError):
                data = {}

        servers = dict(data.get("mcpServers") or {})
        servers[MCP["name"]] = {
            "disabled": False,
            "headers": {"Authorization": f"Bearer {self.agent_mcp_token}"},
            HARNESSES["antigravity"]["cli_url_key"]: mcp_url(self.hub_url),
        }
        data["mcpServers"] = servers

        agents_dir.mkdir(parents=True, exist_ok=True)
        cfg_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
        try:
            yield
        finally:
            if had_file and prev_bytes is not None:
                cfg_path.write_bytes(prev_bytes)
            else:
                cfg_path.unlink(missing_ok=True)
                if not had_dir and agents_dir.exists():
                    try:
                        agents_dir.rmdir()
                    except OSError:
                        pass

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
        existing_sid = session_ref.get("session_id")
        cmd = self.build_command(
            task,
            prompt,
            is_resume=is_resume,
            session_id=existing_sid,
            handle=handle,
        )
        if on_progress is not None:
            on_progress("antigravity cli started", "lifecycle")
        stdout_lines: list[str] = []
        stderr_tail = bytearray()
        max_tail = 65536
        with self._scoped_mcp_config(handle):
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(handle.workdir),
                env=build_adapter_environment(
                    os.environ,
                    injected={MCP["bearer_token_env_var"]: self.agent_mcp_token},
                    passthrough=self.env_passthrough,
                ),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )

            async def _read_stdout() -> None:
                if proc.stdout is None:
                    return
                async for line in iter_stream_lines(proc.stdout):
                    stdout_lines.append(line)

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
        stdout_text = "\n".join(stdout_lines)
        stderr_text = bytes(stderr_tail).decode(errors="replace")

        envelope = _parse_agy_json(stdout_text)
        session_id = existing_sid
        summary = ""
        if envelope is not None:
            cid = envelope.get("conversation_id")
            if isinstance(cid, str) and cid:
                session_id = cid
            resp = envelope.get("response")
            if isinstance(resp, str) and resp.strip():
                summary = resp.strip()

        if not summary:
            tail = (stderr_text or stdout_text).strip()
            summary = tail[-MAX_SUMMARY_CHARS:] if tail else ""
        verdict = extract_explicit_verdict(summary)
        summary, summary_artifacts = finalize_summary(
            summary, output_dir=handle.output_dir
        )

        ref: dict[str, Any] = {"executor": "antigravity"}
        if session_id:
            ref["session_id"] = session_id

        return ExecutionResult(
            exit_code=rc,
            summary=summary,
            session_ref=ref,
            artifacts=summary_artifacts,
            verdict=verdict,
        )

    async def close(self) -> None:
        return None


@dataclass
class _PooledSession:
    key: tuple[str, str]
    session_id: str
    workdir: str
    permission_mode: str
    model: str
    stack: AsyncExitStack
    agent: Any
    last_used: float


class WarmSessionPool:
    """LRU + TTL cache of live Antigravity `Agent` contexts keyed by (task_id, stage)."""

    def __init__(
        self,
        max_sessions: int = 4,
        idle_ttl_sec: float = 1800.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.max_sessions = max(1, max_sessions)
        self.idle_ttl_sec = idle_ttl_sec
        self._clock = clock or time.monotonic
        self._pool: OrderedDict[tuple[str, str], _PooledSession] = OrderedDict()

    def __len__(self) -> int:
        return len(self._pool)

    async def evict_expired(self) -> int:
        now = self._clock()
        expired_keys = [
            k
            for k, entry in self._pool.items()
            if (now - entry.last_used) > self.idle_ttl_sec
        ]
        for k in expired_keys:
            await self._drop(k)
        return len(expired_keys)

    async def _drop(self, key: tuple[str, str]) -> None:
        entry = self._pool.pop(key, None)
        if entry is not None:
            await entry.stack.aclose()

    async def get_or_create(
        self,
        *,
        key: tuple[str, str],
        session_id: str,
        workdir: str,
        permission_mode: str,
        model: str,
        factory: Callable[[], Any],
        reuse: bool = True,
    ) -> Any:
        await self.evict_expired()
        existing = self._pool.get(key)
        if existing is not None:
            if (
                reuse
                and existing.workdir == workdir
                and existing.permission_mode == permission_mode
                and existing.model == model
            ):
                existing.last_used = self._clock()
                self._pool.move_to_end(key)
                return existing.agent
            await self._drop(key)

        while len(self._pool) >= self.max_sessions:
            oldest_key = next(iter(self._pool))
            await self._drop(oldest_key)

        stack = AsyncExitStack()
        try:
            agent = await stack.enter_async_context(factory())
        except BaseException:
            await stack.aclose()
            raise

        self._pool[key] = _PooledSession(
            key=key,
            session_id=session_id,
            workdir=workdir,
            permission_mode=permission_mode,
            model=model,
            stack=stack,
            agent=agent,
            last_used=self._clock(),
        )
        return agent

    async def close_all(self) -> None:
        for k in list(self._pool.keys()):
            await self._drop(k)


class AntigravityAdapter:
    """API-backed `google-antigravity` Python SDK adapter with warm session pool."""

    name = "antigravity"

    def __init__(
        self,
        *,
        hub_url: str,
        agent_mcp_token: str,
        default_model: str | None = None,
        max_sessions: int = 4,
        idle_ttl_sec: float = 1800.0,
        sdk_loader: Callable[[], dict[str, Any]] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.hub_url = hub_url.rstrip("/")
        self.agent_mcp_token = agent_mcp_token
        self.default_model = default_model or SDK_DEFAULT_MODEL
        self._sdk_loader = sdk_loader or _default_sdk_loader
        self.pool = WarmSessionPool(
            max_sessions=max_sessions,
            idle_ttl_sec=idle_ttl_sec,
            clock=clock,
        )

    def _build_config(
        self,
        sdk: dict[str, Any],
        task: dict[str, Any],
        handle: WorktreeHandle,
        model: str,
    ) -> Any:
        _check_graph_access(task)
        url = mcp_url(self.hub_url)
        headers = {"Authorization": f"Bearer {self.agent_mcp_token}"}
        http_cls = sdk.get("McpStreamableHttpServer")
        if http_cls is not None:
            mcp_server = http_cls(name=MCP["name"], url=url, headers=headers)
        else:
            mcp_server = {
                "type": MCP["transport"],
                "name": MCP["name"],
                "url": url,
                "headers": headers,
            }

        readonly = is_strictly_readonly(task, handle)
        workspaces = [str(handle.workdir)]
        if (
            handle.output_dir is not None
            and handle.output_dir != handle.workdir
            and not readonly
        ):
            workspaces.append(str(handle.output_dir))
        kwargs: dict[str, Any] = {
            "workspaces": workspaces,
            "mcp_servers": [mcp_server],
            "model": model,
            "system_instructions": (
                "You are an AgentTodo worker agent. Follow the prompt and use "
                "the `agent_todo` MCP tools to inspect the task, ask questions if "
                "blocked, and follow the completion protocol for this assignment."
            ),
        }
        caps_cls = sdk.get("CapabilitiesConfig")
        builtin_tools = sdk.get("BuiltinTools")
        if readonly:
            if caps_cls is not None and builtin_tools is not None:
                kwargs["capabilities"] = caps_cls(
                    disabled_tools=[
                        builtin_tools.CREATE_FILE,
                        builtin_tools.EDIT_FILE,
                    ]
                )
        elif caps_cls is not None:
            kwargs["capabilities"] = caps_cls()

        policy_mod = sdk.get("policy")
        if policy_mod is not None and hasattr(policy_mod, "allow_all"):
            kwargs["policies"] = [policy_mod.allow_all()]

        return sdk["LocalAgentConfig"](**kwargs)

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
        # A warm session can skip _build_config entirely.
        _check_graph_access(task)
        sdk = self._sdk_loader()
        tid = task["id"]
        stage = task.get("current_stage") or "execute"
        session_id = session_ref.get("session_id") or f"agy-{tid}-{stage}"
        model = task.get("model") or self.default_model
        permission_mode = task.get("permission_mode") or "workspace-write"

        if on_progress is not None:
            on_progress("antigravity sdk turn started", "lifecycle")

        agent = await self.pool.get_or_create(
            key=(tid, stage),
            session_id=session_id,
            workdir=str(handle.workdir),
            permission_mode=permission_mode,
            model=model,
            reuse=is_resume,
            factory=lambda: sdk["Agent"](
                self._build_config(sdk, task, handle, model)
            ),
        )

        resp = await agent.chat(prompt)
        text_attr = getattr(resp, "text", None)
        if callable(text_attr):
            text = await text_attr()
        elif isinstance(text_attr, str):
            text = text_attr
        else:
            text = str(resp)

        verdict = extract_explicit_verdict(text or "")
        summary, summary_artifacts = finalize_summary(text or "", output_dir=handle.output_dir)
        return ExecutionResult(
            exit_code=0,
            summary=summary,
            session_ref={
                "executor": "antigravity",
                "session_id": session_id,
            },
            artifacts=summary_artifacts,
            verdict=verdict,
        )

    async def close(self) -> None:
        await self.pool.close_all()
