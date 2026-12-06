"""Google Antigravity Python SDK adapter with an in-process warm session pool."""

from __future__ import annotations

import time
from collections import OrderedDict
from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any, Callable

from ..worktree import WorktreeHandle
from .base import ExecutionResult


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
    ) -> Any:
        await self.evict_expired()
        existing = self._pool.get(key)
        if existing is not None:
            if (
                existing.workdir == workdir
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
    name = "antigravity"

    def __init__(
        self,
        *,
        hub_url: str,
        agent_mcp_token: str,
        default_model: str = "gemini-4-hydrogen",
        max_sessions: int = 4,
        idle_ttl_sec: float = 1800.0,
        sdk_loader: Callable[[], dict[str, Any]] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.hub_url = hub_url.rstrip("/")
        self.agent_mcp_token = agent_mcp_token
        self.default_model = default_model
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
        mcp_url = f"{self.hub_url}/mcp/agent"
        headers = {"Authorization": f"Bearer {self.agent_mcp_token}"}
        http_cls = sdk.get("McpStreamableHttpServer")
        if http_cls is not None:
            mcp_server = http_cls(name="agent_todo", url=mcp_url, headers=headers)
        else:
            mcp_server = {
                "type": "streamable_http",
                "name": "agent_todo",
                "url": mcp_url,
                "headers": headers,
            }

        kwargs: dict[str, Any] = {
            "workspaces": [str(handle.workdir)],
            "mcp_servers": [mcp_server],
            "model": model,
            "system_instructions": (
                "You are an AgentTodo worker agent. Follow the prompt and use "
                "the `agent_todo` MCP tools to inspect the task, ask questions if "
                "blocked, and submit your stage result when done."
            ),
        }
        caps_cls = sdk.get("CapabilitiesConfig")
        builtin_tools = sdk.get("BuiltinTools")
        if task.get("permission_mode") == "readonly":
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
    ) -> ExecutionResult:
        sdk = self._sdk_loader()
        tid = task["id"]
        stage = task.get("current_stage") or "execute"
        session_id = session_ref.get("session_id") or f"agy-{tid}-{stage}"
        model = task.get("model") or self.default_model
        permission_mode = task.get("permission_mode") or "workspace-write"

        agent = await self.pool.get_or_create(
            key=(tid, stage),
            session_id=session_id,
            workdir=str(handle.workdir),
            permission_mode=permission_mode,
            model=model,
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

        return ExecutionResult(
            exit_code=0,
            summary=(text or "").strip()[:1200],
            session_ref={
                "executor": "antigravity",
                "session_id": session_id,
            },
        )

    async def close(self) -> None:
        await self.pool.close_all()
