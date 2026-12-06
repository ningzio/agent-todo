"""Worker TOML configuration loader with ${ENV_VAR} expansion."""

from __future__ import annotations

import os
import re
import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _expand_env(val: Any) -> Any:
    if isinstance(val, str):
        def _sub(match: re.Match[str]) -> str:
            var = match.group(1)
            if var not in os.environ:
                raise ValueError(f"environment variable {var!r} referenced in config is not set")
            return os.environ[var]

        return _ENV_RE.sub(_sub, val)
    if isinstance(val, list):
        return [_expand_env(item) for item in val]
    if isinstance(val, dict):
        return {k: _expand_env(v) for k, v in val.items()}
    return val


class WorkerConfig(BaseModel):
    worker_id: str
    name: str | None = None
    hub_url: str
    worker_token: str
    agent_mcp_token: str
    capabilities: list[str] = Field(default_factory=lambda: ["codex"])
    max_concurrency: int = 2
    poll_interval_sec: float = 5.0
    heartbeat_interval_sec: float = 20.0
    progress_interval_sec: float = 15.0
    worktree_root: str = "~/.agent-todo/worktrees"
    scratch_root: str = "~/.agent-todo/scratch"
    auto_push_branch: bool = True
    auto_commit: bool = True
    codex_bin: str = "codex"
    codex_write_sandbox: Literal["danger-full-access", "workspace-write", "bypass"] = (
        "danger-full-access"
    )
    antigravity_mode: Literal["cli", "sdk"] = "cli"
    antigravity_bin: str = "agy"
    antigravity_default_model: str | None = None
    antigravity_max_sessions: int = 4
    antigravity_session_ttl_sec: int = 1800
    repos: dict[str, str] = Field(default_factory=dict)

    @field_validator("hub_url")
    @classmethod
    def _strip_slash(cls, v: str) -> str:
        return v.rstrip("/")

    @field_validator("worktree_root", "scratch_root")
    @classmethod
    def _expand_root(cls, v: str) -> str:
        return str(Path(v).expanduser())

    @field_validator("repos")
    @classmethod
    def _expand_repos(cls, v: dict[str, str]) -> dict[str, str]:
        return {k: str(Path(p).expanduser()) for k, p in v.items()}


def load_worker_config(path: str | Path) -> WorkerConfig:
    raw = tomllib.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    expanded = _expand_env(raw)
    return WorkerConfig.model_validate(expanded)
