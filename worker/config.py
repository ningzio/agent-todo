"""Worker TOML configuration loader with ${ENV_VAR} expansion."""

from __future__ import annotations

import os
import re
import tomllib
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

from pydantic import BaseModel, Field, field_validator, model_validator

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def validate_loopback_webhook_url(url: str) -> str:
    """Ensure cue_webhook_url targets loopback only and embeds no credentials."""
    cleaned = url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("cue_webhook_url must use http or https scheme")
    if parsed.username or parsed.password:
        raise ValueError("cue_webhook_url must not contain embedded credentials")
    host = (parsed.hostname or "").lower()
    if host not in _LOOPBACK_HOSTS:
        raise ValueError(
            f"cue_webhook_url host {host!r} is not loopback "
            "(allowed: 127.0.0.1, localhost, ::1)"
        )
    return cleaned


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
    agent_mcp_token: str | None = None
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
    # Cue trigger-and-monitor configuration (T-124)
    cue_webhook_url: str | None = None
    cue_webhook_token: str | None = None
    cue_webhook_ca_bundle: str | None = None
    cue_webhook_verify_tls: bool = True
    cue_dispatch_timeout_sec: float = Field(default=15.0, gt=0)
    cue_dispatch_max_retries: int = Field(default=2, ge=0)
    cue_ack_timeout_sec: float = Field(default=120.0, ge=0)
    cue_idle_timeout_sec: float = Field(default=600.0, ge=0)
    cue_state_poll_interval_sec: float = Field(default=5.0, gt=0)
    cue_worktree_mode: Literal["disabled", "shared"] = "disabled"
    cue_inflight_state_path: str = "~/.agent-todo/cue-inflight.json"
    repos: dict[str, str] = Field(default_factory=dict)

    @field_validator("hub_url")
    @classmethod
    def _strip_slash(cls, v: str) -> str:
        return v.rstrip("/")

    @field_validator("worktree_root", "scratch_root", "cue_inflight_state_path", mode="after")
    @classmethod
    def _expand_root(cls, v: str) -> str:
        return str(Path(v).expanduser())

    @field_validator("cue_webhook_token")
    @classmethod
    def _normalize_optional_token(cls, v: str | None) -> str | None:
        if v is None:
            return None
        cleaned = v.strip()
        return cleaned or None

    @field_validator("cue_webhook_ca_bundle")
    @classmethod
    def _expand_optional_path(cls, v: str | None) -> str | None:
        if v is None:
            return None
        cleaned = v.strip()
        return str(Path(cleaned).expanduser()) if cleaned else None

    @field_validator("cue_webhook_url")
    @classmethod
    def _validate_cue_webhook_url(cls, v: str | None) -> str | None:
        if v is None:
            return None
        cleaned = v.strip()
        if not cleaned:
            return None
        return validate_loopback_webhook_url(cleaned)

    @field_validator("repos")
    @classmethod
    def _expand_repos(cls, v: dict[str, str]) -> dict[str, str]:
        return {k: str(Path(p).expanduser()) for k, p in v.items()}

    @model_validator(mode="after")
    def _validate_executor_requirements(self) -> "WorkerConfig":
        self.worktree_root = str(Path(self.worktree_root).expanduser())
        self.scratch_root = str(Path(self.scratch_root).expanduser())
        self.cue_inflight_state_path = str(Path(self.cue_inflight_state_path).expanduser())
        caps = set(self.capabilities)
        if caps & {"codex", "antigravity"}:
            if not (self.agent_mcp_token and self.agent_mcp_token.strip()):
                raise ValueError(
                    "agent_mcp_token is required when capabilities include "
                    "'codex' or 'antigravity'"
                )
        if "cue" in caps:
            if not self.cue_webhook_url:
                raise ValueError(
                    "cue_webhook_url is required when capabilities include 'cue'"
                )
        return self


def load_worker_config(path: str | Path) -> WorkerConfig:
    raw = tomllib.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    expanded = _expand_env(raw)
    return WorkerConfig.model_validate(expanded)
