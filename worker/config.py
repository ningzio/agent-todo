"""Worker TOML configuration loader with ${ENV_VAR} expansion."""

from __future__ import annotations

import os
import re
import tomllib
from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import urlparse

from pydantic import BaseModel, Field, field_validator, model_validator

from .adapters.environment import validate_environment_variable_names

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def validate_cue_webhook_url(url: str) -> str:
    """Ensure cue_webhook_url uses HTTP(S), has a host, and embeds no credentials."""
    cleaned = url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("cue_webhook_url must use http or https scheme")
    if parsed.username or parsed.password:
        raise ValueError("cue_webhook_url must not contain embedded credentials")
    if not parsed.hostname:
        raise ValueError("cue_webhook_url must contain a host")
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
    max_concurrency: int = Field(default=2, gt=0)
    executor_concurrency: dict[str, Annotated[int, Field(strict=True, gt=0)]] = Field(
        default_factory=dict
    )
    global_concurrency: int | None = Field(default=None, gt=0)
    poll_interval_sec: float = 5.0
    heartbeat_interval_sec: float = 20.0
    progress_interval_sec: float = 15.0
    drain_marker_path: str | None = Field(
        default="~/.agent-todo/worker.drain", validate_default=True
    )
    drain_timeout_sec: int = Field(default=3600, ge=0)
    worktree_root: str = "~/.agent-todo/worktrees"
    scratch_root: str = "~/.agent-todo/scratch"
    terminal_cleanup_enabled: bool = True
    cleanup_interval_sec: float = Field(default=60.0, gt=0)
    cleanup_batch_size: int = Field(default=10, gt=0)
    disk_warning_percent: float = Field(default=85.0, gt=0, le=100)
    auto_push_branch: bool = True
    auto_commit: bool = True
    codex_bin: str = "codex"
    codex_provider: Literal["exec", "keyruo"] = "exec"
    keyruo_codex_home: Path | None = None
    keyruo_task_ids: list[str] = Field(default_factory=list)
    codex_write_sandbox: Literal["danger-full-access", "workspace-write", "bypass"] = (
        "danger-full-access"
    )
    antigravity_mode: Literal["cli", "sdk"] = "cli"
    antigravity_bin: str = "agy"
    antigravity_default_model: str | None = None
    adapter_env_passthrough: dict[str, list[str]] = Field(
        default_factory=lambda: {"codex": [], "antigravity": []}
    )
    antigravity_max_sessions: int = 4
    antigravity_session_ttl_sec: int = 1800
    # Cue trigger-and-monitor configuration (T-124)
    cue_webhook_url: str | None = None
    cue_webhook_token: str | None = None
    cue_webhook_ca_bundle: str | None = None
    cue_webhook_verify_tls: bool = True
    cue_dispatch_timeout_sec: float = Field(default=15.0, gt=0)
    cue_dispatch_max_retries: int = Field(default=2, ge=0)
    cue_ack_timeout_sec: float = Field(default=300.0, ge=0)
    cue_idle_timeout_sec: float = Field(default=600.0, ge=0)
    cue_state_poll_interval_sec: float = Field(default=5.0, gt=0)
    cue_worktree_mode: Literal["disabled", "shared"] = "disabled"
    cue_inflight_state_path: str = "~/.agent-todo/cue-inflight.json"
    repos: dict[str, str] = Field(default_factory=dict)

    @property
    def concurrency_limit(self) -> int:
        """Effective machine ceiling; legacy configs retain their shared pool."""
        if self.executor_concurrency:
            total = sum(self.executor_concurrency.values())
            if self.global_concurrency is not None:
                return min(self.global_concurrency, total)
            return total
        if self.global_concurrency is not None:
            return self.global_concurrency
        return self.max_concurrency

    @field_validator("hub_url")
    @classmethod
    def _strip_slash(cls, v: str) -> str:
        return v.rstrip("/")

    @field_validator("worktree_root", "scratch_root", "cue_inflight_state_path", mode="after")
    @classmethod
    def _expand_root(cls, v: str) -> str:
        return str(Path(v).expanduser())

    @field_validator("drain_marker_path")
    @classmethod
    def _expand_drain_marker_path(cls, v: str | None) -> str | None:
        return str(Path(v).expanduser()) if v else None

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
        return validate_cue_webhook_url(cleaned)

    @field_validator("repos")
    @classmethod
    def _expand_repos(cls, v: dict[str, str]) -> dict[str, str]:
        return {k: str(Path(p).expanduser()) for k, p in v.items()}

    @field_validator("adapter_env_passthrough")
    @classmethod
    def _validate_adapter_env_passthrough(cls, value: dict[str, list[str]]) -> dict[str, list[str]]:
        supported = {"codex", "antigravity"}
        unknown = set(value) - supported
        if unknown:
            raise ValueError(
                "adapter_env_passthrough supports only codex and antigravity"
            )
        return {
            adapter: validate_environment_variable_names(names)
            for adapter, names in value.items()
        }

    @model_validator(mode="after")
    def _validate_executor_requirements(self) -> "WorkerConfig":
        self.worktree_root = str(Path(self.worktree_root).expanduser())
        self.scratch_root = str(Path(self.scratch_root).expanduser())
        self.cue_inflight_state_path = str(Path(self.cue_inflight_state_path).expanduser())
        if self.codex_provider == "keyruo":
            if not self.keyruo_codex_home or not self.keyruo_codex_home.is_absolute():
                raise ValueError("keyruo requires an absolute keyruo_codex_home")
            if not self.keyruo_task_ids or any(not t.strip() for t in self.keyruo_task_ids):
                raise ValueError("keyruo pilot requires explicit keyruo_task_ids")
        caps = set(self.capabilities)
        if self.executor_concurrency:
            executors = caps & {"codex", "antigravity", "cue"}
            missing = executors - set(self.executor_concurrency)
            if missing:
                raise ValueError(
                    "executor_concurrency must set a limit for every enabled executor "
                    f"(missing: {', '.join(sorted(missing))})"
                )
            if any(
                not name.strip() or any(ch.isspace() for ch in name)
                for name in self.executor_concurrency
            ):
                raise ValueError("executor_concurrency names must be nonblank tokens")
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
