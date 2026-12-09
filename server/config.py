"""Runtime settings loaded from environment / .env."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    admin_token: str = "change-me-admin"
    muse_mcp_token: str = "change-me-muse"
    agent_mcp_token: str = "change-me-agent"
    # Optional named multi-token map ("cue=tok1,other=tok2") for per-executor
    # audit actors (executor:<name>) and independent revocation.
    agent_mcp_tokens: str = ""
    worker_token: str = "change-me-worker"

    # Local Dot adviser skeleton only. OAuth and network webhook delivery are
    # deliberately not available in this phase; no credential enables them.
    dot_enabled: bool = False
    dot_mcp_token: str = Field(default="", repr=False)
    dot_principal_id: str = "dot"
    dot_worker_id: str = "dot"
    dot_idle_lease_seconds: int = Field(default=600, gt=0)
    dot_max_runtime_seconds: int = Field(default=1800, gt=0)
    dot_subscription_seconds: int = Field(default=3600, gt=0)

    @model_validator(mode="after")
    def independent_dot_credential(self):
        if self.dot_enabled:
            others = {self.admin_token, self.muse_mcp_token,
                      self.agent_mcp_token, self.worker_token,
                      *self.parsed_agent_mcp_tokens().values()}
            if (not self.dot_mcp_token.strip() or self.dot_mcp_token != self.dot_mcp_token.strip()
                    or self.dot_mcp_token in others):
                raise ValueError("Dot requires a nonempty independent credential")
            if not self.dot_principal_id.strip() or not self.dot_worker_id.strip():
                raise ValueError("Dot requires a principal and worker ID")
        return self

    workflow_config_path: str | None = None

    github_token: SecretStr = SecretStr("")
    # Worker repo aliases are not necessarily GitHub repository slugs.
    github_repos: dict[str, str] = Field(default_factory=lambda: {"agent-todo": "ningzio/agent-todo"})
    hub_public_url: str = "https://todo.ningzio.com"

    db_path: str = "./data/agent_todo.db"
    attachment_root: str = "~/.agent-todo/attachments"
    attachment_max_file_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    attachment_max_task_bytes: int = Field(default=50 * 1024 * 1024, gt=0)
    artifact_retention_days: int = Field(default=14, ge=1)
    # Cleanup deliberately has no mode that deletes task records or their history.
    task_record_retention: Literal["forever"] = "forever"

    email_provider: str = "console"  # console | resend | smtp
    muse_email: str = "muse@example.com"
    email_from: str = "agent-todo@todo.ningzio.com"
    email_domain: str = "todo.ningzio.com"
    resend_api_key: str = Field(default="", repr=False)
    resend_api_keys: str | None = Field(default=None, repr=False)
    resend_from_addresses: str | None = None
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_username: str = ""
    smtp_password: str = ""
    smtp_use_tls: bool = True
    smtp_use_ssl: bool = False

    cookie_secure: bool = False
    lease_seconds: int = 90
    notify_cooldown_seconds: int = 600
    notify_max_per_window: int = 2
    digest_interval_minutes: int = 120
    background_interval_seconds: float = 5.0
    run_background_loop: bool = True

    def parsed_resend_credentials(self) -> list[tuple[str, str]]:
        """Ordered keys and senders; an explicitly set pool overrides the legacy key."""
        if self.resend_api_keys is None:
            keys = [self.resend_api_key.strip()]
        else:
            keys = [key.strip() for key in self.resend_api_keys.split(",")]
            if not all(keys) or len(set(keys)) != len(keys):
                raise ValueError("RESEND_API_KEYS must contain distinct, nonempty keys")
        if self.resend_from_addresses is None:
            senders = [self.email_from] * len(keys)
        else:
            senders = [addr.strip() for addr in self.resend_from_addresses.split(",")]
            if len(senders) != len(keys):
                raise ValueError("RESEND_FROM_ADDRESSES must have one entry per Resend key")
            senders = [addr or self.email_from for addr in senders]
        return list(zip(keys, senders))

    def parsed_agent_mcp_tokens(self) -> dict[str, str]:
        """Parse ``AGENT_MCP_TOKENS`` (``name=token,name2=token2``) into a dict."""
        result: dict[str, str] = {}
        for item in (self.agent_mcp_tokens or "").split(","):
            entry = item.strip()
            if not entry or "=" not in entry:
                continue
            name, token = entry.split("=", 1)
            name = name.strip()
            token = token.strip()
            if name and token:
                result[name] = token
        return result
