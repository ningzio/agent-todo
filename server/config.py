"""Runtime settings loaded from environment / .env."""

from __future__ import annotations

from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    admin_token: str = "change-me-admin"
    muse_mcp_token: str = "change-me-muse"
    agent_mcp_token: str = "change-me-agent"
    # Optional named multi-token map ("cue=tok1,other=tok2") for per-executor
    # audit actors (executor:<name>) and independent revocation.
    agent_mcp_tokens: str = ""
    worker_token: str = "change-me-worker"

    workflow_config_path: str | None = None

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
