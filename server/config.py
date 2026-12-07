"""Runtime settings loaded from environment / .env."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=(".env", "R2.env"), extra="ignore")

    admin_token: str = "change-me-admin"
    muse_mcp_token: str = "change-me-muse"
    agent_mcp_token: str = "change-me-agent"
    worker_token: str = "change-me-worker"

    db_path: str = "./data/agent_todo.db"
    attachment_root: str = "~/.agent-todo/attachments"
    attachment_max_file_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    attachment_max_task_bytes: int = Field(default=50 * 1024 * 1024, gt=0)
    r2_endpoint: str = Field(default="", repr=False)
    r2_access_key_id: SecretStr = SecretStr("")
    r2_secret_access_key: SecretStr = SecretStr("")
    r2_bucket: str = ""
    attachment_url_ttl_seconds: int = Field(default=300, ge=1, le=3600)
    artifact_retention_days: int = Field(default=14, ge=1)
    # Cleanup deliberately has no mode that deletes task records or their history.
    task_record_retention: Literal["forever"] = "forever"

    email_provider: str = "console"  # console | resend | smtp
    muse_email: str = "muse@example.com"
    email_from: str = "agent-todo@todo.ningzio.com"
    email_domain: str = "todo.ningzio.com"
    resend_api_key: str = ""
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
