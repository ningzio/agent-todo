"""Runtime settings loaded from environment / .env."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    admin_token: str = "change-me-admin"
    muse_mcp_token: str = "change-me-muse"
    agent_mcp_token: str = "change-me-agent"
    worker_token: str = "change-me-worker"

    db_path: str = "./data/agent_todo.db"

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
