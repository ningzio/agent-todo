"""Runtime settings loaded from environment / .env."""

from __future__ import annotations

from typing import Literal
import re
from urllib.parse import urlsplit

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

    # Dot remains an opt-in readonly adviser. OAuth is an optional, single
    # pre-registered confidential client.
    dot_enabled: bool = False
    dot_mcp_token: str = Field(default="", repr=False)
    dot_webhook_encryption_key: str = Field(default="", repr=False)
    dot_oauth_client_id: str = ""
    dot_oauth_client_secret: str = Field(default="", repr=False)
    dot_oauth_redirect_uris: str = ""
    dot_principal_id: str = "dot"
    dot_worker_id: str = "dot"
    dot_idle_lease_seconds: int = Field(default=600, gt=0)
    dot_max_runtime_seconds: int = Field(default=1800, gt=0)
    dot_subscription_seconds: int = Field(default=3600, gt=0)

    # Registry writes and matching observations are additive and never select
    # the real dispatcher. Both switches can be disabled during rollback.
    agent_registry_enabled: bool = True
    agent_shadow_enabled: bool = True

    # Requirement graph migration starts in read-only shadow mode. Canary
    # execution is limited to one explicitly configured task and recipient.
    requirement_graph_shadow_enabled: bool = True
    # New, supported standalone Osaka Codex research/simple tasks use the
    # Requirement Graph scheduler by default. Disable to keep new tasks legacy.
    requirement_graph_default_routing_enabled: bool = True
    requirement_graph_canary_enabled: bool = False
    requirement_graph_canary_task_id: str = ""
    requirement_graph_canary_recipient: str = ""
    requirement_graph_batch_enabled: bool = False
    requirement_graph_batch_rollout_id: str = ""
    requirement_graph_batch_task_ids: str = ""
    # Graph attempts have no wall-clock execution deadline. These values only
    # drive a visible no-progress reminder and a later checkpointed human hold.
    requirement_graph_progress_warning_seconds: int = Field(default=900, gt=0)
    requirement_graph_progress_block_seconds: int = Field(default=3600, gt=0)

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
            if self.dot_webhook_encryption_key != self.dot_webhook_encryption_key.strip():
                raise ValueError("DOT_WEBHOOK_ENCRYPTION_KEY must not have surrounding whitespace")
            if self.dot_webhook_encryption_key and len(self.dot_webhook_encryption_key) < 32:
                raise ValueError("DOT_WEBHOOK_ENCRYPTION_KEY must contain at least 32 characters")
            oauth = {
                "DOT_OAUTH_CLIENT_ID": self.dot_oauth_client_id,
                "DOT_OAUTH_CLIENT_SECRET": self.dot_oauth_client_secret,
                "DOT_OAUTH_REDIRECT_URIS": self.dot_oauth_redirect_uris,
            }
            if any(oauth.values()):
                missing = [name for name, value in oauth.items() if not value.strip()]
                if missing:
                    raise ValueError("Dot OAuth requires " + ", ".join(missing))
                if (self.dot_oauth_client_id != self.dot_oauth_client_id.strip()
                        or self.dot_oauth_client_secret != self.dot_oauth_client_secret.strip()):
                    raise ValueError("DOT_OAUTH_CLIENT_ID/SECRET must not have surrounding whitespace")
                if self.dot_oauth_client_secret in others | {self.dot_mcp_token}:
                    raise ValueError("DOT_OAUTH_CLIENT_SECRET must be an independent credential")
                uris = self.parsed_dot_oauth_redirect_uris()
                if not all(uris) or len(set(uris)) != len(uris):
                    raise ValueError("DOT_OAUTH_REDIRECT_URIS requires distinct, nonempty URLs")
                for uri in uris:
                    self._validate_dot_oauth_url(uri, "DOT_OAUTH_REDIRECT_URIS")
                self._validate_dot_oauth_url(self.hub_public_url, "HUB_PUBLIC_URL", issuer=True)
        return self

    @model_validator(mode="after")
    def validate_requirement_graph_canary(self):
        if self.requirement_graph_canary_enabled:
            task_id = self.requirement_graph_canary_task_id
            recipient = self.requirement_graph_canary_recipient
            if not task_id or task_id != task_id.strip() or "," in task_id:
                raise ValueError(
                    "REQUIREMENT_GRAPH_CANARY_TASK_ID must name exactly one task"
                )
            if (not recipient or recipient != recipient.strip()
                    or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", recipient)):
                raise ValueError(
                    "REQUIREMENT_GRAPH_CANARY_RECIPIENT must be one email address"
                )
        return self

    @model_validator(mode="after")
    def validate_requirement_graph_batch(self):
        raw_ids = self.requirement_graph_batch_task_ids
        task_ids = raw_ids.split(",") if raw_ids else []
        if any(not task_id or task_id != task_id.strip() for task_id in task_ids):
            raise ValueError("REQUIREMENT_GRAPH_BATCH_TASK_IDS must contain trimmed task IDs")
        if len(task_ids) != len(set(task_ids)):
            raise ValueError("REQUIREMENT_GRAPH_BATCH_TASK_IDS must not contain duplicates")
        if len(task_ids) > 3:
            raise ValueError("REQUIREMENT_GRAPH_BATCH_TASK_IDS cannot exceed 3 entries")
        if self.requirement_graph_batch_enabled:
            rollout_id = self.requirement_graph_batch_rollout_id
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", rollout_id):
                raise ValueError(
                    "REQUIREMENT_GRAPH_BATCH_ROLLOUT_ID must be a nonempty 1-64 character identifier"
                )
            if not task_ids:
                raise ValueError("REQUIREMENT_GRAPH_BATCH_TASK_IDS is required when the batch gate is enabled")
            if self.requirement_graph_canary_enabled:
                raise ValueError("canary and batch Requirement graph gates cannot be enabled together")
            if self.requirement_graph_canary_task_id in task_ids:
                raise ValueError("canary and batch Requirement graph task allowlists cannot overlap")
        return self

    @model_validator(mode="after")
    def validate_requirement_graph_progress_policy(self):
        if self.requirement_graph_progress_block_seconds <= self.requirement_graph_progress_warning_seconds:
            raise ValueError(
                "REQUIREMENT_GRAPH_PROGRESS_BLOCK_SECONDS must exceed "
                "REQUIREMENT_GRAPH_PROGRESS_WARNING_SECONDS"
            )
        return self

    @property
    def parsed_requirement_graph_batch_task_ids(self) -> list[str]:
        return [item.strip() for item in self.requirement_graph_batch_task_ids.split(",") if item.strip()]

    @property
    def dot_oauth_enabled(self) -> bool:
        return bool(self.dot_enabled and self.dot_oauth_client_id
                    and self.dot_oauth_client_secret and self.dot_oauth_redirect_uris)

    def parsed_dot_oauth_redirect_uris(self) -> list[str]:
        return [uri.strip() for uri in self.dot_oauth_redirect_uris.split(",")]

    @staticmethod
    def _validate_dot_oauth_url(value: str, name: str, *, issuer: bool = False) -> None:
        # Use configured public URLs, never Host/X-Forwarded-* supplied by a client.
        try:
            url = urlsplit(value)
            safe_authority = bool(re.fullmatch(
                r"(?:[A-Za-z0-9.-]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]{1,5})?", url.netloc
            ))
            valid = (url.scheme == "https" or (
                url.scheme == "http" and url.hostname in {"localhost", "127.0.0.1", "::1"}
            )) and bool(url.hostname) and safe_authority and url.port != 0
            valid = (valid and url.username is None and url.password is None
                     and "#" not in value and not any(c.isspace() or ord(c) < 32 for c in value)
                     and not any(c in value for c in ('"', "\\", "<", ">", "*"))
                     and (not issuer or "?" not in value))
        except ValueError:
            valid = False
        if not valid:
            raise ValueError(f"{name} requires an absolute HTTPS URL (HTTP only for loopback), "
                             "without credentials or fragment; issuer must have no query")

    # Relative to the Hub working directory, alongside the startup .env tree.
    # A missing file uses the packaged template; WORKFLOW_CONFIG_PATH overrides it.
    workflow_config_path: str | None = "./config/workflows.toml"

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
