"""Shared enums and Pydantic models for AgentTodo."""

from __future__ import annotations

import re
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from shared.permissions import validate_permissions
from shared.version import VersionInfo


class TaskStatus(StrEnum):
    DRAFT = "draft"
    QUEUED = "queued"
    RUNNING = "running"
    BLOCKED = "blocked"
    IN_REVIEW = "in_review"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


class PRState(StrEnum):
    NONE = "none"
    PENDING = "pending"
    OPEN = "open"
    MERGED = "merged"
    CLOSED = "closed"
    NOT_REQUIRED = "not_required"


SETTLED_STATUSES = {
    TaskStatus.IN_REVIEW,
    TaskStatus.DONE,
    TaskStatus.FAILED,
    TaskStatus.CANCELLED,
}
TERMINAL_STATUSES = {TaskStatus.DONE, TaskStatus.FAILED, TaskStatus.CANCELLED}


class WorkflowType(StrEnum):
    SIMPLE = "simple"
    RESEARCH = "research"
    ADVISER = "adviser"
    DEV_REVIEW = "dev_review"
    DESIGN_FIRST = "design_first"
    BUG_UI = "bug_ui"


class Priority(StrEnum):
    P0 = "P0"
    P1 = "P1"
    P2 = "P2"


PRIORITY_RANK = {"P0": 0, "P1": 1, "P2": 2}


class NotifyPolicy(StrEnum):
    """Email policy only; DIGEST retains its legacy per-task delay semantics."""
    IMMEDIATE = "immediate"
    ON_ATTENTION = "on_attention"
    PARENT_DONE = "parent_done"
    DIGEST = "digest"
    NEVER = "never"


class ReviewVerdict(StrEnum):
    APPROVED = "approved"
    CHANGES_REQUESTED = "changes_requested"


class EventType(StrEnum):
    STATUS_CHANGED = "status_changed"
    CREATED = "created"
    PROPOSED = "proposed"
    APPROVED = "approved"
    CLAIMED = "claimed"
    PROGRESS = "progress"
    CLARIFICATION_REQUESTED = "clarification_requested"
    CLARIFICATION_ANSWERED = "clarification_answered"
    STAGE_COMPLETED = "stage_completed"
    STAGE_SUBMITTED = "stage_submitted"
    STAGE_ADVANCED = "stage_advanced"
    STAGE_RETRIED = "stage_retried"
    GATE_APPROVED = "gate_approved"
    GATE_REJECTED = "gate_rejected"
    DESIGN_APPROVED = "design_approved"
    DESIGN_REWORK_REQUESTED = "design_rework_requested"
    REWORK_REQUESTED = "rework_requested"
    REQUIREMENT_GRAPH_ONE_TIME_RECOVERY = "requirement_graph_one_time_recovery"
    LEASE_EXPIRED = "lease_expired"
    RETRY = "retry"
    FINALIZED = "finalized"
    FINALIZE_PUSH_FAILED = "finalize_push_failed"
    PR_PENDING = "pr_pending"
    PR_NOT_REQUIRED = "pr_not_required"
    PR_DIFF_CHECK_FAILED = "pr_diff_check_failed"
    PR_CREATED = "pr_created"
    PR_UPDATED = "pr_updated"
    PR_MERGED = "pr_merged"
    PR_CLOSED = "pr_closed"
    PR_SYNC_FAILED = "pr_sync_failed"
    MERGE_PENDING = "merge_pending"
    MERGE_PRECHECKING = "merge_prechecking"
    MERGE_QUEUED = "merge_queued"
    MERGE_RUNNING = "merge_running"
    MERGE_SUCCEEDED = "merge_succeeded"
    MERGE_CONFLICT = "merge_conflict"
    MERGE_FAILED = "merge_failed"
    MERGE_SUPERSEDED = "merge_superseded"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    NOTIFIED = "notified"
    NOTIFICATION_FAILED = "notification_failed"
    NOTIFICATION_RETRY = "notification_retry"
    NOTIFICATION_SUPPRESSED = "notification_suppressed"
    NOTIFICATION_SUPERSEDED = "notification_superseded"
    ATTACHMENT_ADDED = "attachment_added"
    ARTIFACT_CLEANUP = "artifact_cleanup"
    WORKER_DEREGISTERED = "worker_deregistered"


# ---------------------------------------------------------------- requests


class AttachmentUpload(BaseModel):
    filename: str = Field(min_length=1, max_length=1024)
    content_base64: str
    media_type: str | None = Field(default=None, max_length=128)
    expected_size: int | None = Field(default=None, ge=0, strict=True)
    expected_sha256: str | None = Field(default=None, pattern=r"^[0-9a-fA-F]{64}$")


class TaskPRUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pr_number: int = Field(gt=0, strict=True)
    pr_state: Literal["open", "merged", "closed"] = "open"
    pr_url: str | None = None
    pr_base: str | None = None


class CleanupRequest(BaseModel):
    dry_run: bool = True
    confirmation: str | None = None


class WorkerCleanupBegin(BaseModel):
    worker_id: str
    finished_at: str
    lifecycle: bool = False


class WorkerCleanupFinish(BaseModel):
    worker_id: str
    reservation_id: str
    removed: list[dict[str, Any]] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
    released_bytes: int = Field(default=0, ge=0)
    disk: list[dict[str, Any]] = Field(default_factory=list)


class WorkerCleanupPreserve(BaseModel):
    worker_id: str
    reservation_id: str
    refs: list[dict[str, str]] = Field(default_factory=list)


class WorkerWorkspaceRegister(BaseModel):
    worker_id: str


class StageRouteOverride(BaseModel):
    """Per-task routing override that leaves role and stage policy intact."""
    model_config = ConfigDict(extra="forbid")
    executor: str | None = Field(default=None, min_length=1)
    model: str | None = None
    effort: str | None = None
    required_capabilities: list[str] | None = None
    pinned_agent_id: str | None = Field(default=None, min_length=1)


class StageCreateOverride(StageRouteOverride):
    """Creation-time node declarations layered on top of stage routing."""

    model_config = ConfigDict(extra="forbid")
    required_permissions: list[str] | None = None
    session_permissions_max: list[str] | None = None

    @model_validator(mode="before")
    @classmethod
    def accept_routing_override(cls, value):
        if isinstance(value, StageRouteOverride):
            return value.model_dump(exclude_unset=True)
        return value

    @field_validator("required_permissions", "session_permissions_max")
    @classmethod
    def valid_permissions(cls, value: list[str] | None) -> list[str] | None:
        if value is not None:
            validate_permissions(value)
        return value

    @field_validator("executor")
    @classmethod
    def valid_executor(cls, value: str | None) -> str | None:
        if value is not None and (not value.strip() or value != value.strip()):
            raise ValueError("executor must be a nonblank name without surrounding whitespace")
        return value


class BugUITriage(BaseModel):
    """Wally's recorded basis for skipping the optional pre-confirmation stage."""
    model_config = ConfigDict(extra="forbid")
    trivial: bool = False
    user_screenshot: bool = False
    code_verified: bool = False


_RELEASE_ENVIRONMENT_ALIASES = {
    "prod": "production",
    "production": "production",
    "生产": "production",
    "staging": "staging",
    "预发": "staging",
    "测试环境": "staging",
    "大阪生产": "osaka-production",
    "osaka-production": "osaka-production",
}


def canonical_release_environment(value: Any) -> str | None:
    """Return a stable environment ID while preserving extensible slug IDs."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("environment must be a stable environment ID")
    normalized = value.strip().casefold()
    alias = _RELEASE_ENVIRONMENT_ALIASES.get(normalized)
    if alias:
        return alias
    if not re.fullmatch(r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*", normalized):
        raise ValueError("environment must be a stable environment ID")
    return normalized


def release_environment_evidence_labels(environment: str) -> tuple[str, ...]:
    """Evidence labels accepted for a canonical environment ID."""
    return {
        "production": ("production", "生产"),
        "staging": ("staging", "预发", "测试环境"),
        "osaka-production": ("大阪生产",),
    }.get(environment, (environment,))


class ReleaseIntent(BaseModel):
    """Frozen scope. A merge targets a branch, a deployment an environment."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    node_key: str = Field(min_length=1)
    operation: Literal["execute", "approve", "verify"]
    target_branch: str | None = Field(default=None, min_length=1, max_length=512)
    environment: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("environment", mode="before")
    @classmethod
    def normalize_environment(cls, value: Any) -> str | None:
        return canonical_release_environment(value)

    @model_validator(mode="after")
    def require_target(self) -> "ReleaseIntent":
        if not self.target_branch and not self.environment:
            raise ValueError("a release declaration requires target_branch or environment")
        return self

    @property
    def permissions(self) -> set[str]:
        if self.operation != "execute":
            return set()
        return ({"pr.merge"} if self.target_branch else set()) | ({"deploy"} if self.environment else set())


class TaskCreate(BaseModel):
    release: ReleaseIntent | None = None
    title: str
    description: str = ""
    acceptance_criteria: str = ""
    repo: str | None = None
    base_branch: str | None = None
    integration_branch: str | None = Field(default=None, min_length=1)
    pr_base: str | None = Field(default=None, min_length=1)
    context_refs: list[str] = Field(default_factory=list)
    workflow_type: str = WorkflowType.SIMPLE  # validated against the configured catalog
    include_review: bool = False  # optional cross-review after design_first develop
    stage_options: dict[str, bool] = Field(default_factory=dict)
    stage_overrides: dict[str, StageCreateOverride] = Field(default_factory=dict)
    bug_ui_triage: BugUITriage | None = None
    acceptance_executor: str = "human"
    required_capabilities: list[str] = Field(default_factory=list)  # first-stage machine pin
    stage_executor: str | None = None  # override the first stage's executor
    preferred_worker_id: str | None = None
    model: str | None = None
    effort: str | None = None
    priority: Priority = Priority.P1
    parent_id: str | None = None
    depends_on: list[str] = Field(default_factory=list)
    notify_policy: NotifyPolicy = Field(
        default=NotifyPolicy.IMMEDIATE,
        description="Email policy only; Dot subscriptions are independent. 'digest' delays each task's email "
                    "without combining tasks; 'never' suppresses all email, including failures.",
    )
    allow_subtasks: bool = False
    draft: bool = False
    max_retries: int = 2
    max_review_rounds: int = 2
    timeout_sec: int = 3600
    max_turns: int = 40


class WorkerHeartbeatRequest(BaseModel):
    worker_id: str
    name: str | None = None
    capabilities: list[str] = Field(default_factory=list)
    max_concurrency: int = 1
    running_task_ids: list[str] = Field(default_factory=list)
    executor_concurrency: dict[
        str, Annotated[int, Field(strict=True, gt=0)]
    ] = Field(default_factory=dict)
    running_by_executor: dict[
        str, Annotated[int, Field(strict=True, ge=0)]
    ] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)
    version: VersionInfo | None = None
    draining: bool = False
    drain_started_at: str | None = None
    drain_timed_out: bool = False
    drain_timeout_sec: int | None = Field(default=None, ge=0)


class WorkerClaimRequest(BaseModel):
    worker_id: str
    capabilities: list[str] = Field(default_factory=list)
    available_executors: list[str] | None = None
    finalize_push_check: bool = False  # New workers defer code-stage submission until finalize.


class WorkerGraphClaimRequest(BaseModel):
    """Worker capacity offered for an atomic Requirement-graph Node claim."""

    model_config = ConfigDict(extra="forbid")

    worker_id: str = Field(min_length=1)
    available_executors: list[str] = Field(default_factory=list)


class WorkerGraphAttemptRequest(BaseModel):
    """Identity and fencing token required for worker-owned graph operations."""

    model_config = ConfigDict(extra="forbid")

    worker_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    fence: Annotated[int, Field(strict=True, gt=0)]


class WorkerGraphResultRequest(WorkerGraphAttemptRequest):
    exit_code: int = 0
    summary: str = Field(default="", max_length=50_000)
    verdict: Literal["approved", "changes_requested", "blocked"] | None = None
    session_ref: dict[str, Any] = Field(default_factory=dict)


class WorkerMergeClaimRequest(BaseModel):
    worker_id: str = Field(min_length=1)
    repos: list[str] = Field(default_factory=list)
    phase: Literal["precheck", "merge"]


class WorkerMergeResult(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str
    claim_token: str
    status: Literal["clean", "conflict", "succeeded", "failed"]
    source_sha: str | None = Field(default=None, pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
    target_sha: str | None = Field(default=None, pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
    merge_commit_sha: str | None = Field(default=None, pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
    conflict_files: list[str] = Field(default_factory=list)
    error: str | None = Field(default=None, max_length=4000)


class WorkerMergeLease(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1)
    claim_token: str = Field(min_length=1, max_length=128)


class PushCheckpoint(BaseModel):
    branch_name: str
    local_sha: str | None = None
    remote_sha: str | None = None
    error: str | None = None

    @property
    def verified(self) -> bool:
        return bool(self.local_sha and self.local_sha == self.remote_sha and not self.error)


class WorkerFinalizeRequest(BaseModel):
    worker_id: str
    exit_code: int = 0
    stage: str | None = None
    stage_attempt_id: str | None = None
    session_ref: dict[str, Any] | None = None
    artifacts: dict[str, Any] | None = None
    summary: str | None = None
    allow_fallback_advance: bool = True
    push_checkpoint: PushCheckpoint | None = None


class WorkerProgressRequest(BaseModel):
    worker_id: str
    message: str
    stage: str | None = None
    event_kind: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
