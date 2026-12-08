"""Shared enums and Pydantic models for AgentTodo."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field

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
    DEV_REVIEW = "dev_review"
    DESIGN_FIRST = "design_first"


class Priority(StrEnum):
    P0 = "P0"
    P1 = "P1"
    P2 = "P2"


PRIORITY_RANK = {"P0": 0, "P1": 1, "P2": 2}


class NotifyPolicy(StrEnum):
    IMMEDIATE = "immediate"
    ON_ATTENTION = "on_attention"
    PARENT_DONE = "parent_done"
    DIGEST = "digest"
    NEVER = "never"


class ReviewVerdict(StrEnum):
    APPROVED = "approved"
    CHANGES_REQUESTED = "changes_requested"


class EventType(StrEnum):
    CREATED = "created"
    PROPOSED = "proposed"
    APPROVED = "approved"
    CLAIMED = "claimed"
    PROGRESS = "progress"
    CLARIFICATION_REQUESTED = "clarification_requested"
    CLARIFICATION_ANSWERED = "clarification_answered"
    STAGE_COMPLETED = "stage_completed"
    STAGE_ADVANCED = "stage_advanced"
    STAGE_RETRIED = "stage_retried"
    DESIGN_APPROVED = "design_approved"
    DESIGN_REWORK_REQUESTED = "design_rework_requested"
    REWORK_REQUESTED = "rework_requested"
    LEASE_EXPIRED = "lease_expired"
    RETRY = "retry"
    FINALIZED = "finalized"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    NOTIFIED = "notified"
    NOTIFICATION_SUPPRESSED = "notification_suppressed"
    ATTACHMENT_ADDED = "attachment_added"
    ARTIFACT_CLEANUP = "artifact_cleanup"


# ---------------------------------------------------------------- requests


class AttachmentUpload(BaseModel):
    filename: str = Field(min_length=1, max_length=1024)
    content_base64: str
    media_type: str | None = Field(default=None, max_length=128)


class CleanupRequest(BaseModel):
    dry_run: bool = True
    confirmation: str | None = None


class WorkerCleanupBegin(BaseModel):
    worker_id: str
    finished_at: str


class WorkerCleanupFinish(BaseModel):
    worker_id: str
    reservation_id: str
    removed: list[dict[str, Any]] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
    released_bytes: int = Field(default=0, ge=0)


class TaskCreate(BaseModel):
    title: str
    description: str = ""
    acceptance_criteria: str = ""
    repo: str | None = None
    base_branch: str | None = None
    context_refs: list[str] = Field(default_factory=list)
    workflow_type: WorkflowType = WorkflowType.SIMPLE
    include_review: bool = False  # optional cross-review after design_first develop
    required_capabilities: list[str] = Field(default_factory=list)  # first-stage machine pin
    stage_executor: str | None = None  # override the first stage's executor
    preferred_worker_id: str | None = None
    model: str | None = None
    effort: str | None = None
    priority: Priority = Priority.P1
    parent_id: str | None = None
    depends_on: list[str] = Field(default_factory=list)
    notify_policy: NotifyPolicy = NotifyPolicy.IMMEDIATE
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
    metadata: dict[str, Any] = Field(default_factory=dict)
    version: VersionInfo | None = None


class WorkerClaimRequest(BaseModel):
    worker_id: str
    capabilities: list[str] = Field(default_factory=list)


class WorkerFinalizeRequest(BaseModel):
    worker_id: str
    exit_code: int = 0
    stage: str | None = None
    stage_attempt_id: str | None = None
    session_ref: dict[str, Any] | None = None
    artifacts: dict[str, Any] | None = None
    summary: str | None = None
    allow_fallback_advance: bool = True


class WorkerProgressRequest(BaseModel):
    worker_id: str
    message: str
    stage: str | None = None
    event_kind: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
