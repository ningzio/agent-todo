"""Workflow engine: all task state transitions and guardrails live here."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import sqlite3
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import Any
from uuid import uuid4

from shared.cue import DEFAULT_ATTACHMENT_CHUNK, MAX_ATTACHMENT_CHUNK, cue_capabilities
from shared.models import (
    TERMINAL_STATUSES,
    AttachmentUpload,
    EventType,
    NotifyPolicy,
    PRState,
    ReleaseIntent,
    ReviewVerdict,
    StageRouteOverride,
    TaskCreate,
    TaskStatus,
    WorkerFinalizeRequest,
    WorkerProgressRequest,
    WorkflowType,
)
from shared.permissions import HUMAN_ONLY_PERMISSION_ATOMS
from shared.requirement_graph import (
    Artifact as GraphArtifact,
    AttemptHistory as GraphAttemptHistory,
    Deliverable as GraphDeliverable,
    DependencyEdge as GraphDependencyEdge,
    GraphCodeDelivery,
    graph_attempt_branch,
    MAX_CHILD_REQUIREMENT_NODES,
    MAX_REQUIREMENT_GRAPH_NODES,
    Node as GraphNode,
    Requirement as GraphRequirement,
    RequirementGraphNodeCodeInputUpdate,
    RequirementNodeSpec,
    RequirementGraph,
    ResultSummary as GraphResultSummary,
    canonical_json,
    manifest_digest,
)
from .requirement_graph_shadow import (
    map_legacy_task_to_requirement_graph,
    project_task_status,
)
from shared.workflows import (
    StageDef,
    WorkflowCatalog,
    build_plan,
    development_task_stage,
    effective_capabilities,
    next_task_stage,
    pending_human_gate,
    route_stage,
    task_stage,
)

from .agent_registry.assignment import ASSIGNMENT_POLICY_VERSION
from .agent_registry.capabilities import cue_missing, cue_stage_missing
from .agent_registry.shadow import build_shadow_report
from .attachments import AttachmentStore
from .cleanup import SYSTEM_EVENTS, ArtifactCleanup
from .config import Settings
from .db import Database, iso, now_dt, now_iso
from .dot.store import DotStore
from .github import (
    GitHubClient,
    GitHubError,
    PullRequest,
    code_branch,
    has_write_stage,
    requires_published_task_branch,
    target_base,
    task_pr_branch,
)
from .merge_queue import MergeQueueMixin, public_job
from .notifier.dispatcher import NotificationDispatcher
from .release import RELEASE_PERMISSIONS, ExternalReleaseRecord, historical_release_leaf, release_actions, release_hint
from .rework_authorizations import (
    CHECKPOINT_RETRY_GRANTS,
    REWORK_GRANTS,
    TIMEOUT_RETRY_GRANTS,
    CheckpointRetryBinding,
    ReworkGrant,
    TimeoutRetryBinding,
    T704_DEVELOP as _T704_RECOVERY_FAILED_NODE_ID,
    T704_REVIEW as _T704_RECOVERY_DOWNSTREAM_NODE_ID,
    T704_TASK as _T704_RECOVERY_TASK_ID,
)
from .task_eligibility import eligibility_snapshot
from .workflow_config import WorkflowConfig


_VERDICT_REOPEN_SAFE_PERMISSIONS = frozenset({
    "task.claim", "task.submit", "task.review", "code.read", "project.view",
})
_VERDICT_REOPEN_PUBLICATION_KEYS = frozenset({
    # These fields are written by a worker only after a workspace-write
    # checkout has been committed or pushed.  Keep the list explicit so a
    # frozen upstream delivery under ``upstream_artifacts`` is not mistaken
    # for a publication by the reviewer itself.
    "published_branch", "branch_name", "commit_sha", "push_checkpoint",
    "changed_files", "auto_committed", "pushed", "pr_number", "pr_url",
    "merge_commit_sha", "delivery", "code_delivery", "deliverables", "publication", "published",
    "external_execution", "external_result", "side_effect", "side_effect_authorized",
    "deploy", "host_operation", "host_operations", "host_command", "host_commands",
    "docker_operation", "network_operation", "network_access", "credential_access",
})

# This is an intentionally narrow, non-configurable exception.  It is the
# only family of recovery paths that may reopen the sealed T-704 workspace-write
# verdict after the generic safety proof rejects its server-ops contract.
_T704_RECOVERY_AUTHORIZATION_ID = "T-704-independent-test-20261225T123419+0800"
_T704_RECOVERY_REASON = "接受无法证明无宿主副作用的残余风险"
_T704_RECOVERY_AUTHORIZED_BY = "Ning"
_T704_RECOVERY_AUTHORIZATION_QUOTE = "B，一次性例外救 T-704"
_T704_RECOVERY_AUTHORIZATION_AT = "2026-12-25T12:34:19+08:00"

_T704_A_B_RECOVERY_EVENT_ID = 81473
# (claim event, rejection event, attempt ordinal, rejection round)
_T704_A_REJECTION_EVENT_HISTORY = (
    (80340, 80436, 1, 1), (80606, 80720, 2, 2), (81700, 81791, 6, 3),
)
_T704_A_RETRY_HISTORY = (
    (81634, 81690, 3), (81691, 81692, 4), (81693, 81695, 5),
)
_T704_A_REOPEN_EVENT_ID = 81698

MAX_SUBTASKS = 3
OSAKA_GRAPH_WORKER_ID = "osaka-a1-01"
BATCH_ROLLOUT_WORKER_ID = OSAKA_GRAPH_WORKER_ID
BATCH_ROLLOUT_MAX_ACTIVE_TASKS = 1
BATCH_ROLLOUT_MAX_TASKS = 3
BATCH_ROLLOUT_PERMISSIONS = frozenset({
    "task.claim", "task.submit", "code.read", "project.view",
})
log = logging.getLogger(__name__)


def _has_explicit_blocked_verdict(summary: str) -> bool:
    """Recognize the explicit blocker marker emitted by early external clients."""
    first_line = (summary or "").splitlines()[0] if summary else ""
    return bool(re.match(
        r"\s*(?:AgentTodo\s+)?verdict\s*:\s*blocked(?:\b|[.!。])",
        first_line,
        re.IGNORECASE,
    ))


class EngineError(ValueError):
    """Raised for invalid transitions / guardrail violations."""

    def __init__(self, message: str, *, code: str = "invalid_request",
                 field: str | None = None, context: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.field = field
        self.context = context or {}


class WorkerBusyError(EngineError):
    """A worker cannot be deregistered while it still owns running work."""


_TURN_LIMIT_PATTERNS = (
    re.compile(r"\bturns? (?:limit|budget)\b"),
    re.compile(r"\b(?:max(?:imum)?|too many)(?: number of)?(?: model|agent|session|conversation)? turns?\b"),
    re.compile(r"\b(?:reached|exceeded|exhausted|hit)(?: the)?(?: limit of)? \d+(?: model|agent)? turns?\b"),
    re.compile(r"\bturns? (?:count )?(?:has |have )?(?:exceeded|exceeds|exhausted|reached) (?:the )?(?:limit|maximum)\b"),
)
_REUSABLE_SESSION_KEYS = ("thread_id", "session_id", "conversation_id")


def _is_turn_limit_failure(summary: str | None) -> bool:
    """Recognize exhausted agent-session turn budgets from adapter failure text."""
    text = (summary or "").casefold()
    if "session_turn_limit_exceeded" in text:
        return True
    if any(marker in text for marker in (
        "轮次上限", "轮数上限", "轮数限制", "会话轮次限制", "最大轮数",
    )) or re.search(r"\d+\s*轮.{0,12}(?:上限|限制)", text):
        return True
    normalized = re.sub(r"[^a-z0-9]+", " ", text)
    return any(pattern.search(normalized) for pattern in _TURN_LIMIT_PATTERNS)


def _normalize_progress(text: str, max_len: int = 300) -> str:
    clean = " ".join((text or "").split())
    if len(clean) <= max_len:
        return clean
    return clean[: max_len - 1].rstrip() + "…"


def summarize(task: dict[str, Any]) -> dict[str, Any]:
    """Compact task view (keeps Muse's context small)."""
    last_msg = _normalize_progress(task.get("last_progress_message") or "", 200)
    result = {
        "id": task["id"],
        "title": task["title"],
        "status": task["status"],
        "workflow_type": task["workflow_type"],
        "include_review": task["include_review"],
        "stage": task["current_stage"],
        "executor": task["stage_executor"],
        "role": task_stage(task).role,
        "human_gate": pending_human_gate(task),
        "priority": task["priority"],
        "repo": task["repo"],
        "pr_number": task["pr_number"],
        "pr_url": task["pr_url"],
        "pr_state": task["pr_state"],
        "pr_base": task["pr_base"],
        "merge_job_id": task.get("merge_job_id"),
        "merge_status": task.get("merge_status", "none"),
        "merge_commit_sha": task.get("merge_commit_sha"),
        "parent_id": task["parent_id"],
        "source_task_id": task["source_task_id"],
        "needs_human": task["needs_human"],
        "locked_by_worker_id": task["locked_by_worker_id"],
        "result_summary": (task["result_summary"] or "")[:300],
        "result_summary_total_chars": len(task["result_summary"] or ""),
        "result_summary_truncated": len(task["result_summary"] or "") > 300,
        "review_entry_id": task.get("review_entry_id"),
        "last_progress_at": task.get("last_progress_at"),
        "last_progress_message": last_msg or None,
        "updated_at": task["updated_at"],
    }
    if isinstance(task.get("graph_rework"), dict):
        result["graph_rework"] = task["graph_rework"]
    return result


class TaskEngine(MergeQueueMixin):
    def __init__(
        self, db: Database, settings: Settings, notifier: NotificationDispatcher
    ):
        self.db = db
        self.settings = settings
        self.notifier = notifier
        self.workflow_config = WorkflowConfig(settings.workflow_config_path)
        self.attachments = AttachmentStore(db, settings)
        self.cleanup = ArtifactCleanup(self)
        self.dot = DotStore(db, settings)
        self.github = GitHubClient(settings)

    # ------------------------------------------------------------- helpers

    @property
    def catalog(self) -> WorkflowCatalog:
        return self.workflow_config.get().catalog

    def workflow_presets(self) -> dict[str, Any]:
        snapshot = self.workflow_config.get()
        return {**snapshot.catalog.model_dump(), "config_status": snapshot.status}

    def _get(self, task_id: str) -> dict[str, Any]:
        task = self.db.get_task(task_id)
        if task is None:
            raise EngineError(f"task {task_id} not found", code="not_found")
        return task

    def _is_requirement_graph_active(self, task_id: str) -> bool:
        return self.db.query_one(
            "SELECT 1 FROM requirement_graph_runtime WHERE task_id=?", (task_id,)
        ) is not None

    def _has_requirement_graph(self, task_id: str) -> bool:
        return self.db.query_one(
            "SELECT 1 FROM requirements WHERE task_id=? LIMIT 1", (task_id,)
        ) is not None

    @staticmethod
    def _graph_plan_sha256(task: dict[str, Any]) -> str:
        payload = canonical_json({
            "plan": task.get("plan") or {},
            "stage_routes": task.get("stage_routes") or {},
        })
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _require_legacy_execution(self, task_id: str) -> None:
        if self._has_requirement_graph(task_id):
            message = (
                f"task {task_id} is owned by the Requirement graph scheduler"
                if self._is_requirement_graph_active(task_id)
                else f"task {task_id} is reserved for the Requirement graph"
            )
            raise EngineError(
                message,
                code="state_conflict",
            )

    def _require_graph_runtime(self, conn, task_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
        task = self._get(task_id)
        row = conn.execute(
            "SELECT * FROM requirement_graph_runtime WHERE task_id=?", (task_id,)
        ).fetchone()
        if row is None:
            raise EngineError(
                f"task {task_id} has no active Requirement graph",
                code="graph_not_active",
            )
        runtime = dict(row)
        if runtime["plan_sha256"] != self._graph_plan_sha256(task):
            raise EngineError(
                "the frozen task plan changed after Requirement graph activation",
                code="state_conflict",
            )
        return task, runtime

    def _load_requirement_graph(self, conn, task_id: str) -> RequirementGraph:
        """Load and validate the normalized graph while holding the caller's DB lock."""
        requirements = []
        for raw in conn.execute(
            "SELECT * FROM requirements WHERE task_id=? ORDER BY depth, requirement_id",
            (task_id,),
        ).fetchall():
            row = dict(raw)
            row["manifest"] = json.loads(row.pop("manifest_json"))
            row["permission_ceiling_snapshot"] = json.loads(
                row.pop("permission_ceiling_snapshot_json") or "[]"
            )
            requirements.append(GraphRequirement.model_validate(row))

        edge_rows = conn.execute(
            "SELECT requirement_id,node_id,depends_on_node_id FROM node_dependencies "
            "WHERE requirement_id IN (SELECT requirement_id FROM requirements WHERE task_id=?)",
            (task_id,),
        ).fetchall()
        dependencies = [GraphDependencyEdge.model_validate(dict(row)) for row in edge_rows]
        dependencies_by_node: dict[str, list[str]] = {}
        for edge in dependencies:
            dependencies_by_node.setdefault(edge.node_id, []).append(edge.depends_on_node_id)

        nodes = []
        for raw in conn.execute(
            "SELECT * FROM nodes WHERE task_id=? ORDER BY requirement_id,node_key,node_id",
            (task_id,),
        ).fetchall():
            row = self._decode_graph_node(raw, sorted(dependencies_by_node.get(raw["node_id"], [])))
            nodes.append(GraphNode.model_validate(row))

        attempts = []
        for raw in conn.execute(
            "SELECT * FROM attempt_history WHERE task_id=? ORDER BY node_id,ordinal", (task_id,)
        ).fetchall():
            row = dict(raw)
            row.pop("created_at", None)
            row["permissions_snapshot"] = json.loads(row.pop("permissions_snapshot_json") or "[]")
            row["capabilities_snapshot"] = json.loads(row.pop("capabilities_snapshot_json") or "[]")
            row["session_ref"] = json.loads(row.pop("session_ref_json") or "{}")
            attempts.append(GraphAttemptHistory.model_validate(row))

        summaries = [GraphResultSummary.model_validate(dict(row)) for row in conn.execute(
            "SELECT * FROM result_summaries WHERE task_id=? ORDER BY created_at,summary_id", (task_id,)
        ).fetchall()]
        attempts_by_id = {attempt.attempt_id: attempt for attempt in attempts}
        deliverables = []
        for raw in conn.execute(
            "SELECT d.*,t.repo FROM deliverables d JOIN tasks t ON t.id=d.task_id "
            "WHERE d.task_id=? ORDER BY d.deliverable_id", (task_id,)
        ).fetchall():
            row = dict(raw)
            row["required"] = bool(row["required"])
            repo = row.pop("repo")
            code_attempt_id = row.pop("code_attempt_id")
            if code_attempt_id is not None:
                attempt = attempts_by_id.get(code_attempt_id)
                if (not attempt or attempt.node_id != row["node_id"]
                        or attempt.outcome != "completed"):
                    raise ValueError("code delivery must reference its Node's completed attempt")
                row["code_delivery"] = GraphCodeDelivery.from_attempt(
                    task_id, repo, attempt.node_id, code_attempt_id, attempt.ordinal, attempt.session_ref,
                )
            deliverables.append(GraphDeliverable.model_validate(row))
        artifacts = []
        for raw in conn.execute(
            "SELECT * FROM artifacts WHERE task_id=? ORDER BY artifact_id", (task_id,)
        ).fetchall():
            row = dict(raw)
            row["legacy"] = bool(row["legacy"])
            encoded_payload = row.pop("legacy_payload_json")
            row["legacy_payload"] = json.loads(encoded_payload) if encoded_payload is not None else None
            artifacts.append(GraphArtifact.model_validate(row))
        return RequirementGraph.model_validate({
            "requirements": requirements,
            "nodes": nodes,
            "dependencies": dependencies,
            "attempt_history": attempts,
            "result_summaries": summaries,
            "deliverables": deliverables,
            "artifacts": artifacts,
        }, context={"stored_graph": True})

    def _require_status(self, task: dict[str, Any], *allowed: TaskStatus) -> None:
        self._require_legacy_execution(task["id"])
        if TaskStatus(task["status"]) not in allowed:
            names = "/".join(s.value for s in allowed)
            raise EngineError(
                f"task {task['id']} is '{task['status']}', expected {names}",
                code="state_conflict", context={"current_status": task["status"],
                                                "allowed_statuses": [s.value for s in allowed]},
            )

    def _transition_event(
        self, task_id: str, actor: str, event_type: str, content: str = "",
        payload: dict[str, Any] | None = None, *, before: dict[str, Any] | None,
    ) -> None:
        """Add v1 state metadata without rewriting legacy events or their prose.

        Call after the mutation, inside its transaction. Attempt IDs refer to
        active claims; old resumable session refs are not new queued attempts.
        """
        after = self._get(task_id)
        self.cleanup.mark_terminal(task_id)

        def active_attempt(task: dict[str, Any] | None) -> str | None:
            if not task or task["status"] != TaskStatus.RUNNING.value:
                return None
            return (task["session_refs"].get(task["current_stage"]) or {}).get("claim_id")

        status = after["status"]
        if status in {TaskStatus.QUEUED.value, TaskStatus.RUNNING.value}:
            owner = {"kind": "executor", "executor": after["stage_executor"]}
            worker_id = after.get("locked_by_worker_id") or after.get("preferred_worker_id")
            if worker_id:
                owner["worker_id"] = worker_id
        elif status in {TaskStatus.DONE.value, TaskStatus.CANCELLED.value}:
            owner = {"kind": "none"}
        else:
            owner = {"kind": "human" if pending_human_gate(after) and status == "in_review" else "orchestrator"}
        from_attempt, to_attempt = active_attempt(before), active_attempt(after)
        transition = {
            "schema_version": 1, "trigger": str(event_type),
            "from_status": before["status"] if before else None, "to_status": status,
            "from_stage": before["current_stage"] if before else None, "to_stage": after["current_stage"],
            "from_attempt_id": from_attempt, "to_attempt_id": to_attempt,
            "attempt_id": from_attempt or to_attempt, "next_owner": owner,
        }
        self.db.add_event(task_id, actor, event_type, content,
                          {**(payload or {}), "transition": transition})

    def _release(self, task: dict[str, Any], **fields: Any) -> dict[str, Any]:
        self._ensure_no_running_merge(task)
        old_worker = task.get("locked_by_worker_id")
        # Final review visits have their own durable identity. Human gates are
        # intermediate decisions and must never masquerade as final review.
        candidate = {**task, **fields}
        final_review = (candidate["status"] == TaskStatus.IN_REVIEW.value
                        and not pending_human_gate(candidate)
                        and next_task_stage(candidate) is None)
        fields["review_entry_id"] = (
            (task.get("review_entry_id") or uuid4().hex) if final_review else None
        )
        updated = self.db.update_task(
            task["id"], locked_by_worker_id=None, lease_expires_at=None, **fields
        )
        if old_worker:
            self.db._sync_running_count(old_worker)
        self.dot.settle(task["id"], "blocked" if updated["status"] == "blocked" else "aborted")
        return updated

    def _notify(self, task_id: str, trigger: str) -> None:
        self._ensure_review_pr(task_id)
        self._ensure_review_merge_job(task_id)
        task = self._get(task_id)
        self.notifier.maybe_enqueue_for_task(task, trigger)
        if trigger == "in_review" and task.get("review_entry_id"):
            self.dot.review_ready(task)

    # ------------------------------------------------------ pull requests

    def _record_pr(self, task: dict[str, Any], pr: PullRequest, actor: str = "system") -> dict[str, Any]:
        if pr.state == PRState.MERGED:
            self.invalidate_pending_merge_jobs(
                task["id"], "Pull request was merged outside the Hub merge queue",
                reject_running=False, superseded=True,
            )
        fields = {"pr_number": pr.number, "pr_url": pr.url, "pr_state": pr.state.value, "pr_base": pr.base}
        changed = any(task[key] != value for key, value in fields.items())
        if not changed:
            return task
        updated = self.db.update_task(task["id"], **fields)
        new_ref = task["pr_number"] != pr.number or task["pr_url"] != pr.url
        if new_ref:
            self.db.add_event(task["id"], actor, EventType.PR_CREATED, f"PR #{pr.number}: {pr.url}", fields)
        if new_ref or task["pr_state"] != pr.state.value:
            if pr.state in {PRState.MERGED, PRState.CLOSED}:
                event = EventType.PR_MERGED if pr.state == PRState.MERGED else EventType.PR_CLOSED
                self.db.add_event(task["id"], actor, event, f"PR #{pr.number} {pr.state.value}: {pr.url}", fields)
            elif not new_ref:
                self.db.add_event(task["id"], actor, EventType.PR_UPDATED, f"PR #{pr.number} {pr.state.value}", fields)
        elif not new_ref:
            self.db.add_event(task["id"], actor, EventType.PR_UPDATED, f"PR #{pr.number} reference updated", fields)
        return updated

    def _pr_body(self, task: dict[str, Any]) -> str:
        # Later review/gate summaries must not replace the developer's report.
        report = next((item.get("summary") for item in reversed(task["stage_history"])
                       if item.get("artifacts", {}).get("branch_name") and item.get("summary")),
                      task.get("result_summary") or "")
        report_url = f"{self.settings.hub_public_url.rstrip('/')}/api/ui/tasks/{task['id']}"
        return (f"Task: {task['id']} — {task['title']}\n\n"
                f"{task['description'][:3000]}\n\n"
                f"## Executor report\n\n{report[:6000]}\n\n"
                f"[Full task and executor reports (Hub login required)]({report_url})\n\n"
                f"Branch: `{code_branch(task)}`\n"
                f"Commit: `{task['artifacts'].get('commit_sha') or 'see executor report'}`\n")

    def _ensure_review_pr(self, task_id: str) -> dict[str, Any]:
        task = self._get(task_id)
        if (task["status"] != TaskStatus.IN_REVIEW.value or pending_human_gate(task)
                or next_task_stage(task) is not None):
            return task
        branch = task_pr_branch(task)
        if (not branch and requires_published_task_branch(task)
                and (task["pr_state"] != PRState.NONE.value or task["pr_number"] is not None
                     or task["pr_url"] is not None or task["pr_base"] is not None)):
            # Research/read-only results can contain executor-reported branch
            # metadata. It is not a PR reference unless the task published its
            # own expected agent/<task_id> branch. Normalize stale state from
            # older Hub versions while preserving the raw artifact for audit.
            previous_pr = {
                "pr_number": task["pr_number"], "pr_url": task["pr_url"],
                "pr_state": task["pr_state"], "pr_base": task["pr_base"],
            }
            task = self.db.update_task(
                task_id, pr_number=None, pr_url=None,
                pr_state=PRState.NONE.value, pr_base=None,
            )
            self.db.add_event(
                task_id, "system", EventType.PR_UPDATED,
                "Cleared stale PR state because no published task-owned branch exists",
                {"reason": "no_published_task_branch",
                 "reported_branch": code_branch(task), **previous_pr},
            )
        if not branch:
            return task
        base = target_base(task)
        # Remote Git evidence is authoritative, including for legacy tasks that
        # predate the worker's `pushed` artifact. A stale exemption is revoked on
        # either a new diff or a failed check.
        comparison = None
        try:
            if branch != f"agent/{task_id}":
                raise GitHubError("published task branch does not match the expected agent/<task_id> ref")
            repo = self.github.repository(task["repo"])
            comparison = self.github.compare_branches(repo, base, branch)
        except GitHubError as exc:
            self.db.add_event(
                task_id, "system", EventType.PR_DIFF_CHECK_FAILED,
                f"PR diff check failed; keeping the PR gate: {exc}",
                {"branch": branch, "base": base, "reason": str(exc)},
            )
            if task["pr_state"] == PRState.NOT_REQUIRED.value:
                task = self.db.update_task(
                    task_id, pr_number=None, pr_url=None,
                    pr_state=PRState.NONE.value, pr_base=base,
                )
        if comparison is not None and not comparison.has_diff:
            if task["pr_state"] == PRState.MERGED.value:
                self.invalidate_pending_merge_jobs(
                    task_id, "Pull request was merged outside the Hub merge queue",
                    reject_running=False, superseded=True,
                )
                return task
            if task["pr_number"] is not None and self.github.enabled:
                # A merged PR often makes base and head identical. Sync its
                # recorded PR before treating the empty branch as an exemption.
                try:
                    pr = self.github.get(
                        self.github.repository(task["repo"]), task["pr_number"], branch, base,
                    )
                except GitHubError as exc:
                    self.db.add_event(
                        task_id, "system", EventType.PR_SYNC_FAILED,
                        f"PR sync failed: {exc}",
                    )
                    return task
                task = self._record_pr(task, pr)
                if task["pr_state"] == PRState.MERGED.value:
                    return task
        if (comparison is not None and not comparison.has_diff
                and task["artifacts"].get("pushed") is True):
            self.invalidate_pending_merge_jobs(
                task_id, "No code diff remains between task branch and target",
                reject_running=False,
            )
            if (task["pr_state"] != PRState.NOT_REQUIRED.value
                    or task["pr_number"] is not None or task["pr_url"] is not None
                    or task["pr_base"] != base):
                previous_pr = {"pr_number": task["pr_number"], "pr_url": task["pr_url"]}
                self.db.update_task(
                    task_id, pr_number=None, pr_url=None,
                    pr_state=PRState.NOT_REQUIRED.value, pr_base=base,
                )
                self.db.add_event(
                    task_id, "system", EventType.PR_NOT_REQUIRED,
                    f"No code diff between {branch} and {base}; PR is not required",
                    {"branch": branch, "base": base, "head_sha": comparison.head_sha,
                     "base_sha": comparison.base_sha, **previous_pr},
                )
            return self._get(task_id)
        if task["pr_state"] == PRState.NOT_REQUIRED.value:
            previous_pr = {"pr_number": task["pr_number"], "pr_url": task["pr_url"]}
            task = self.db.update_task(
                task_id, pr_number=None, pr_url=None,
                pr_state=PRState.NONE.value, pr_base=base,
            )
            self.db.add_event(
                task_id, "system", EventType.PR_UPDATED,
                f"No-diff exemption no longer verified for {branch} against {base}; PR required",
                {"branch": branch, "base": base, **previous_pr},
            )
        if task["pr_number"] or task["pr_state"] == PRState.MERGED.value:
            return task
        try:
            if not self.github.enabled:
                raise GitHubError("GITHUB_TOKEN is not configured")
            repo = self.github.repository(task["repo"])
            pr = self.github.ensure(repo, branch, base, f"[{task_id}] {task['title']}"[:256],
                                    self._pr_body(task),
                                    comparison.head_sha if comparison else task["artifacts"].get("commit_sha"))
        except GitHubError as exc:
            # PR creation is best effort: preserve in_review, report and notification.
            if task["pr_state"] != PRState.PENDING.value or task["pr_base"] != base:
                self.db.update_task(task_id, pr_state=PRState.PENDING.value, pr_base=base)
                self.db.add_event(task_id, "system", EventType.PR_PENDING,
                                  f"PR pending: {exc}. Create a PR manually and use set_task_pr, or retry with sync_pr_state.",
                                  {"pr_state": "pending", "pr_base": base, "reason": str(exc)})
            return self._get(task_id)
        return self._record_pr(task, pr)

    def sync_pr_state(self, task_id: str) -> dict[str, Any]:
        """Refresh a recorded PR; keep last known state on a safe, recorded failure.

        Called outside complete_task's transaction so a rejected completion does
        not roll back the refreshed state or its pr_closed/pr_merged event.
        """
        with self.db.transaction():
            task = self._get(task_id)
            job = self.db.get_merge_job(task["merge_job_id"]) if task.get("merge_job_id") else None
            if job and job["status"] == "succeeded" and self._current_merge(job):
                # A verified normal Git push is authoritative even if GitHub's
                # PR view has not caught up or no API credential is configured.
                updated = self.db.update_task(task_id, pr_state=PRState.MERGED.value)
                if task["pr_state"] != PRState.MERGED.value:
                    self.db.add_event(task_id, "system", EventType.PR_MERGED,
                                      f"Merge queue verified commit {job['merge_commit_sha']}",
                                      {"merge_job_id": job["id"],
                                       "merge_commit_sha": job["merge_commit_sha"]})
                return updated
            task = self._ensure_review_pr(task_id)
            if task["pr_state"] == PRState.NOT_REQUIRED.value:
                return task
            branch = task_pr_branch(task)
            if not branch or not task["pr_number"] or not self.github.enabled:
                return task
            try:
                pr = self.github.get(self.github.repository(task["repo"]), task["pr_number"], branch, target_base(task))
            except GitHubError as exc:
                self.db.add_event(task_id, "system", EventType.PR_SYNC_FAILED, f"PR sync failed: {exc}")
                return task
            return self._record_pr(task, pr)

    def set_task_pr(self, task_id: str, pr_number: int, pr_state: str = "open",
                    pr_url: str | None = None, pr_base: str | None = None,
                    actor: str = "muse") -> dict[str, Any]:
        """Orchestrator-only manual fallback. Executors cannot set trusted PR state."""
        with self.db.transaction():
            task = self._get(task_id)
            if TaskStatus(task["status"]) in TERMINAL_STATUSES:
                raise EngineError("cannot replace the PR of a terminal task")
            if not task_pr_branch(task):
                raise EngineError("PR reference requires a published task-owned agent/<task_id> branch")
            if type(pr_number) is not int or pr_number <= 0 or pr_state not in {"open", "merged", "closed"}:
                raise EngineError("pr_number must be positive; pr_state must be open/merged/closed")
            try:
                url = self.github.pr_url(self.github.repository(task["repo"]), pr_number)
            except GitHubError as exc:
                raise EngineError(str(exc)) from None
            if pr_url is not None and pr_url != url:
                raise EngineError("pr_url must match the task GitHub repository and pr_number")
            base = pr_base if pr_base is not None else target_base(task)
            if not base.strip() or base != base.strip():
                raise EngineError("pr_base must be a nonblank branch name without surrounding whitespace")
            return self._record_pr(task, PullRequest(pr_number, url, PRState(pr_state), base), actor)

    def _merge_session_ref(
        self, task: dict[str, Any], stage: str, ref: dict[str, Any]
    ) -> dict[str, Any]:
        refs = dict(task["session_refs"])
        refs[stage] = {**refs.get(stage, {}), **ref}
        return refs

    def _clear_reusable_session_keys(
        self, task: dict[str, Any], stage: str
    ) -> list[str]:
        """Remove provider session IDs so a retry cannot resume an exhausted thread."""
        refs = dict(task["session_refs"])
        stage_ref = dict(refs.get(stage) or {})
        cleared = [key for key in _REUSABLE_SESSION_KEYS if key in stage_ref]
        if cleared:
            for key in cleared:
                stage_ref.pop(key, None)
            refs[stage] = stage_ref
            self.db.update_task(task["id"], session_refs=refs)
        return cleared

    def _design_attachment_ids(self, task: dict[str, Any]) -> list[str]:
        previous = set(task["session_refs"].get("design", {}).get("attachment_ids_before", []))
        return [a["id"] for a in self.list_attachments(task["id"]) if a["id"] not in previous]

    @staticmethod
    def _stage_fields(task: dict[str, Any], stage: StageDef, *, executor: str | None = None) -> dict[str, Any]:
        stage = task_stage(task, stage.name)
        return {"stage_executor": executor or stage.default_executor,
                "permission_mode": stage.default_permission,
                "model": stage.model, "effort": stage.effort}

    def _finish_attempt(self, task: dict[str, Any], outcome: str, summary: str | None = "",
                        *, verdict: str | None = None, artifacts: dict[str, Any] | None = None,
                        attachment_ids: list[str] | None = None) -> None:
        """Retain complete reports and routing for every claim, including legacy claims."""
        stage = task["current_stage"]
        ref = task["session_refs"].get(stage, {})
        claim_id = ref.get("claim_id")
        history = list(self._get(task["id"])["stage_history"])
        index = next((i for i in range(len(history) - 1, -1, -1)
                      if history[i]["attempt_id"] == claim_id and history[i]["stage"] == stage), None)
        if index is None:
            # A task that was running during migration has no claim history yet.
            history.append({"stage": stage, "attempt_id": claim_id or uuid4().hex,
                            "executor": task["stage_executor"], "worker_id": ref.get("worker_id"),
                            "role": task_stage(task).role, "started_at": task.get("started_at"),
                            "outcome": "running"})
            index = len(history) - 1
        if history[index]["outcome"] != "running":
            return
        if self.settings.agent_registry_enabled and "identity_mapping_status" not in history[index]:
            history[index].update(self.db.agent_registry.attempt_identity_fields(history[index]))
        before = set(ref.get("attachment_ids_before", []))
        evidence = [a["id"] for a in self.list_attachments(task["id"]) if a["id"] not in before]
        history[index] = {**history[index], "outcome": outcome, "summary": summary or "",
                          "verdict": verdict, "artifacts": artifacts or {},
                          "attachment_ids": list(dict.fromkeys(evidence + (attachment_ids or []))),
                          "finished_at": now_iso()}
        self.db.update_task(task["id"], stage_history=history)

    def _record_gate_decision(self, task: dict[str, Any], summary: str, approved: bool, actor: str) -> None:
        self._require_authenticated_human_actor(actor)
        stage = task_stage(task)
        history = list(task["stage_history"])
        verdict = "approved" if approved else "changes_requested"
        decision = {"stage": stage.name, "attempt_id": uuid4().hex,
                    "executor": "human", "role": stage.role, "actor": actor,
                    "outcome": "completed" if approved else "rejected", "verdict": verdict,
                    "summary": summary, "started_at": now_iso(), "finished_at": now_iso(),
                    "artifacts": {}, "attachment_ids": []}
        if self.settings.agent_registry_enabled:
            decision.update(self.db.agent_registry.attempt_audit_fields(
                worker_id="",
                executor="human",
                actor=actor,
                project_id=task.get("repo"),
                required_permissions=stage.required_permissions,
                session_permissions_max=stage.session_permissions_max,
                required_capabilities=stage.required_capabilities,
            ))
        decision.update({
            "human_principal_agent_id": "human-ning",
            "human_principal_source": "authenticated_dashboard_session",
        })
        history.append(decision)
        self.db.update_task(task["id"], stage_history=history)

    @staticmethod
    def _require_authenticated_human_actor(actor: str) -> None:
        # Only dashboard routes protected by the admin session currently have
        # a verifiable human principal. Muse MCP's `actor=muse` is an agent
        # identity and cannot stand in for human approval.
        if actor != "admin":
            raise EngineError(
                "human decision requires an authenticated human dashboard session; "
                "Muse MCP cannot prove human approval"
            )

    def agent_shadow_report(self) -> dict[str, Any]:
        """Read current routing inputs and compare candidates without side effects."""
        if not self.settings.agent_registry_enabled or not self.settings.agent_shadow_enabled:
            raise EngineError("agent shadow report is disabled")
        with self.db.read_snapshot():
            generated_at = now_iso()
            tasks = self.db.list_tasks(limit=-1)
            workers = self.db.list_workers(as_of=generated_at)
            enabled_projects = {
                setting["project_id"] for setting in self.db.auto_assignment.list_projects()
                if setting["enabled"]
            }
            if enabled_projects:
                workers = self._workers_with_authoritative_load(workers)
            registry = self.db.agent_registry.snapshot()
            dot_routing = self.dot.shadow_routing_snapshot(
                self.settings.dot_principal_id,
                self.settings.dot_worker_id,
            )
            report = build_shadow_report(
                tasks=tasks,
                workers=workers,
                registry=registry,
                dot_routing=dot_routing,
                generated_at=generated_at,
                lease_seconds=self.settings.lease_seconds,
                dot_enabled=self.settings.dot_enabled,
                dot_worker_id=self.settings.dot_worker_id,
            )
            assignments = {
                (assignment["task_id"], assignment["stage"]): assignment
                for assignment in self.db.auto_assignment.list_assignments()
            }

            compared = 0
            consistent = 0
            mismatched_task_ids = []
            for task in report["tasks"]:
                project_id = task.get("project_id") or "_none"
                enabled = project_id in enabled_projects
                assignment = assignments.get((task["task_id"], task["stage"]))
                task["auto_assignment"] = {
                    "enabled": enabled,
                    "status": assignment["status"] if assignment else "not_evaluated",
                    "reason": assignment["decision_reason"] if assignment else None,
                    "selected": self._assignment_candidate(assignment) if assignment else None,
                    "lease_expires_at": assignment["lease_expires_at"] if assignment else None,
                }
                if not enabled:
                    continue

                if task.get("executor") == "dot":
                    task["actual_vs_shadow"] = {
                        "consistent": None,
                        "state": "dot_path_out_of_scope",
                        "selected_is_shadow_candidate": None,
                    }
                    continue

                actual = self._assignment_candidate(assignment) if assignment else None
                shadow_candidates = task.get("shadow_candidates", [])
                matches = bool(actual and any(
                    self._candidate_identity(actual) == self._candidate_identity(candidate)
                    for candidate in shadow_candidates
                ))
                if assignment and assignment["status"] in {"assigned", "assigned_human", "claimed"}:
                    is_consistent = matches
                    state = "selected_candidate_matches_shadow" if matches else "selected_candidate_missing_from_shadow"
                elif assignment and assignment["status"] == "refused":
                    is_consistent = not shadow_candidates
                    state = "no_candidate_in_shadow" if is_consistent else "shadow_candidate_not_assigned"
                else:
                    is_consistent = None
                    state = "not_evaluated"
                task["actual_vs_shadow"] = {
                    "consistent": is_consistent,
                    "state": state,
                    "selected_is_shadow_candidate": matches if actual else None,
                    "shadow_candidate_count": len(shadow_candidates),
                }
                if is_consistent is not None:
                    compared += 1
                    if is_consistent:
                        consistent += 1
                    else:
                        mismatched_task_ids.append(task["task_id"])

            if enabled_projects:
                report["mode"] = "actual_vs_shadow"
                report["report_version"] = 4
                report["dispatch_authority"] = "per_project_auto_assignment_and_legacy_routes"
            report["auto_assignment_consistency"] = {
                "policy_version": ASSIGNMENT_POLICY_VERSION,
                "enabled_projects": sorted(enabled_projects),
                "tasks_compared": compared,
                "consistent_tasks": consistent,
                "mismatched_task_ids": mismatched_task_ids,
            }
            return report

    @staticmethod
    def _assignment_candidate(assignment: dict[str, Any] | None) -> dict[str, Any] | None:
        if not assignment or not assignment.get("agent_id"):
            return None
        return {
            "agent_id": assignment["agent_id"],
            "agent_instance_id": assignment["agent_instance_id"],
            "worker_id": assignment["worker_id"],
            "executor": assignment["executor"],
        }

    @staticmethod
    def _candidate_identity(candidate: dict[str, Any]) -> tuple[Any, ...]:
        return (
            candidate.get("agent_id"),
            candidate.get("agent_instance_id"),
            candidate.get("worker_id"),
            candidate.get("executor"),
        )

    def _workers_with_authoritative_load(self, workers: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Use Hub-owned task locks for assignment capacity, never heartbeat claims."""
        result = []
        for worker in workers:
            current = dict(worker)
            counts = self.db.running_counts_by_executor(worker["id"], worker["capabilities"])
            current["running_count"] = sum(counts.values())
            current["running_by_executor"] = counts
            result.append(current)
        return result

    @staticmethod
    def _workers_with_assignment_reservations(
        workers: list[dict[str, Any]],
        assignments: list[dict[str, Any]],
        *,
        exclude_task_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Add active auto-assignment leases to a worker capacity snapshot."""
        result = []
        for worker in workers:
            current = dict(worker)
            running_by_executor = dict(current.get("running_by_executor", {}))
            running_count = int(current.get("running_count", 0))
            for assignment in assignments:
                if (assignment.get("task_id") == exclude_task_id
                        or assignment.get("worker_id") != worker["id"]):
                    continue
                executor = assignment.get("executor")
                if not executor or executor == "human":
                    continue
                running_count += 1
                running_by_executor[executor] = running_by_executor.get(executor, 0) + 1
            current["running_count"] = running_count
            current["running_by_executor"] = running_by_executor
            result.append(current)
        return result

    def auto_assign_queued(self) -> dict[str, Any]:
        """Reserve eligible queued nodes for enabled projects with an expiring lease."""
        if not self.settings.agent_registry_enabled:
            return {"assigned": 0, "refused": 0, "skipped": 0, "enabled": False}

        counts = {"assigned": 0, "refused": 0, "skipped": 0}
        with self.db.transaction():
            generated_at = now_iso()
            enabled_projects = {
                setting["project_id"] for setting in self.db.auto_assignment.list_projects()
                if setting["enabled"]
            }
            if not enabled_projects:
                return {**counts, "enabled": True, "enabled_projects": []}

            tasks = self.db.list_tasks(limit=-1)
            workers = self._workers_with_authoritative_load(
                self.db.list_workers(self.settings.lease_seconds, as_of=generated_at)
            )
            registry = self.db.agent_registry.snapshot()
            dot_routing = self.dot.shadow_routing_snapshot(
                self.settings.dot_principal_id, self.settings.dot_worker_id,
            )
            report = build_shadow_report(
                tasks=tasks,
                workers=workers,
                registry=registry,
                dot_routing=dot_routing,
                generated_at=generated_at,
                lease_seconds=self.settings.lease_seconds,
                dot_enabled=self.settings.dot_enabled,
                dot_worker_id=self.settings.dot_worker_id,
            )
            evaluations = {item["task_id"]: item for item in report["tasks"]}
            task_by_id = {task["id"]: task for task in tasks}
            worker_by_id = {worker["id"]: worker for worker in workers}
            reserved_by_agent: dict[str, int] = {}
            reserved_by_worker: dict[str, int] = {}
            reserved_by_worker_executor: dict[tuple[str, str], int] = {}
            for assignment in self.db.auto_assignment.active_assignments(as_of=generated_at):
                assigned_task = task_by_id.get(assignment["task_id"])
                if (not assigned_task or assigned_task["status"] != TaskStatus.QUEUED.value
                        or assigned_task["current_stage"] != assignment["stage"]):
                    self.db.auto_assignment.release_stale_assignment(
                        assignment["task_id"], assignment["stage"],
                        reason="task_not_queued_or_stage_changed",
                    )
                    continue
                if assignment["project_id"] not in enabled_projects or assignment["executor"] == "human":
                    continue
                reserved_by_agent[assignment["agent_id"]] = reserved_by_agent.get(assignment["agent_id"], 0) + 1
                reserved_by_worker[assignment["worker_id"]] = reserved_by_worker.get(assignment["worker_id"], 0) + 1
                key = (assignment["worker_id"], assignment["executor"])
                reserved_by_worker_executor[key] = reserved_by_worker_executor.get(key, 0) + 1

            queued = [task for task in tasks if (
                task["status"] == TaskStatus.QUEUED.value
                and (task.get("repo") or "_none") in enabled_projects
                and not self._has_requirement_graph(task["id"])
            )]
            queued.sort(key=lambda task: (task.get("created_at") or "", task["id"]))
            for task in queued:
                stage = task_stage(task)
                project_id = task.get("repo") or "_none"
                try:
                    self._preflight_dispatch(task, dispatch=True)
                except EngineError as exc:
                    self._record_assignment_refusal(
                        task,
                        stage,
                        project_id,
                        exc.code,
                        [{"allowed": False, "reason": exc.code,
                          "missing_capabilities": exc.context.get("missing_capabilities", []),
                          "missing_permissions": exc.context.get("missing_permissions", [])}],
                    )
                    counts["refused"] += 1
                    continue
                evaluation = evaluations.get(task["id"], {})
                current = self.db.auto_assignment.get_assignment(task["id"], stage.name)
                if current and current["status"] in {"assigned", "assigned_human"}:
                    if current["status"] == "assigned_human":
                        candidate_set = evaluation.get("shadow_candidates", [])
                        if any(self._candidate_identity(current) == self._candidate_identity(candidate)
                               for candidate in candidate_set):
                            counts["skipped"] += 1
                            continue
                    elif current["lease_expires_at"] and current["lease_expires_at"] > generated_at:
                        candidate_set = evaluation.get("shadow_candidates", [])
                        if any(self._candidate_identity(current) == self._candidate_identity(candidate)
                               for candidate in candidate_set):
                            counts["skipped"] += 1
                            continue
                        self._remove_assignment_reservation(
                            current, reserved_by_agent, reserved_by_worker,
                            reserved_by_worker_executor,
                        )
                    else:
                        self.db.auto_assignment.mark_expired(
                            task["id"], stage.name, lease_token=current["claim_token"],
                        )
                        self._remove_assignment_reservation(
                            current, reserved_by_agent, reserved_by_worker,
                            reserved_by_worker_executor,
                        )

                if stage.default_executor == "dot":
                    self._record_assignment_refusal(
                        task,
                        stage,
                        project_id,
                        "dot_dispatch_path_out_of_scope",
                        self._reported_candidates(evaluation),
                    )
                    counts["refused"] += 1
                    continue

                if stage.default_executor == "human" or stage.human_gate:
                    reason = "human_node_not_in_auto_assignment_scope"
                    self._record_assignment_refusal(
                        task, stage, project_id, reason, self._reported_candidates(evaluation),
                    )
                    counts["refused"] += 1
                    continue

                candidate_evaluations = [
                    {**candidate, "shadow_allowed": False}
                    for candidate in evaluation.get("shadow_rejections", [])
                ]
                eligible = []
                for candidate in evaluation.get("shadow_candidates", []):
                    if stage.default_executor == "auto":
                        worker = worker_by_id.get(candidate["worker_id"])
                        legacy_executor = next((name for name in ("codex", "antigravity")
                                                if worker and name in worker["capabilities"]), None)
                        if candidate["executor"] != legacy_executor:
                            candidate_evaluations.append({
                                **candidate,
                                "allowed": False,
                                "shadow_allowed": True,
                                "reason": "legacy_auto_executor_mismatch",
                                "legacy_executor": legacy_executor,
                            })
                            continue
                    rejection = self._assignment_capacity_rejection(
                        candidate,
                        worker_by_id,
                        reserved_by_agent,
                        reserved_by_worker,
                        reserved_by_worker_executor,
                    )
                    if rejection:
                        candidate_evaluations.append({
                            **candidate, **rejection, "shadow_allowed": True,
                        })
                    else:
                        eligible.append(candidate)
                        candidate_evaluations.append({
                            **candidate, "allowed": True, "shadow_allowed": True,
                        })

                if eligible:
                    eligible.sort(key=lambda candidate: self._assignment_candidate_rank(
                        candidate, worker_by_id, reserved_by_agent, reserved_by_worker,
                        reserved_by_worker_executor,
                    ))
                    selected = {
                        key: eligible[0][key]
                        for key in ("agent_id", "agent_instance_id", "worker_id", "executor")
                    }
                    human_assignment = selected["executor"] == "human"
                    lease_token = None if human_assignment else uuid4().hex
                    lease_expires_at = None if human_assignment else iso(
                        now_dt() + timedelta(seconds=self.settings.lease_seconds)
                    )
                    fingerprint = self._assignment_fingerprint(
                        task["id"], stage.name, project_id, candidate_evaluations, selected, None,
                    )
                    self.db.auto_assignment.record_decision(
                        task_id=task["id"], stage=stage.name, project_id=project_id,
                        status="assigned_human" if human_assignment else "assigned",
                        candidates=candidate_evaluations,
                        fingerprint=fingerprint,
                        selected=selected,
                        lease_token=lease_token,
                        lease_expires_at=lease_expires_at,
                    )
                    if not human_assignment:
                        self._add_assignment_reservation(
                            selected, reserved_by_agent, reserved_by_worker,
                            reserved_by_worker_executor,
                        )
                    counts["assigned"] += 1
                else:
                    reason = self._assignment_refusal_reason(evaluation, candidate_evaluations)
                    self._record_assignment_refusal(
                        task, stage, project_id, reason, candidate_evaluations,
                    )
                    counts["refused"] += 1

        return {
            **counts,
            "enabled": True,
            "enabled_projects": sorted(enabled_projects),
            "policy_version": ASSIGNMENT_POLICY_VERSION,
        }

    @staticmethod
    def _reported_candidates(evaluation: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            *evaluation.get("shadow_candidates", []),
            *evaluation.get("shadow_rejections", []),
        ]

    @staticmethod
    def _remove_assignment_reservation(
        assignment: dict[str, Any],
        reserved_by_agent: dict[str, int],
        reserved_by_worker: dict[str, int],
        reserved_by_worker_executor: dict[tuple[str, str], int],
    ) -> None:
        if assignment["executor"] == "human":
            return
        for counter, key in (
            (reserved_by_agent, assignment["agent_id"]),
            (reserved_by_worker, assignment["worker_id"]),
            (reserved_by_worker_executor, (assignment["worker_id"], assignment["executor"])),
        ):
            counter[key] = max(0, counter.get(key, 0) - 1)

    @staticmethod
    def _add_assignment_reservation(
        selected: dict[str, Any],
        reserved_by_agent: dict[str, int],
        reserved_by_worker: dict[str, int],
        reserved_by_worker_executor: dict[tuple[str, str], int],
    ) -> None:
        reserved_by_agent[selected["agent_id"]] = reserved_by_agent.get(selected["agent_id"], 0) + 1
        reserved_by_worker[selected["worker_id"]] = reserved_by_worker.get(selected["worker_id"], 0) + 1
        key = (selected["worker_id"], selected["executor"])
        reserved_by_worker_executor[key] = reserved_by_worker_executor.get(key, 0) + 1

    @staticmethod
    def _assignment_capacity_rejection(
        candidate: dict[str, Any],
        workers: dict[str, dict[str, Any]],
        reserved_by_agent: dict[str, int],
        reserved_by_worker: dict[str, int],
        reserved_by_worker_executor: dict[tuple[str, str], int],
    ) -> dict[str, Any] | None:
        if candidate["executor"] == "human":
            return None
        worker = workers.get(candidate["worker_id"])
        if worker is None:
            return {"allowed": False, "reason": "offline"}
        worker_used = int(worker.get("running_count", 0)) + reserved_by_worker.get(worker["id"], 0)
        worker_limit = worker.get("max_concurrency")
        if worker_limit is not None and worker_used >= int(worker_limit):
            return {
                "allowed": False, "reason": "no_capacity", "capacity_scope": "worker",
                "running": worker_used, "limit": int(worker_limit),
            }
        limits = candidate.get("capacity_limits") or {}
        agent_limit = limits.get("agent")
        agent_used = int(candidate.get("agent_running", 0)) + reserved_by_agent.get(candidate["agent_id"], 0)
        if agent_limit is not None and agent_used >= int(agent_limit):
            return {
                "allowed": False, "reason": "no_capacity", "capacity_scope": "agent",
                "running": agent_used, "limit": int(agent_limit),
            }
        executor_limits = [
            int(value) for value in (limits.get("executor"), limits.get("instance"))
            if value is not None
        ]
        if executor_limits:
            key = (worker["id"], candidate["executor"])
            executor_used = int(worker.get("running_by_executor", {}).get(candidate["executor"], 0))
            executor_used += reserved_by_worker_executor.get(key, 0)
            executor_limit = min(executor_limits)
            if executor_used >= executor_limit:
                return {
                    "allowed": False, "reason": "no_capacity", "capacity_scope": "executor",
                    "running": executor_used, "limit": executor_limit,
                }
        return None

    @staticmethod
    def _assignment_candidate_rank(
        candidate: dict[str, Any],
        workers: dict[str, dict[str, Any]],
        reserved_by_agent: dict[str, int],
        reserved_by_worker: dict[str, int],
        reserved_by_worker_executor: dict[tuple[str, str], int],
    ) -> tuple[Any, ...]:
        worker = workers.get(candidate["worker_id"], {})
        executor_key = (candidate["worker_id"], candidate["executor"])
        return (
            int(candidate.get("agent_running", 0)) + reserved_by_agent.get(candidate["agent_id"], 0),
            int(worker.get("running_count", 0)) + reserved_by_worker.get(candidate["worker_id"], 0),
            int(worker.get("running_by_executor", {}).get(candidate["executor"], 0))
            + reserved_by_worker_executor.get(executor_key, 0),
            candidate["agent_id"],
            candidate["agent_instance_id"],
        )

    @staticmethod
    def _assignment_refusal_reason(
        evaluation: dict[str, Any], candidates: list[dict[str, Any]],
    ) -> str:
        task_rejection = evaluation.get("task_rejection")
        if task_rejection:
            return task_rejection
        reasons = {candidate.get("reason") for candidate in candidates}
        if "no_capacity" in reasons:
            return "capacity_full"
        if reasons & {"offline", "draining", "preferred_worker_online"}:
            return "all_candidates_offline_or_deferred"
        if "agent_paused" in reasons:
            return "all_candidates_paused"
        if reasons & {"missing_capabilities", "missing_live_capabilities", "legacy_auto_executor_mismatch"}:
            return "missing_capabilities"
        if reasons & {"no_project_grant", "missing_permissions", "session_permissions_max_excludes_required"}:
            return "missing_permissions"
        if "sensitive_permission_requires_human_agent" in reasons:
            return "human_only_candidate_required"
        if "pin_mismatch" in reasons or "pinned_agent_not_registered_for_executor" in reasons:
            return "pinned_agent_unavailable"
        if "executor_unavailable" in reasons:
            return "executor_unavailable"
        return "no_eligible_candidate"

    def _record_assignment_refusal(
        self,
        task: dict[str, Any],
        stage,
        project_id: str,
        reason: str,
        candidates: list[dict[str, Any]],
    ) -> None:
        fingerprint = self._assignment_fingerprint(
            task["id"], stage.name, project_id, candidates, None, reason,
        )
        self.db.auto_assignment.record_decision(
            task_id=task["id"],
            stage=stage.name,
            project_id=project_id,
            status="refused",
            candidates=candidates,
            fingerprint=fingerprint,
            reason=reason,
        )

    @staticmethod
    def _assignment_fingerprint(
        task_id: str,
        stage: str,
        project_id: str,
        candidates: list[dict[str, Any]],
        selected: dict[str, Any] | None,
        reason: str | None,
    ) -> str:
        raw = json.dumps({
            "policy_version": ASSIGNMENT_POLICY_VERSION,
            "task_id": task_id,
            "stage": stage,
            "project_id": project_id,
            "candidates": candidates,
            "selected": selected,
            "reason": reason,
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
    # -------------------------------------------------------------- create

    @staticmethod
    def _check_release_permissions(
        key: str, actions: set[str], declared: set[str], *, invalid_route: bool = False,
    ) -> None:
        missing = sorted(actions - declared)
        if missing or invalid_route:
            raise EngineError(
                f"{key}: {'missing ' if missing else ''}{', '.join(missing or sorted(actions))} "
                "required_permissions. Merge and deploy are human-only. Use an interactive "
                "external release leaf, never an automatic worker or server-ops alone.",
                code="release_permission_conflict", field="required_permissions",
                context={"node_key": key, "missing_permissions": missing,
                         "human_only_permissions": sorted(actions)},
            )

    @staticmethod
    def _require_release_scope(key: str, actions: set[str], intent: ReleaseIntent | None) -> None:
        if not actions:
            return
        missing = []
        if intent is None or intent.operation != "execute":
            missing.append("operation=execute")
        if "pr.merge" in actions and (intent is None or not intent.target_branch):
            missing.append("target_branch")
        if "deploy" in actions and (intent is None or not intent.environment):
            missing.append("environment")
        if missing or intent is None or actions != intent.permissions:
            raise EngineError(
                f"{key}: an explicit release scope is required for {', '.join(sorted(actions))}; "
                f"missing or mismatched scope: {', '.join(missing or ['permissions'])}",
                code="release_scope_required", field="release",
                context={"node_key": key, "actions": sorted(actions), "missing_scope": missing},
            )

    @staticmethod
    def _require_cue_controls(unit: str, missing: list[str]) -> None:
        if missing:
            raise EngineError(
                f"Cue cannot run {unit}: missing {', '.join(missing)}. "
                "Please reroute to an agent with the required capabilities before dispatch.",
                code="agent_capability_conflict",
                context={"executor": "cue", "unit": unit, "missing_capabilities": missing,
                         "agent_capabilities": cue_capabilities()},
            )

    @staticmethod
    def _node_cue_missing(
        task: dict[str, Any], node: dict[str, Any], routing: dict[str, Any],
    ) -> list[str]:
        # A custom graph's root brief can describe work assigned to a sibling.
        config = node.get("legacy_stage_config") or {}
        fields = [node["instruction"], node["acceptance"], str(config.get("prompt_contract") or "")]
        # The legacy mapper omits the title and can replace the description
        # with a stage prompt. Preserve the brief on mapped stages only.
        if (config.get("name") == node["node_key"]
                and node["node_id"] == f"node:{task['id']}:{node['node_key']}"):
            fields.extend([task["title"], task.get("description") or "", str(config.get("label") or "")])
        return cue_missing(routing["required_capabilities"], *fields)

    def _preflight_dispatch(
        self, task: dict[str, Any], nodes: list[GraphNode] | None = None, *,
        child: bool = False, check_keys: bool = False, dispatch: bool = False,
    ) -> None:
        self._preflight_release(task, nodes, child=child, check_keys=check_keys, dispatch=dispatch)
        if nodes is None:
            stages = [task_stage(task)] if dispatch else [
                task_stage(task, raw["name"]) for raw in task["plan"]["stages"]
            ]
            for stage in stages:
                executor = task.get("stage_executor") if dispatch else stage.default_executor
                if executor == "cue" or stage.pinned_agent_id == "cue":
                    self._require_cue_controls(stage.name, cue_stage_missing(task, stage))
            return
        for node in nodes:
            if node.kind != "agent" or node.execution_mode != "auto":
                continue
            data = node.model_dump()
            routing = self._graph_node_routing(task, data)
            if node.can_expand and routing["executor"] == "dot":
                raise EngineError(
                    "Dot's current protocol does not expose expand_plan; set can_expand=false",
                    code="graph_executor_contract_unsupported",
                    context={"node_key": node.node_key, "executor": "dot"},
                )
            if child and (reason := self._graph_executor_contract_rejection(
                data, routing["executor"],
            )):
                raise EngineError(
                    f"child Node {node.node_key} cannot run on {routing['executor']}: {reason}",
                    code="graph_executor_contract_unsupported",
                    context={"node_key": node.node_key, "executor": routing["executor"],
                             "reason": reason},
                )
            if routing["executor"] == "cue" or routing["pinned_agent_id"] == "cue":
                self._require_cue_controls(node.node_key, self._node_cue_missing(task, data, routing))

    @staticmethod
    def _graph_executor_contract_rejection(node: dict[str, Any], executor: str) -> str | None:
        """Describe graph execution contracts that the registered adapters cannot enforce."""
        if node.get("kind") != "agent" or node.get("execution_mode") != "auto":
            return None
        if executor == "auto":
            return None
        permission_mode = node.get("permission_mode")
        if executor == "codex" and permission_mode == "readonly":
            return "Codex cannot prove read-only isolation for graph Nodes"
        if executor == "antigravity" and (
            permission_mode != "workspace-write"
            or "server-ops" not in set(node.get("required_capabilities") or [])
        ):
            return "Antigravity graph execution requires a server-ops workspace-write Node"
        if executor == "cue" and permission_mode != "readonly":
            return "Cue graph Nodes currently support read-only work only"
        if executor == "dot" and node.get("can_expand"):
            return "Dot's current protocol does not expose expand_plan"
        if executor not in {"codex", "antigravity", "cue", "dot"}:
            return "no graph-capable worker adapter is registered for this executor"
        return None

    def _preflight_release(
        self, task: dict[str, Any], nodes: list[GraphNode] | None = None, *,
        child: bool = False, check_keys: bool = False, dispatch: bool = False,
    ) -> None:
        """Check the plan on admission. At dispatch check only the selected unit."""
        plan = task.get("plan") or {}
        intent = ReleaseIntent.model_validate(plan["release"]) if plan.get("release") else None
        if child and intent and intent.node_key in {
            node.node_key for node in nodes or []
        }:
            raise EngineError("release permissions cannot be propagated to a child", code="invalid_graph")
        if intent and intent.target_branch and intent.target_branch != target_base(task):
            raise EngineError("release target_branch must match the task PR base", code="invalid_arguments")
        # A historical graph can contain a held release tail. Never apply that
        # tail's instructions to a sibling, or the whole brief to a reviewer.
        check_brief = not dispatch
        if dispatch and nodes is None:
            check_brief = task.get("current_stage") == "execute" and len(plan.get("stages", [])) == 1
        elif dispatch and nodes and nodes[0].node_key == "execute":
            check_brief = not self.db.query_one(
                "SELECT 1 FROM nodes WHERE task_id=? AND node_id<>? LIMIT 1",
                (task["id"], nodes[0].node_id),
            )
        brief = set()
        if not child and check_brief:
            brief = release_actions(task["title"], task.get("description"), task.get("acceptance_criteria"))
        covered: set[str] = set()
        if nodes is None:
            stages = [task_stage(task)] if dispatch else [
                task_stage(task, raw["name"]) for raw in plan.get("stages", [])
            ]
            if intent and not dispatch and not any(stage.name == intent.node_key for stage in stages):
                raise EngineError("unknown release stage", code="invalid_arguments")
            for stage in stages:
                declared = set(stage.required_permissions) & RELEASE_PERMISSIONS
                actions = release_actions(stage.label, stage.prompt_contract)
                if intent and intent.node_key == stage.name:
                    if declared - intent.permissions:
                        raise EngineError("stage permissions exceed release scope", code="release_permission_conflict")
                    actions |= intent.permissions
                    if intent.operation == "approve" and not stage.human_gate:
                        raise EngineError("release approval requires a human gate", code="invalid_arguments")
                required_actions = actions | (brief & declared)
                if required_actions:
                    self._check_release_permissions(
                        stage.name, required_actions, declared,
                        invalid_route=not task.get("repo") or not stage.human_gate,
                    )
                    if intent and intent.node_key == stage.name:
                        self._require_release_scope(stage.name, required_actions, intent)
                covered.update(declared)
        else:
            if intent and not child and not dispatch and not any(node.node_key == intent.node_key for node in nodes):
                raise EngineError("unknown release Node", code="invalid_arguments")
            for node in nodes:
                scoped = intent if intent and intent.node_key == node.node_key else None
                if scoped and (scoped.operation == "approve") != (node.kind == "approval"):
                    raise EngineError("release operation does not match Node kind", code="invalid_arguments")
                if node.kind == "approval":
                    continue
                declared = set(node.required_permissions) & RELEASE_PERMISSIONS
                actions = declared | release_actions(
                    node.instruction, node.acceptance,
                    key=node.node_key if (check_keys or child) and not scoped else "",
                )
                if (dispatch and task["id"] == _T704_RECOVERY_TASK_ID
                        and historical_release_leaf(task["id"], self._load_requirement_graph(
                            self.db._conn, task["id"],
                        ), node.node_id)):
                    raise EngineError(
                        "historical release work requires external human operation and attestation",
                        code="release_permission_conflict",
                    )
                if scoped:
                    if declared - scoped.permissions:
                        raise EngineError("Node permissions exceed release scope", code="release_permission_conflict")
                    actions |= scoped.permissions
                if not actions:
                    continue
                self._check_release_permissions(
                    node.node_key, actions, declared,
                    invalid_route=(
                        child or not task.get("repo") or node.execution_mode != "interactive"
                        or node.can_expand or node.required_gate or node.require_verdict
                        or node.require_code_delivery or node.permission_mode != "readonly"
                        or node.workspace_policy != "none" or bool(covered)
                        or (scoped is not None and scoped.operation != "execute")
                        or any(node.node_id in other.depends_on for other in nodes)
                    ),
                )
                is_registered_legacy = (
                    task["id"] == _T704_RECOVERY_TASK_ID
                    and historical_release_leaf(
                        task["id"], self._load_requirement_graph(self.db._conn, task["id"]), node.node_id,
                    )
                )
                if not is_registered_legacy:
                    self._require_release_scope(node.node_key, actions, scoped)
                covered.update(declared)
        if not child:
            self._check_release_permissions("task", brief, covered)

    def create_task(
        self,
        data: TaskCreate,
        actor: str = "muse",
        *,
        source_task_id: str | None = None,
        force_draft: bool = False,
    ) -> dict[str, Any]:
        with self.db.transaction():
            depth = 0
            if data.parent_id:
                parent = self._get(data.parent_id)
                depth = parent["depth"] + 1
            for dep in data.depends_on:
                self._get(dep)
            config = self.workflow_config.get()
            try:
                plan = build_plan(data, config.catalog)
            except ValueError as exc:
                raise EngineError(str(exc)) from exc
            self._validate_plan_pins(plan, data.repo)
            stage = StageDef.model_validate(plan["stages"][0])
            task_id = self.db.next_task_id()
            now = now_iso()
            draft = data.draft or force_draft
            if not draft:
                self._preflight_dispatch({**data.model_dump(), "plan": plan})
            initial_status = TaskStatus.DRAFT if draft else TaskStatus.IN_REVIEW if stage.human_gate else TaskStatus.QUEUED
            self.db.insert_task(
                {
                    "id": task_id,
                    "parent_id": data.parent_id,
                    "source_task_id": source_task_id,
                    "depth": depth,
                    "depends_on": data.depends_on,
                    "title": data.title,
                    "description": data.description,
                    "acceptance_criteria": data.acceptance_criteria,
                    "repo": data.repo,
                    "base_branch": data.base_branch,
                    "integration_branch": data.integration_branch,
                    "pr_base": data.pr_base,
                    "context_refs": data.context_refs,
                    "workflow_type": str(data.workflow_type),
                    "plan": plan,
                    "include_review": data.include_review,
                    "current_stage": stage.name,
                    "stage_executor": stage.default_executor,
                    "stage_routes": {},
                    "stage_history": [],
                    "required_capabilities": data.required_capabilities,
                    "preferred_worker_id": data.preferred_worker_id,
                    "model": stage.model,
                    "effort": stage.effort,
                    "permission_mode": stage.default_permission,
                    "priority": data.priority.value,
                    "allow_subtasks": data.allow_subtasks,
                    "status": initial_status.value,
                    "session_refs": {},
                    "artifacts": {},
                    "notify_policy": data.notify_policy.value,
                    "email_thread_id": f"<task-{task_id}@{self.settings.email_domain}>",
                    "max_retries": data.max_retries,
                    "max_review_rounds": data.max_review_rounds,
                    "timeout_sec": data.timeout_sec,
                    "max_turns": data.max_turns,
                    "created_by": actor,
                    "created_at": now,
                    "updated_at": now,
                }
            )
            self._transition_event(
                task_id, actor, EventType.PROPOSED if source_task_id else EventType.CREATED,
                f"{initial_status.value}: {data.title}",
                {"source_task_id": source_task_id, "workflow_config": config.status},
                before=None,
            )
            task = self._get(task_id)
            self._activate_default_requirement_graph_if_eligible(task, actor=actor)
        return self._get(task_id)

    def _activate_default_requirement_graph_if_eligible(
        self, task: dict[str, Any], *, actor: str,
    ) -> None:
        # A planner-created draft owns the task as soon as it is persisted.
        # Approval must not replace that plan with the automatic one-Node map.
        if (self._has_requirement_graph(task["id"])
                or not self._is_default_requirement_graph_candidate(task)):
            return
        try:
            # Keep task insertion/approval, graph draft, seal, and activation in
            # one outer transaction so no legacy worker can claim between queue
            # release and graph ownership transfer.
            with self.db.transaction() as graph_conn:
                self._create_requirement_graph_draft_locked(
                    graph_conn, task, actor=actor, rollout_mode="default",
                )
                self._seal_requirement_graph_locked(
                    graph_conn, task["id"], 0, actor=actor,
                )
        except EngineError as exc:
            if exc.code not in {
                "graph_default_not_safe", "graph_reachability_conflict", "invalid_graph",
            }:
                raise
            self.db.add_event(
                task["id"], "system", "requirement_graph_default_route_fallback",
                "Default graph routing could not safely activate; task remains on legacy dispatch",
                {"fallback_reason": exc.code},
            )

    def _validate_plan_pins(self, plan: dict[str, Any], project_id: str | None) -> None:
        pinned_stages = [
            StageDef.model_validate(stage)
            for stage in plan["stages"]
            if stage.get("pinned_agent_id")
        ]
        if not pinned_stages:
            return
        if not self.settings.agent_registry_enabled:
            raise EngineError("pinned_agent_id cannot be validated while the agent registry is disabled")

        registry = self.db.agent_registry.snapshot()
        agents = {agent["id"]: agent for agent in registry["agents"]}
        grants = registry["grants"]
        for stage in pinned_stages:
            agent_id = stage.pinned_agent_id
            agent = agents.get(agent_id)
            if agent is None:
                raise EngineError(f"pinned agent {agent_id!r} is not registered")
            if agent["status"] != "active":
                raise EngineError(f"pinned agent {agent_id!r} is paused")

            sensitive_permissions = set(stage.required_permissions) & HUMAN_ONLY_PERMISSION_ATOMS
            if sensitive_permissions and agent["agent_type"] != "human":
                permissions = ", ".join(sorted(sensitive_permissions))
                raise EngineError(
                    f"pinned agent {agent_id!r} is not a human agent; {permissions} requires a human agent"
                )
            if sensitive_permissions and not any(
                instance["agent_id"] == agent_id
                and instance["executor"] == "human"
                and instance["status"] == "active"
                for instance in registry["instances"]
            ):
                raise EngineError(f"pinned human agent {agent_id!r} has no active human instance")

            grant = next((item for item in grants if (
                item["project_id"] == project_id
                and item["agent_id"] == agent_id
                and item["workspace_id"] == agent["workspace_id"]
                and item["enabled"]
            )), None)
            if grant is None:
                raise EngineError(
                    f"pinned agent {agent_id!r} has no enabled project grant for {project_id!r}"
                )

            missing_agent_permissions = sorted(
                set(stage.required_permissions) - set(agent["permissions"])
            )
            if missing_agent_permissions:
                raise EngineError(
                    f"pinned agent {agent_id!r} lacks declared permission(s): "
                    f"{', '.join(missing_agent_permissions)}"
                )
            missing_project_permissions = sorted(
                set(stage.required_permissions) - set(grant["permissions"])
            )
            if missing_project_permissions:
                raise EngineError(
                    f"pinned agent {agent_id!r} lacks project permission(s): "
                    f"{', '.join(missing_project_permissions)}"
                )
            missing_capabilities = sorted(
                set(stage.required_capabilities) - set(agent["capabilities"])
            )
            if not sensitive_permissions and stage.default_executor not in {"human", "auto"}:
                if stage.default_executor not in agent["capabilities"]:
                    missing_capabilities = sorted(set(missing_capabilities) | {stage.default_executor})
            elif not sensitive_permissions and stage.default_executor == "auto":
                supported_executors = {"antigravity", "codex", "cue"}
                matching_instances = [
                    instance for instance in registry["instances"]
                    if instance["agent_id"] == agent_id
                    and instance["status"] == "active"
                    and instance["executor"] in supported_executors
                ]
                executor_capabilities = {
                    instance["executor"] for instance in matching_instances
                }
                if not executor_capabilities & set(agent["capabilities"]):
                    raise EngineError(
                        f"pinned agent {agent_id!r} has no active worker executor capability"
                    )
            if missing_capabilities:
                raise EngineError(
                    f"pinned agent {agent_id!r} lacks declared capability(ies): "
                    f"{', '.join(missing_capabilities)}"
                )

            if not sensitive_permissions and stage.default_executor not in {"human", "auto"}:
                has_executor_instance = any(
                    instance["agent_id"] == agent_id
                    and instance["status"] == "active"
                    and instance["executor"] in {"*", stage.default_executor}
                    for instance in registry["instances"]
                )
                if not has_executor_instance:
                    raise EngineError(
                        f"pinned agent {agent_id!r} has no active "
                        f"{stage.default_executor!r} instance"
                    )

    def propose_followup_task(
        self, source_task_id: str, data: TaskCreate, actor: str = "executor"
    ) -> dict[str, Any]:
        """Executors can only ever create *draft* proposals."""
        with self.db.transaction():
            self._get(source_task_id)
            data = data.model_copy(update={"parent_id": None, "depends_on": []})
            task = self.create_task(
                data, actor, source_task_id=source_task_id, force_draft=True
            )
            self.db.add_event(
                source_task_id,
                actor,
                EventType.PROPOSED,
                f"proposed follow-up {task['id']}: {task['title']}",
            )
        return task

    def create_subtask(
        self, parent_id: str, data: TaskCreate, actor: str = "executor"
    ) -> dict[str, Any]:
        with self.db.transaction():
            parent = self._get(parent_id)
            if not parent["allow_subtasks"]:
                raise EngineError(f"task {parent_id} does not allow subtasks")
            if parent["depth"] != 0:
                raise EngineError("subtasks can only be created from top-level tasks")
            if len(self.db.children_of(parent_id)) >= MAX_SUBTASKS:
                raise EngineError(f"subtask limit ({MAX_SUBTASKS}) reached")
            data = data.model_copy(
                update={
                    "parent_id": parent_id,
                    "draft": False,
                    "allow_subtasks": False,
                    "notify_policy": NotifyPolicy.PARENT_DONE,
                }
            )
            return self.create_task(data, actor)

    def approve_proposal(
        self, task_id: str, overrides: dict[str, Any] | None = None, actor: str = "muse"
    ) -> dict[str, Any]:
        with self.db.transaction():
            task = self._get(task_id)
            overrides = overrides or {}
            if self._has_requirement_graph(task_id):
                graph = self._load_requirement_graph(self.db._conn, task_id)
                root = graph.requirements[0]
                if root.manifest.get("source") == "orchestrator_plan":
                    self._require_custom_requirement_graph_candidate(task)
                    self._preflight_dispatch(task, graph.nodes)
                    if (root.status != "draft"
                            or any(value is not None for value in overrides.values())):
                        raise EngineError(
                            "approve the custom graph proposal without changing its frozen plan",
                            code="state_conflict",
                        )
                    before = task
                    self.db.update_task(task_id, status=TaskStatus.QUEUED.value)
                    self._transition_event(
                        task_id, actor, EventType.APPROVED,
                        "approved proposal with its custom Requirement graph draft",
                        before=before,
                    )
                    return self._get(task_id)
                if (root.manifest.get("source") != "legacy_task_plan"
                        or self._is_requirement_graph_active(task_id)):
                    raise EngineError(
                        "only an unsealed legacy canary graph draft can be approved",
                        code="state_conflict",
                    )
                self._require_safe_requirement_graph_migration(task, graph, self.db._conn)
                self._preflight_dispatch(task, graph.nodes)
                if (task["status"] != TaskStatus.DRAFT.value
                        or any(value is not None for value in overrides.values())):
                    raise EngineError(
                        "approve the canary proposal without changing its frozen plan",
                        code="state_conflict",
                    )
                before = task
                self.db.update_task(task_id, status=TaskStatus.QUEUED.value)
                self._transition_event(
                    task_id, actor, EventType.APPROVED, "approved canary proposal without plan changes",
                    before=before,
                )
                return self._get(task_id)
            self._require_status(task, TaskStatus.DRAFT)
            before = task
            fields: dict[str, Any] = {"status": TaskStatus.QUEUED.value}
            allowed = {
                "required_capabilities",
                "priority",
                "model",
                "effort",
                "repo",
                "base_branch",
                "integration_branch",
                "pr_base",
                "preferred_worker_id",
                "acceptance_criteria",
                "description",
                "notify_policy",
                "stage_executor",
                "include_review",
            }
            for k, v in overrides.items():
                if k in allowed and v is not None:
                    fields[k] = v
            wf = overrides.get("workflow_type")
            if wf is not None and wf != task["workflow_type"]:
                # An explicit workflow change creates a new plan; merely approving
                # a draft must never reread a changed catalog.
                try:
                    plan = build_plan(TaskCreate(
                        title=task["title"], workflow_type=wf, release=task["plan"].get("release"),
                        include_review=fields.get("include_review", task["include_review"]),
                        required_capabilities=fields.get("required_capabilities", task["required_capabilities"]),
                        model=fields.get("model", task["model"]),
                        effort=fields.get("effort", task["effort"]),
                        stage_executor=fields.get("stage_executor"),
                    ), self.catalog)
                except ValueError as exc:
                    raise EngineError(str(exc)) from exc
                task = {**task, "workflow_type": wf, "plan": plan, "stage_routes": {},
                        "current_stage": plan["stages"][0]["name"]}
                fields.update(workflow_type=wf, plan=plan, stage_routes={}, current_stage=task["current_stage"])
            elif overrides.get("include_review") is not None and task["workflow_type"] == "design_first":
                plan = dict(task["plan"])
                available = plan.get("preset_stages", plan["stages"])
                if fields["include_review"] and not any(s["name"] == "review" for s in available):
                    # Legacy drafts predate frozen optional nodes.
                    from shared.workflows import LEGACY_WORKFLOWS
                    available = [s.model_dump() for s in LEGACY_WORKFLOWS["design_first"]]
                plan["stages"] = [s for s in available if s["name"] != "review" or fields["include_review"]]
                plan["skipped_stages"] = [] if fields["include_review"] else [{"name": "review", "reason": "optional_disabled"}]
                task = {**task, "plan": plan}
                fields["plan"] = plan
            routes = dict(task["stage_routes"])
            route = dict(routes.get(task["current_stage"], {}))
            for key in ("stage_executor", "model", "effort", "required_capabilities"):
                if key in fields:
                    route["executor" if key == "stage_executor" else key] = fields[key]
            if route:
                routes[task["current_stage"]] = route
                task = {**task, "stage_routes": routes}
                fields["stage_routes"] = routes
            try:
                stage = task_stage(task)
            except ValueError as exc:
                raise EngineError(str(exc)) from exc
            fields.update(self._stage_fields(task, stage))
            fields["status"] = TaskStatus.IN_REVIEW.value if stage.human_gate else TaskStatus.QUEUED.value
            self._preflight_dispatch({**task, **fields})
            self.db.update_task(task_id, **fields)
            self._transition_event(task_id, actor, EventType.APPROVED, "approved", before=before)
            self._activate_default_requirement_graph_if_eligible(
                self._get(task_id), actor=actor,
            )
        return self._get(task_id)

    # ------------------------------------------------------------- worker

    def deregister_worker(self, worker_id: str) -> bool:
        # Serialize with heartbeat upserts and claims. Audit and deletion must
        # commit together, without changing any task or its historical affinity.
        with self.db.transaction() as conn:
            worker = conn.execute("SELECT * FROM workers WHERE id=?", (worker_id,)).fetchone()
            if worker is None:
                return False
            running = conn.execute(
                "SELECT 1 FROM tasks WHERE locked_by_worker_id=? AND status='running' LIMIT 1",
                (worker_id,),
            ).fetchone()
            graph_running = conn.execute(
                "SELECT 1 FROM attempt_history WHERE outcome='running' AND lease_expires_at>? "
                "AND json_extract(session_ref_json,'$.worker_id')=? LIMIT 1",
                (now_iso(), worker_id),
            ).fetchone()
            if worker["running_count"] > 0 or running or graph_running:
                raise WorkerBusyError("该 Worker 仍有运行中的任务，无法注销。请等待任务结束后重试。")
            conn.execute("DELETE FROM workers WHERE id=?", (worker_id,))
            self.db.add_event(
                SYSTEM_EVENTS, "admin", EventType.WORKER_DEREGISTERED,
                f"Worker {worker_id} deregistered",
                {"worker_id": worker_id, "name": worker["name"],
                 "last_heartbeat_at": worker["last_heartbeat_at"]},
            )
        return True

    def _claimable_stage(self, task: dict[str, Any]) -> bool:
        if self._has_requirement_graph(task["id"]):
            return False
        stage = task_stage(task)
        if stage.human_gate or task["stage_executor"] == "human":
            return False
        if set(stage.required_permissions) & HUMAN_ONLY_PERMISSION_ATOMS:
            return False
        if task["workflow_type"] != WorkflowType.DESIGN_FIRST.value:
            return True
        # Enforce approval independently of status, capabilities and affinity.
        # Even an accidentally queued develop/review stage cannot skip the gate.
        if stage.name == "design":
            return True
        approval = task["session_refs"].get("design_review", {})
        return bool(approval.get("approved_at") and (
            not approval.get("approved_manifest_sha256")
            or self._design_manifest(task)["sha256"] == approval["approved_manifest_sha256"]
        ))

    def task_eligibility(self, task_id: str) -> dict[str, Any]:
        """Explain current claim blockers without selecting or changing a task."""
        return self.task_eligibility_for_tasks([task_id])[task_id]

    def task_eligibility_for_tasks(self, task_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Evaluate several tasks from one read snapshot for dashboard projections."""
        if not task_ids:
            return {}
        with self.db.read_snapshot():
            generated_at = now_iso()
            tasks = [self._get(task_id) for task_id in task_ids]
            workers = self.db.list_workers(self.settings.lease_seconds, as_of=generated_at)
            permission_aware_projects = {
                task.get("repo") or "_none" for task in tasks
                if self.settings.agent_registry_enabled
                and self.db.auto_assignment.is_enabled(task.get("repo") or "_none")
            }
            authoritative_workers = workers
            if permission_aware_projects:
                # Automatic assignment uses Hub-owned running locks.  Keep the
                # eligibility snapshot aligned with the dispatcher so a stale
                # heartbeat cannot make a full worker look claimable.
                authoritative_workers = self._workers_with_authoritative_load(workers)
                enabled_projects = {
                    setting["project_id"] for setting in self.db.auto_assignment.list_projects()
                    if setting["enabled"]
                }
                # The dashboard may request one project space while active
                # assignment leases can belong to another space on the same
                # worker.  Capacity reservations are worker-global, so use a
                # Hub-wide task lookup when filtering stale leases.
                task_by_id = {
                    task["id"]: task for task in self.db.list_tasks(limit=-1)
                }
                assignment_reservations = [
                    assignment for assignment in self.db.auto_assignment.active_assignments(
                        as_of=generated_at
                    )
                    if assignment["project_id"] in enabled_projects
                    and assignment["executor"] != "human"
                    and (assigned_task := task_by_id.get(assignment["task_id"])) is not None
                    and assigned_task["status"] == TaskStatus.QUEUED.value
                    and assigned_task["current_stage"] == assignment["stage"]
                ]
                registry = self.db.agent_registry.snapshot()
            else:
                assignment_reservations = []
                registry = None

            results: dict[str, dict[str, Any]] = {}
            for task in tasks:
                dependencies = {dep: (self.db.get_task(dep) or {}).get("status")
                                for dep in task["depends_on"]}
                dot_routing = self.dot.shadow_routing_snapshot(
                    self.settings.dot_principal_id, self.settings.dot_worker_id,
                ) if task["stage_executor"] == "dot" else None
                task_workers = (
                    self._workers_with_assignment_reservations(
                        authoritative_workers,
                        assignment_reservations,
                        exclude_task_id=task["id"],
                    )
                    if (task.get("repo") or "_none") in permission_aware_projects
                    else workers
                )
                results[task["id"]] = eligibility_snapshot(
                    task, task_workers, dependencies, generated_at=generated_at,
                    lease_seconds=self.settings.lease_seconds,
                    claimable_stage=self._claimable_stage(task),
                    dot_routing=dot_routing, dot_enabled=self.settings.dot_enabled,
                    dot_worker_id=self.settings.dot_worker_id,
                    registry=registry if (task.get("repo") or "_none") in permission_aware_projects else None,
                )
            return results

    # ------------------------------------------------ Requirement graph scheduler

    @staticmethod
    def _graph_revision_conflict(expected_revision: int, current_revision: int) -> EngineError:
        return EngineError(
            f"expected_revision {expected_revision} does not match current revision {current_revision}",
            code="revision_conflict",
            field="expected_revision",
            context={"expected_revision": expected_revision,
                     "current_revision": current_revision},
        )

    def _require_requirement_graph_canary(self, task: dict[str, Any]) -> None:
        """Require the one explicitly configured, harmless legacy canary task."""
        if not self.settings.requirement_graph_canary_enabled:
            raise EngineError(
                "Requirement graph rollout is in shadow mode",
                code="graph_rollout_disabled",
            )
        if task["id"] != self.settings.requirement_graph_canary_task_id:
            raise EngineError(
                "legacy workflow migration is restricted to the configured canary task",
                code="graph_canary_not_allowed",
            )
        if not self.settings.requirement_graph_canary_recipient:
            raise EngineError(
                "Requirement graph canary notification recipient is not configured",
                code="graph_canary_not_configured",
            )
        if not str(task.get("title") or "").startswith("[CANARY]"):
            raise EngineError(
                "canary task title must start with [CANARY]",
                code="graph_canary_not_safe",
            )
        if (task.get("repo") and task.get("repo") not in self.settings.github_repos
                or task.get("workflow_type") != "research"):
            raise EngineError(
                "canary must be a research task on an allowed repository or no repository",
                code="graph_canary_not_safe",
            )
        if (task.get("parent_id") or task.get("depends_on")
                or task.get("allow_subtasks") or task.get("artifacts")
                or task.get("stage_history")):
            raise EngineError(
                "canary must be a new standalone task with no prior work or artifacts",
                code="graph_canary_not_safe",
            )
        description = str(task.get("description") or "").casefold()
        if "no-op" not in description or "read-only" not in description:
            raise EngineError(
                "canary description must explicitly specify no-op and read-only behavior",
                code="graph_canary_not_safe",
            )
        plan = task.get("plan") or {}
        stages = plan.get("stages") if isinstance(plan, dict) else None
        if not isinstance(stages, list) or len(stages) != 1:
            raise EngineError(
                "canary frozen plan must contain exactly one stage",
                code="graph_canary_not_safe",
            )
        try:
            stage = task_stage(task, str(stages[0].get("name") or ""))
        except (KeyError, TypeError, ValueError) as exc:
            raise EngineError(
                "canary frozen stage cannot be resolved",
                code="graph_canary_not_safe",
            ) from exc
        if (stage.default_permission != "readonly" or stage.human_gate
                or stage.requires_verdict
                or set(stage.required_permissions) & {"code.write", "code.push"}
                or stage.default_executor not in {"codex", "antigravity"}):
            raise EngineError(
                "canary stage must be one auto, read-only Codex or Antigravity stage",
                code="graph_canary_not_safe",
            )

    def _require_safe_requirement_graph_canary(
        self, task: dict[str, Any], graph: RequirementGraph,
    ) -> None:
        self._require_requirement_graph_canary(task)
        if (len(graph.requirements) != 1 or len(graph.nodes) != 1
                or graph.dependencies or graph.attempt_history or graph.artifacts):
            raise EngineError(
                "canary graph must be one root and one untouched Node without dependencies",
                code="graph_canary_not_safe",
            )
        root = graph.requirements[0]
        node = graph.nodes[0]
        if (root.depth != 0 or root.template_key != "research"
                or node.kind != "agent" or node.execution_mode != "auto"
                or node.permission_mode != "readonly" or node.can_expand
                or node.require_code_delivery or node.require_verdict or node.required_gate
                or node.depends_on
                or node.node_key != "research"
                or node.instruction != str(task.get("description") or "")
                or node.acceptance != str(task.get("acceptance_criteria") or "")
                or set(node.required_permissions) & {"code.write", "code.push"}):
            raise EngineError(
                "canary graph must remain a single read-only research Node",
                code="graph_canary_not_safe",
            )

    def _require_requirement_graph_batch_candidate(
        self, task: dict[str, Any], conn,
    ) -> str:
        rollout_id = self.settings.requirement_graph_batch_rollout_id
        if (not self.settings.requirement_graph_batch_enabled
                or not rollout_id
                or task["id"] not in self.settings.parsed_requirement_graph_batch_task_ids):
            raise EngineError(
                "task is not explicitly enabled for the Requirement graph batch",
                code="graph_batch_not_allowed",
            )
        state = conn.execute(
            "SELECT tripped_at,trigger_reason FROM requirement_graph_batch_rollouts "
            "WHERE rollout_id=?", (rollout_id,),
        ).fetchone()
        if state and state["tripped_at"]:
            raise EngineError(
                f"Requirement graph batch rollout is closed: {state['trigger_reason']}",
                code="graph_rollout_tripped",
            )
        if task.get("workflow_type") != "research" or task.get("notify_policy") != "immediate":
            raise EngineError(
                "batch tasks must use the research workflow and immediate notification policy",
                code="graph_batch_not_safe",
            )
        if (task.get("parent_id") or task.get("depends_on") or task.get("allow_subtasks")
                or task.get("artifacts") or task.get("stage_history")
                or task.get("locked_by_worker_id") or task.get("lease_expires_at")):
            raise EngineError(
                "batch tasks must be new standalone tasks without prior work",
                code="graph_batch_not_safe",
            )
        if task.get("repo") and task.get("repo") not in self.settings.github_repos:
            raise EngineError("batch task repository is not allowed", code="graph_batch_not_safe")
        stages = (task.get("plan") or {}).get("stages")
        if not isinstance(stages, list) or len(stages) != 1:
            raise EngineError(
                "batch research tasks must contain exactly one stage",
                code="graph_batch_not_safe",
            )
        try:
            stage = task_stage(task, str(stages[0].get("name") or ""))
        except (KeyError, TypeError, ValueError) as exc:
            raise EngineError("batch stage cannot be resolved", code="graph_batch_not_safe") from exc
        permissions = set(stage.required_permissions) | set(stage.session_permissions_max)
        if (stage.name != "research" or stage.default_executor != "codex"
                or stage.default_permission != "readonly" or stage.human_gate
                or stage.requires_verdict or stage.model != "gpt-6.3-astra"
                or not permissions <= BATCH_ROLLOUT_PERMISSIONS):
            raise EngineError(
                "batch stage must be one read-only Codex research stage with the approved model and permissions",
                code="graph_batch_not_safe",
            )
        return rollout_id

    def _require_requirement_graph_batch_member(
        self, task: dict[str, Any], conn, *, worker_id: str | None = None,
    ) -> str:
        rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(task["id"], conn=conn)
        if rollout_id is None:
            raise EngineError("task is not enrolled in a Requirement graph batch",
                              code="graph_batch_not_allowed")
        if (
            not self.settings.requirement_graph_batch_enabled
            or rollout_id != self.settings.requirement_graph_batch_rollout_id
            or task["id"] not in self.settings.parsed_requirement_graph_batch_task_ids
        ):
            raise EngineError(
                "Requirement graph batch gate is disabled for this rollout",
                code="graph_rollout_disabled",
            )
        state = conn.execute(
            "SELECT tripped_at,trigger_reason FROM requirement_graph_batch_rollouts "
            "WHERE rollout_id=?", (rollout_id,),
        ).fetchone()
        if state and state["tripped_at"]:
            raise EngineError(
                f"Requirement graph batch rollout is closed: {state['trigger_reason']}",
                code="graph_rollout_tripped",
            )
        if worker_id is not None and worker_id != BATCH_ROLLOUT_WORKER_ID:
            raise EngineError("batch graph claims are restricted to Osaka", code="forbidden")
        return rollout_id

    def _require_safe_requirement_graph_batch(
        self, task: dict[str, Any], graph: RequirementGraph,
    ) -> None:
        if (len(graph.requirements) != 1 or len(graph.nodes) != 1
                or graph.dependencies or graph.attempt_history or graph.artifacts):
            raise EngineError(
                "batch graph must be one root and one untouched Node without dependencies",
                code="graph_batch_not_safe",
            )
        root = graph.requirements[0]
        node = graph.nodes[0]
        permissions = set(node.required_permissions) | set(node.session_permissions_max)
        if (root.depth != 0 or root.template_key != "research"
                or node.kind != "agent" or node.execution_mode != "auto"
                or node.permission_mode != "readonly" or node.can_expand
                or node.require_code_delivery or node.require_verdict or node.required_gate
                or node.depends_on or node.node_key != "research"
                or node.instruction != str(task.get("description") or "")
                or node.acceptance != str(task.get("acceptance_criteria") or "")
                or not permissions <= BATCH_ROLLOUT_PERMISSIONS):
            raise EngineError(
                "batch graph must remain one read-only research Node with no write permissions",
                code="graph_batch_not_safe",
            )

    def _is_default_requirement_graph_candidate(
        self, task: dict[str, Any], *, require_switch: bool = True,
    ) -> bool:
        """Return whether a new standalone writable Codex execute task is in scope."""
        if require_switch and not self.settings.requirement_graph_default_routing_enabled:
            return False
        if (task.get("status") != TaskStatus.QUEUED.value
                or task.get("parent_id") or task.get("depends_on")
                or task.get("allow_subtasks") or task.get("artifacts")
                or task.get("stage_history") or task.get("locked_by_worker_id")
                or task.get("lease_expires_at")
                or task.get("preferred_worker_id") not in {None, OSAKA_GRAPH_WORKER_ID}):
            return False
        if task.get("repo") and task.get("repo") not in self.settings.github_repos:
            return False
        stages = (task.get("plan") or {}).get("stages")
        if not isinstance(stages, list) or len(stages) != 1:
            return False
        try:
            stage = task_stage(task, str(stages[0].get("name") or ""))
        except (KeyError, TypeError, ValueError):
            return False
        if stage.default_permission == "readonly":
            return False
        if task.get("workflow_type") != "simple":
            return False
        if stage.default_executor != "codex" or stage.human_gate or stage.requires_verdict:
            return False
        if stage.pinned_agent_id not in {None, "codex-osaka"}:
            return False
        permissions = set(stage.required_permissions) | set(stage.session_permissions_max)
        return (
            stage.name == "execute"
            and stage.default_permission == "workspace-write"
            and "code.write" in stage.required_permissions
            and not permissions & {"pr.merge", "deploy"}
        )

    def _require_custom_requirement_graph_candidate(self, task: dict[str, Any]) -> None:
        """Allow Muse to plan a fresh, parked non-research task before approval."""
        if task.get("status") != TaskStatus.DRAFT.value:
            raise EngineError(
                "custom Requirement graphs can only be planned before proposal approval",
                code="state_conflict",
            )
        if task.get("workflow_type") == "research":
            raise EngineError(
                "read-only research tasks remain on legacy dispatch",
                code="graph_custom_not_allowed",
            )
        if (task.get("parent_id") or task.get("depends_on") or task.get("allow_subtasks")
                or task.get("artifacts") or task.get("stage_history")
                or task.get("locked_by_worker_id") or task.get("lease_expires_at")):
            raise EngineError(
                "custom Requirement graphs require a fresh standalone draft without prior work",
                code="graph_custom_not_safe",
            )
        if task.get("repo") and task.get("repo") not in self.settings.github_repos:
            raise EngineError(
                "custom Requirement graph repository is not allowed",
                code="graph_custom_not_safe",
            )
        stages = (task.get("plan") or {}).get("stages")
        if not isinstance(stages, list) or not stages:
            raise EngineError(
                "custom Requirement graph requires a nonempty frozen task plan",
                code="graph_custom_not_safe",
            )
        try:
            resolved_stages = [
                task_stage(task, str(raw_stage.get("name") or ""))
                for raw_stage in stages
            ]
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            raise EngineError(
                "custom Requirement graph requires a valid frozen task plan",
                code="graph_custom_not_safe",
            ) from exc
        if all(stage.default_permission == "readonly" for stage in resolved_stages):
            raise EngineError(
                "read-only plans remain on legacy dispatch",
                code="graph_custom_not_allowed",
            )

    def _require_safe_requirement_graph_default(
        self, task: dict[str, Any], graph: RequirementGraph,
    ) -> None:
        if not self._is_default_requirement_graph_candidate(task, require_switch=False):
            raise EngineError(
                "default graph route only supports standalone one-stage Osaka Codex workspace-write execute tasks",
                code="graph_default_not_safe",
            )
        if (len(graph.requirements) != 1 or len(graph.nodes) != 1
                or graph.dependencies or graph.attempt_history or graph.artifacts):
            raise EngineError(
                "default graph route requires one untouched root and one Node",
                code="graph_default_not_safe",
            )
        root = graph.requirements[0]
        node = graph.nodes[0]
        expected_template = "quick_fix"
        if (root.depth != 0 or root.template_key != expected_template
                or node.kind != "agent" or node.execution_mode != "auto"
                or node.require_code_delivery or node.require_verdict or node.required_gate
                or node.depends_on or node.node_key != task["current_stage"]
                or node.instruction != str(task.get("description") or "")
                or node.acceptance != str(task.get("acceptance_criteria") or "")):
            raise EngineError(
                "default graph route must start with one automatic agent Node",
                code="graph_default_not_safe",
            )
        if task["workflow_type"] == "research":
            if (node.permission_mode != "readonly"
                    or set(node.required_permissions) & {"code.write", "code.push", "pr.merge", "deploy"}
                    or set(node.session_permissions_max) & {"code.write", "code.push", "pr.merge", "deploy"}):
                raise EngineError(
                    "default research graph must remain read-only",
                    code="graph_default_not_safe",
                )
        elif (node.permission_mode != "workspace-write"
              or "code.write" not in node.required_permissions
              or set(node.required_permissions) & {"pr.merge", "deploy"}
              or set(node.session_permissions_max) & {"pr.merge", "deploy"}):
            raise EngineError(
                "default simple graph must retain its code-write permission contract",
                code="graph_default_not_safe",
            )

    def _require_safe_requirement_graph_migration(
        self, task: dict[str, Any], graph: RequirementGraph, conn,
    ) -> None:
        if self.db.requirement_graph_batch_rollout_id_for_task(task["id"], conn=conn):
            self._require_requirement_graph_batch_member(task, conn)
            self._require_safe_requirement_graph_batch(task, graph)
        elif graph.requirements[0].manifest.get("rollout_mode") == "default":
            self._require_safe_requirement_graph_default(task, graph)
        else:
            self._require_safe_requirement_graph_canary(task, graph)

    def _require_requirement_graph_claim_mode(
        self, task: dict[str, Any], conn, worker_id: str,
    ) -> str:
        if self.db.requirement_graph_batch_rollout_id_for_task(task["id"], conn=conn):
            self._require_requirement_graph_batch_member(task, conn, worker_id=worker_id)
            return "batch"
        root = conn.execute(
            "SELECT manifest_json FROM requirements WHERE task_id=? AND depth=0",
            (task["id"],),
        ).fetchone()
        if root is not None:
            manifest = json.loads(root["manifest_json"])
            if manifest.get("rollout_mode") == "default":
                if worker_id != OSAKA_GRAPH_WORKER_ID:
                    raise EngineError("default graph claims are restricted to Osaka", code="forbidden")
                return "default"
        self._require_requirement_graph_canary(task)
        return "canary"

    def requirement_graph_batch_rollout_status(
        self, rollout_id: str | None = None,
    ) -> dict[str, Any]:
        configured_rollout_id = self.settings.requirement_graph_batch_rollout_id
        rollout_id = rollout_id or configured_rollout_id
        if not rollout_id:
            return {
                "enabled": self.settings.requirement_graph_batch_enabled,
                "gate_open": False,
                "rollout_id": None,
                "task_ids": self.settings.parsed_requirement_graph_batch_task_ids,
                "admitted_count": 0,
                "active_task_ids": [],
                "tripped": False,
                "trigger_reason": None,
                "affected_task_ids": [],
                "events": [],
            }
        state = self.db.get_requirement_graph_batch_rollout(rollout_id)
        enabled = bool(
            self.settings.requirement_graph_batch_enabled
            and rollout_id == configured_rollout_id
        )
        return {
            **state,
            "enabled": enabled,
            "gate_open": enabled and not state["tripped"],
            "task_ids": self.settings.parsed_requirement_graph_batch_task_ids,
        }

    def preview_requirement_graph_shadow(self, task_id: str) -> dict[str, Any]:
        """Return a read-only legacy-to-v2 comparison without persisting graph rows."""
        if not self.settings.requirement_graph_shadow_enabled:
            raise EngineError("Requirement graph shadow comparison is disabled",
                              code="graph_shadow_disabled")
        with self.db.read_snapshot():
            task = self._get(task_id)
            graph = map_legacy_task_to_requirement_graph(task)
            projected_status = project_task_status(graph).value
            plan = graph.requirements[0].manifest.get("plan") or {}
            legacy_stages = plan.get("stages") or []
            legacy_attempt_count = len(task.get("stage_history") or [])
            parity = {
                "status_matches": projected_status == task["status"],
                "stage_count_matches": len(graph.nodes) == len(legacy_stages),
                "attempt_count_matches": len(graph.attempt_history) == legacy_attempt_count,
            }
            return {
                "task_id": task_id,
                "workflow_type": task["workflow_type"],
                "template_key": graph.requirements[0].template_key,
                "template_revision": graph.requirements[0].template_revision,
                "legacy_status": task["status"],
                "projected_status": projected_status,
                "parity": parity,
                "parity_ok": all(parity.values()),
                "legacy_stage_count": len(legacy_stages),
                "mapped_node_count": len(graph.nodes),
                "legacy_attempt_count": legacy_attempt_count,
                "mapped_attempt_count": len(graph.attempt_history),
                "mapped_artifact_count": len(graph.artifacts),
                "mapping_warnings": list(graph.mapping_warnings),
                "manifest_sha256": graph.requirements[0].manifest_sha256,
                "read_only": True,
                "persisted": False,
                "evaluated_at": now_iso(),
            }

    @staticmethod
    def _insert_graph_requirement_locked(conn, requirement: GraphRequirement) -> None:
        conn.execute(
            "INSERT INTO requirements(requirement_id,task_id,parent_requirement_id,parent_node_id,"
            "depth,template_key,template_revision,schema_version,manifest_json,manifest_sha256,"
            "revision,status,sealed_at,permission_ceiling_snapshot_json,created_by,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (requirement.requirement_id, requirement.task_id,
             requirement.parent_requirement_id, requirement.parent_node_id,
             requirement.depth, requirement.template_key, requirement.template_revision,
             requirement.schema_version, canonical_json(requirement.manifest),
             requirement.manifest_sha256, requirement.revision, requirement.status,
             requirement.sealed_at, canonical_json(requirement.permission_ceiling_snapshot),
             requirement.created_by, requirement.created_at),
        )

    @staticmethod
    def _insert_graph_node_locked(conn, node: GraphNode) -> None:
        conn.execute(
            "INSERT INTO nodes(node_id,task_id,requirement_id,node_key,instruction,acceptance,"
            "kind,execution_mode,status,can_expand,permission_mode,workspace_policy,code_input_json,code_output,"
            "required_permissions_json,required_capabilities_json,session_permissions_max_json,require_code_delivery,"
            "require_verdict,required_gate,on_reject,max_reject_rounds,split_retry_policy,legacy_stage_config_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (node.node_id, node.task_id, node.requirement_id, node.node_key,
             node.instruction, node.acceptance, node.kind, node.execution_mode,
             node.status, int(node.can_expand), node.permission_mode,
             node.workspace_policy, canonical_json(node.model_dump(mode="json")["code_input"]),
             node.code_output,
             canonical_json(node.required_permissions),
             canonical_json(node.required_capabilities),
             canonical_json(node.session_permissions_max), int(node.require_code_delivery),
             int(node.require_verdict), int(node.required_gate), node.on_reject,
             node.max_reject_rounds, int(node.split_retry_policy),
             canonical_json(node.legacy_stage_config)),
        )

    @staticmethod
    def _insert_graph_dependencies_locked(conn, dependencies) -> None:
        now = now_iso()
        for edge in dependencies:
            conn.execute(
                "INSERT INTO node_dependencies(requirement_id,node_id,depends_on_node_id,created_at) "
                "VALUES (?,?,?,?)",
                (edge.requirement_id, edge.node_id, edge.depends_on_node_id, now),
            )

    def _compile_requirement_node_specs(
        self,
        task_id: str,
        requirement_id: str,
        specifications: list[RequirementNodeSpec],
        *,
        existing_nodes: list[dict[str, Any]] | None = None,
        depth: int = 0,
    ) -> tuple[list[GraphNode], list[GraphDependencyEdge]]:
        if not specifications:
            raise EngineError("a Requirement must contain at least one Node", code="invalid_graph")
        limit = MAX_CHILD_REQUIREMENT_NODES if depth == 1 else MAX_REQUIREMENT_GRAPH_NODES
        if len(specifications) > limit:
            raise EngineError(f"a Requirement may contain at most {limit} Nodes", code="invalid_graph")
        try:
            specs = [
                spec if isinstance(spec, RequirementNodeSpec)
                else RequirementNodeSpec.model_validate(spec)
                for spec in specifications
            ]
        except (TypeError, ValueError) as exc:
            raise EngineError(f"invalid Node contract: {exc}", code="invalid_graph") from exc
        keys = [spec.node_key for spec in specs]
        if len(keys) != len(set(keys)):
            raise EngineError("Node keys must be unique within a Requirement", code="invalid_graph")
        existing_ids = {
            node["node_key"]: node["node_id"] for node in (existing_nodes or [])
        }
        ids_by_key = {
            spec.node_key: existing_ids.get(spec.node_key, f"node:{uuid4().hex}")
            for spec in specs
        }
        nodes: list[GraphNode] = []
        dependencies: list[GraphDependencyEdge] = []
        for spec in specs:
            if depth == 1 and spec.can_expand:
                raise EngineError("depth-1 Nodes cannot expand another Requirement", code="invalid_graph")
            unknown_dependencies = sorted(set(spec.depends_on) - set(ids_by_key))
            if unknown_dependencies:
                raise EngineError(
                    f"depends_on references unknown sibling Node keys: {', '.join(unknown_dependencies)}",
                    code="invalid_graph",
                )
            if spec.on_reject and spec.on_reject != "needs_human" and spec.on_reject not in ids_by_key:
                raise EngineError("on_reject must target a sibling Node key or needs_human",
                                  code="invalid_graph")
            node = GraphNode(
                node_id=ids_by_key[spec.node_key], task_id=task_id,
                requirement_id=requirement_id, node_key=spec.node_key,
                instruction=spec.instruction, acceptance=spec.acceptance,
                kind=spec.kind, execution_mode=spec.execution_mode,
                status="pending",
                depends_on=[ids_by_key[key] for key in spec.depends_on],
                can_expand=(
                    spec.can_expand if spec.can_expand is not None
                    else (depth == 0 and spec.kind == "agent"
                          and not RELEASE_PERMISSIONS.intersection(spec.required_permissions)
                          and (spec.legacy_stage_config or {}).get("default_executor") != "dot")
                ),
                permission_mode=spec.permission_mode,
                workspace_policy=spec.workspace_policy, code_input=spec.code_input,
                code_output=spec.code_output,
                required_permissions=spec.required_permissions,
                required_capabilities=spec.required_capabilities,
                session_permissions_max=spec.session_permissions_max or [],
                require_code_delivery=spec.require_code_delivery,
                require_verdict=spec.require_verdict, required_gate=spec.required_gate,
                on_reject=(ids_by_key.get(spec.on_reject, spec.on_reject)
                           if spec.on_reject else None),
                max_reject_rounds=spec.max_reject_rounds,
                split_retry_policy=True,
                legacy_stage_config=spec.legacy_stage_config,
            )
            nodes.append(node)
            dependencies.extend(
                GraphDependencyEdge(
                    requirement_id=requirement_id, node_id=node.node_id,
                    depends_on_node_id=dependency_id,
                )
                for dependency_id in node.depends_on
            )
        return nodes, dependencies

    @staticmethod
    def _code_input_json(source: Any) -> Any:
        return source.model_dump(mode="json") if hasattr(source, "model_dump") else source

    def _graph_code_input_preflight(self, graph: RequirementGraph) -> dict[str, Any]:
        """Check static code-input declarations before a graph can run.

        ``_resolve_graph_deliveries_locked`` still verifies the live attempt and
        publication proof.  This preflight only rejects shapes that are known to
        be impossible or unsafe before any Node is claimed.
        """
        conflicts: list[dict[str, Any]] = []
        checked: list[dict[str, Any]] = []
        for requirement in sorted(graph.requirements, key=lambda item: item.requirement_id):
            siblings = {
                node.node_id: node for node in graph.nodes
                if node.requirement_id == requirement.requirement_id
            }
            for node in sorted(siblings.values(), key=lambda item: item.node_key):
                source = node.code_input
                source_json = self._code_input_json(source)
                if source == "none" and node.kind != "approval":
                    checked.append({
                        "node_id": node.node_id, "node_key": node.node_key,
                        "code_input": source_json, "writer_ancestors": [], "ok": True,
                    })
                    continue
                ancestors = node.code_ancestors(siblings)
                writers = sorted(
                    (ancestor for ancestor in ancestors if ancestor.publishes_code),
                    key=lambda item: item.node_key,
                )
                writer_keys = [item.node_key for item in writers]
                checked_item = {
                    "node_id": node.node_id,
                    "node_key": node.node_key,
                    "code_input": source_json,
                    "writer_ancestors": [
                        {
                            "node_id": item.node_id,
                            "node_key": item.node_key,
                            "require_code_delivery": item.require_code_delivery,
                        }
                        for item in writers
                    ],
                    "ok": True,
                }
                reason = None
                if source == "task_base" and writers:
                    reason = (
                        f"Node {node.node_key} code_input=task_base cannot replace upstream "
                        f"code delivery from writer(s): {', '.join(writer_keys)}"
                    )
                elif source == "inherit" and not writers:
                    reason = (
                        f"Node {node.node_key} code_input=inherit requires an upstream code producer"
                    )
                else:
                    missing_delivery = [
                        item.node_key for item in writers if not item.require_code_delivery
                    ]
                    if missing_delivery:
                        reason = (
                            f"Node {node.node_key} code input depends on writer(s) without "
                            "required code delivery: " + ", ".join(missing_delivery)
                        )
                if reason:
                    checked_item["ok"] = False
                    checked_item["reason"] = reason
                    conflicts.append({**checked_item, "reason": reason})
                checked.append(checked_item)
        return {"ok": not conflicts, "nodes": checked, "conflicts": conflicts}

    def _require_graph_code_input_preflight(self, graph: RequirementGraph) -> dict[str, Any]:
        report = self._graph_code_input_preflight(graph)
        if report["conflicts"]:
            first = report["conflicts"][0]
            raise EngineError(
                first["reason"],
                code="invalid_code_input",
                context={"code_input_preflight": report},
            )
        return report

    def preflight_requirement_graph_code_inputs(self, task_id: str) -> dict[str, Any]:
        """Return a read-only whole-graph code-input declaration report."""
        with self.db.read_snapshot():
            graph = self._load_requirement_graph(self.db._conn, task_id)
            return self._graph_code_input_preflight(graph)

    def repair_requirement_graph_code_inputs(
        self,
        task_id: str,
        expected_revision: int,
        node_updates: list[RequirementGraphNodeCodeInputUpdate],
        *,
        reason: str,
        non_code_succeeded_node_keys: list[str] | None = None,
        actor: str = "muse",
    ) -> dict[str, Any]:
        """Repair a code-input-blocked graph in place without replaying completed Nodes.

        Unstarted root Nodes may receive a partial declaration update. Completed
        workspace writers can be explicitly reclassified as non-code only when
        the Node never required code delivery, has no delivery record, and every
        published attempt is remotely verified to have no code contribution.
        """
        try:
            updates = [item if isinstance(item, RequirementGraphNodeCodeInputUpdate)
                       else RequirementGraphNodeCodeInputUpdate.model_validate(item)
                       for item in node_updates]
        except (TypeError, ValueError) as exc:
            raise EngineError(f"invalid code-input repair: {exc}", code="invalid_graph") from exc
        if not updates and not non_code_succeeded_node_keys:
            raise EngineError("code-input repair must include at least one Node", code="invalid_arguments")
        if not reason.strip():
            raise EngineError("code-input repair requires an audit reason", code="invalid_arguments")

        update_by_key = {item.node_key: item for item in updates}
        non_code_keys = list(non_code_succeeded_node_keys or [])
        if len(update_by_key) != len(updates) or len(non_code_keys) != len(set(non_code_keys)):
            raise EngineError("repair Node keys must be unique", code="invalid_arguments")
        if set(update_by_key) & set(non_code_keys):
            raise EngineError("a Node cannot be updated and reclassified in one repair",
                              code="invalid_arguments")

        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            root_row = conn.execute(
                "SELECT * FROM requirements WHERE requirement_id=? AND depth=0",
                (runtime["root_requirement_id"],),
            ).fetchone()
            if root_row is None:
                raise EngineError("active Requirement graph has no root", code="graph_not_found")
            root = dict(root_row)
            root["manifest"] = json.loads(root.pop("manifest_json"))
            root["permission_ceiling_snapshot"] = json.loads(
                root.pop("permission_ceiling_snapshot_json") or "[]"
            )
            requirement = GraphRequirement.model_validate(root)
            if expected_revision != requirement.revision:
                raise self._graph_revision_conflict(expected_revision, requirement.revision)
            has_code_input_block = conn.execute(
                "SELECT content FROM task_events WHERE task_id=? "
                "AND event_type='requirement_graph_code_input_blocked' ORDER BY id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            if (task["status"] != TaskStatus.BLOCKED.value
                    or requirement.status != "needs_review" or not has_code_input_block
                    or task.get("blocking_question") != has_code_input_block["content"]):
                raise EngineError(
                    "only a code-input-blocked active Requirement graph can be repaired",
                    code="state_conflict",
                )
            if conn.execute(
                "SELECT 1 FROM attempt_history WHERE task_id=? AND outcome='running' LIMIT 1",
                (task_id,),
            ).fetchone():
                raise EngineError("running Node attempts must settle before code-input repair",
                                  code="state_conflict")

            graph = self._load_requirement_graph(conn, task_id)
            if len(graph.requirements) != 1:
                raise EngineError("code-input repair requires an unexpanded root graph",
                                  code="state_conflict")
            attempted_node_ids = {attempt.node_id for attempt in graph.attempt_history}
            if any(
                node.status != "succeeded" and (
                    node.node_id in attempted_node_ids
                    or node.status not in {"pending", "ready", "blocked"}
                )
                for node in graph.nodes
            ):
                raise EngineError(
                    "code-input repair cannot reopen started or separately held Nodes",
                    code="state_conflict",
                )
            root_nodes = {node.node_key: node for node in graph.nodes
                          if node.requirement_id == requirement.requirement_id}
            unknown = sorted((set(update_by_key) | set(non_code_keys)) - set(root_nodes))
            if unknown:
                raise EngineError(
                    f"code-input repair references unknown root Node(s): {', '.join(unknown)}",
                    code="invalid_arguments",
                )
            updated_nodes: dict[str, GraphNode] = {}
            no_code_publications: list[dict[str, Any]] = []
            for key, update in update_by_key.items():
                node = root_nodes[key]
                has_attempt = conn.execute(
                    "SELECT 1 FROM attempt_history WHERE task_id=? AND node_id=? LIMIT 1",
                    (task_id, node.node_id),
                ).fetchone()
                if has_attempt or node.status not in {"pending", "ready", "blocked"}:
                    raise EngineError(
                        f"Node {key} has started and its declaration cannot be repaired",
                        code="state_conflict",
                    )
                values = update.model_dump(exclude_none=True)
                values.pop("node_key")
                if node.require_code_delivery and values.get("require_code_delivery") is False:
                    raise EngineError(f"Node {key} cannot drop its code delivery requirement",
                                      code="state_conflict")
                if ("session_permissions_max" in values and not
                        set(values["session_permissions_max"]) <= set(node.session_permissions_max)):
                    raise EngineError(f"Node {key} repair cannot widen session permissions",
                                      code="forbidden")
                if values.get("permission_mode") == "readonly":
                    if "required_permissions" not in values:
                        values["required_permissions"] = [
                            p for p in node.required_permissions if p not in {"code.write", "code.push"}
                        ]
                    if "session_permissions_max" not in values:
                        values["session_permissions_max"] = [
                            p for p in node.session_permissions_max if p not in {"code.write", "code.push"}
                        ]
                try:
                    updated_nodes[key] = GraphNode.model_validate({
                        **node.model_dump(mode="json"), **values,
                    })
                except (TypeError, ValueError) as exc:
                    raise EngineError(f"invalid code-input repair for Node {key}: {exc}",
                                      code="invalid_graph") from exc

            for key in non_code_keys:
                node = root_nodes[key]
                if (node.status != "succeeded" or node.permission_mode != "workspace-write"
                        or node.require_code_delivery or not node.publishes_code):
                    raise EngineError(
                        f"Node {key} is not a succeeded no-delivery writer eligible for non-code repair",
                        code="state_conflict",
                    )
                publication_exists = conn.execute(
                    "SELECT attempt_id,ordinal,outcome,session_ref_json FROM attempt_history "
                    "WHERE task_id=? AND node_id=? ORDER BY ordinal",
                    (task_id, node.node_id),
                ).fetchall()
                if not publication_exists or publication_exists[-1]["outcome"] != "completed":
                    raise EngineError(
                        f"Node {key} has no latest completed attempt to preserve",
                        code="state_conflict",
                    )
                if not conn.execute(
                    "SELECT 1 FROM result_summaries WHERE task_id=? AND node_id=? "
                    "AND source_attempt_id=?",
                    (task_id, node.node_id, publication_exists[-1]["attempt_id"]),
                ).fetchone():
                    raise EngineError(
                        f"Node {key} has no stored result for its latest completed attempt",
                        code="state_conflict",
                    )
                if conn.execute(
                    "SELECT 1 FROM deliverables WHERE task_id=? AND node_id=? LIMIT 1",
                    (task_id, node.node_id),
                ).fetchone():
                    raise EngineError(
                        f"Node {key} has a code delivery and cannot be reclassified as non-code",
                        code="invalid_code_input",
                    )
                for row in publication_exists:
                    ref = json.loads(row["session_ref_json"] or "{}")
                    publication = ref.get("execution_session_ref", {})
                    if not isinstance(publication, dict) or any(
                        ref.get(name) for name in ("published_branch", "commit_sha")
                    ):
                        raise EngineError(
                            f"Node {key} has invalid stored publication proof",
                            code="missing_code_input",
                        )
                    if not publication.get("published_branch") and not publication.get("commit_sha"):
                        continue
                    try:
                        delivery = GraphCodeDelivery.from_attempt(
                            task_id, task.get("repo"), node.node_id,
                            row["attempt_id"], row["ordinal"], ref,
                        )
                        comparison = self.github.compare_branches(
                            self.github.repository(delivery.repo), target_base(task),
                            delivery.branch_name,
                        )
                    except (TypeError, ValueError) as exc:
                        raise EngineError(
                            f"Node {key} cannot verify its stored publication is non-code",
                            code="missing_code_input",
                        ) from exc
                    if comparison.head_sha != delivery.commit_sha:
                        raise EngineError(
                            f"Node {key} stored publication no longer matches its remote branch",
                            code="stale_code_input",
                        )
                    if comparison.has_diff:
                        raise EngineError(
                            f"Node {key} published code and cannot be reclassified as non-code",
                            code="invalid_code_input",
                        )
                    no_code_publications.append({
                        **delivery.model_dump(), "base_sha": comparison.base_sha,
                        "has_diff": False,
                    })
                updated_nodes[key] = GraphNode.model_validate(node.model_copy(update={
                    "code_output": "none",
                }).model_dump(mode="json"))

            replacements = [updated_nodes.get(node.node_key, node) for node in graph.nodes]
            next_revision = requirement.revision + 1
            repair_manifest = {
                "revision": next_revision,
                "updated_nodes": sorted(update_by_key),
                "non_code_succeeded_nodes": sorted(non_code_keys),
                "reason": reason.strip(),
                "node_updates": [item.model_dump(mode="json", exclude_none=True) for item in updates],
            }
            manifest = {
                **requirement.manifest,
                "code_input_repairs": [
                    *(requirement.manifest.get("code_input_repairs") or []), repair_manifest,
                ],
            }
            updated_root = requirement.model_copy(update={
                "manifest": manifest,
                "manifest_sha256": manifest_digest(manifest),
                "revision": next_revision,
                "status": "running",
            })
            try:
                repaired_graph = RequirementGraph.model_validate({
                    "requirements": [updated_root if item.requirement_id == requirement.requirement_id
                                     else item for item in graph.requirements],
                    "nodes": replacements,
                    "dependencies": graph.dependencies,
                    "attempt_history": graph.attempt_history,
                    "result_summaries": graph.result_summaries,
                    "deliverables": graph.deliverables,
                    "artifacts": graph.artifacts,
                    "mapping_warnings": graph.mapping_warnings,
                })
            except (TypeError, ValueError) as exc:
                raise EngineError(f"invalid repaired Requirement graph: {exc}",
                                  code="invalid_graph") from exc
            code_input_preflight = self._require_graph_code_input_preflight(repaired_graph)

            for key, node in updated_nodes.items():
                conn.execute(
                    "UPDATE nodes SET permission_mode=?,workspace_policy=?,code_input_json=?,code_output=?,"
                    "required_permissions_json=?,session_permissions_max_json=?,require_code_delivery=? "
                    "WHERE node_id=?",
                    (node.permission_mode, node.workspace_policy,
                     canonical_json(self._code_input_json(node.code_input)),
                     node.code_output,
                     canonical_json(node.required_permissions),
                     canonical_json(node.session_permissions_max),
                     int(node.require_code_delivery), node.node_id),
                )
            cursor = conn.execute(
                "UPDATE requirements SET manifest_json=?,manifest_sha256=?,revision=?,status='running' "
                "WHERE requirement_id=? AND revision=? AND status='needs_review'",
                (canonical_json(manifest), updated_root.manifest_sha256, next_revision,
                 requirement.requirement_id, expected_revision),
            )
            if cursor.rowcount != 1:
                current = conn.execute(
                    "SELECT revision FROM requirements WHERE requirement_id=?",
                    (requirement.requirement_id,),
                ).fetchone()["revision"]
                raise self._graph_revision_conflict(expected_revision, current)

            reset_node_ids = []
            for node in repaired_graph.nodes:
                if node.status not in {"pending", "ready", "blocked"}:
                    continue
                if conn.execute(
                    "SELECT 1 FROM attempt_history WHERE task_id=? AND node_id=? LIMIT 1",
                    (task_id, node.node_id),
                ).fetchone():
                    continue
                conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (node.node_id,))
                reset_node_ids.append(node.node_id)

            prior_question = task.get("blocking_question")
            self.db.update_task(
                task_id, status=TaskStatus.RUNNING.value, blocking_question=None,
                needs_human=False, finished_at=None,
            )
            self.db.add_event(
                task_id, actor, "requirement_graph_code_input_repaired",
                "Requirement graph code-input declarations repaired in place",
                {
                    "root_requirement_id": requirement.requirement_id,
                    "expected_revision": expected_revision,
                    "revision": next_revision,
                    "updated_nodes": sorted(update_by_key),
                    "non_code_succeeded_nodes": sorted(non_code_keys),
                    "reset_unstarted_nodes": sorted(reset_node_ids),
                    "prior_blocking_question": prior_question,
                    "reason": reason.strip(),
                    "no_code_publications": no_code_publications,
                    "node_changes": {
                        key: {
                            "before": root_nodes[key].model_dump(mode="json"),
                            "after": node.model_dump(mode="json"),
                        }
                        for key, node in updated_nodes.items()
                    },
                    "code_input_preflight": code_input_preflight,
                },
            )
            refreshed = self._refresh_requirement_graph_locked(
                conn, task_id, requirement.requirement_id,
            )
            runtime_inputs = []
            for node in self._graph_nodes(conn, task_id):
                if node["status"] not in {"ready", "in_review"}:
                    continue
                try:
                    inputs = self._resolve_graph_deliveries_locked(conn, task, node)
                    runtime_inputs.append({
                        "node_key": node["node_key"], "ok": True, "upstream_artifacts": inputs,
                    })
                except EngineError as exc:
                    self._block_graph_code_input_locked(conn, node, exc)
                    runtime_inputs.append({
                        "node_key": node["node_key"], "ok": False,
                        "reason": exc.code, "message": str(exc),
                    })
            rolled = self._rollup_requirement_graph_locked(
                conn, self._get(task_id), requirement.requirement_id,
            )
            return {
                "task_id": task_id,
                "revision": next_revision,
                "updated_nodes": sorted(update_by_key),
                "non_code_succeeded_nodes": sorted(non_code_keys),
                "reset_unstarted_nodes": sorted(reset_node_ids),
                "code_input_preflight": code_input_preflight,
                "runtime_code_inputs": runtime_inputs,
                **refreshed,
                **rolled,
            }

    def _create_requirement_graph_draft_locked(
        self, conn, task: dict[str, Any], *, actor: str, rollout_mode: str,
    ) -> None:
        expected_status = (
            TaskStatus.QUEUED.value if rollout_mode == "default" else TaskStatus.DRAFT.value
        )
        if task["status"] != expected_status:
            raise EngineError("only a new draft task can start a Requirement graph draft",
                              code="state_conflict")
        if task.get("locked_by_worker_id") or task.get("lease_expires_at"):
            raise EngineError("task has a legacy worker lease", code="state_conflict")
        if task.get("stage_history"):
            raise EngineError("graph drafts require a task with no legacy attempts",
                              code="state_conflict")
        if conn.execute("SELECT 1 FROM requirements WHERE task_id=?", (task["id"],)).fetchone():
            raise EngineError("task already has a Requirement graph", code="state_conflict")
        try:
            shadow = map_legacy_task_to_requirement_graph(task)
            mapped_root = shadow.requirements[0]
            manifest = {
                **mapped_root.manifest,
                **({"rollout_mode": "default"} if rollout_mode == "default" else {}),
                **({"source": "orchestrator_plan", "rollout_mode": "custom"}
                   if rollout_mode == "custom" else {}),
                "mapping_warnings": list(shadow.mapping_warnings),
                "editable_nodes": [],
            }
            root = mapped_root.model_copy(update={
                "manifest": manifest,
                "manifest_sha256": manifest_digest(manifest),
                "revision": 0,
                "status": "draft",
                "sealed_at": None,
                "created_by": actor,
            })
            # Keep shadow comparisons and restricted single-Node rollouts unchanged.
            nodes = [node.model_copy(update={
                "status": "pending",
                "can_expand": (rollout_mode in {"custom", "default"} and node.kind == "agent"
                               and not RELEASE_PERMISSIONS.intersection(node.required_permissions)
                               and self._graph_node_routing(task, node.model_dump(mode="json"))["executor"]
                               != "dot"),
                "split_retry_policy": rollout_mode in {"custom", "default"},
            }) for node in shadow.nodes]
            graph = RequirementGraph.model_validate({
                "requirements": [root], "nodes": nodes,
                "dependencies": shadow.dependencies,
                "attempt_history": [],
                "result_summaries": shadow.result_summaries,
                "deliverables": [], "artifacts": shadow.artifacts,
            })
            if rollout_mode == "batch":
                self._require_safe_requirement_graph_batch(task, graph)
            elif rollout_mode == "default":
                self._require_safe_requirement_graph_default(task, graph)
            elif rollout_mode == "custom":
                self._require_custom_requirement_graph_candidate(task)
            else:
                self._require_safe_requirement_graph_canary(task, graph)
        except (TypeError, ValueError) as exc:
            if isinstance(exc, EngineError):
                raise
            raise EngineError(f"cannot create Requirement graph draft: {exc}",
                              code="invalid_graph") from exc
        self._insert_graph_requirement_locked(conn, graph.requirements[0])
        for node in graph.nodes:
            self._insert_graph_node_locked(conn, node)
        self._insert_graph_dependencies_locked(conn, graph.dependencies)
        for summary in graph.result_summaries:
            conn.execute(
                "INSERT INTO result_summaries(summary_id,task_id,requirement_id,node_id,"
                "source_attempt_id,input_version,outcome,verdict,summary,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (summary.summary_id, summary.task_id, summary.requirement_id,
                 summary.node_id, summary.source_attempt_id, summary.input_version,
                 summary.outcome, summary.verdict, summary.summary, summary.created_at),
            )
        for artifact in graph.artifacts:
            conn.execute(
                "INSERT INTO artifacts(artifact_id,task_id,requirement_id,node_id,attempt_id,"
                "name,media_type,size_bytes,sha256,uri,legacy,legacy_payload_json,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (artifact.artifact_id, artifact.task_id, artifact.requirement_id,
                 artifact.node_id, artifact.attempt_id, artifact.name, artifact.media_type,
                 artifact.size_bytes, artifact.sha256, artifact.uri, int(artifact.legacy),
                 canonical_json(artifact.legacy_payload) if artifact.legacy else None,
                 artifact.created_at),
            )
        self.db.add_event(
            task["id"], actor, "requirement_graph_draft_created",
            "Requirement graph draft created from the frozen task plan",
            {"root_requirement_id": root.requirement_id, "revision": root.revision,
             "rollout_mode": rollout_mode},
        )

    def _batch_admission_overrun_locked(
        self, conn, rollout_id: str, candidate_task_id: str,
    ) -> tuple[str, list[str]] | None:
        member_rows = conn.execute(
            "SELECT batch.task_id,tasks.status FROM requirement_graph_batch_tasks AS batch "
            "JOIN tasks ON tasks.id=batch.task_id ORDER BY batch.admitted_at,batch.task_id"
        ).fetchall()
        active_ids = [
            row["task_id"] for row in member_rows
            if row["status"] not in {TaskStatus.DONE.value, TaskStatus.FAILED.value,
                                     TaskStatus.CANCELLED.value}
        ]
        admitted_count = conn.execute(
            "SELECT COUNT(*) FROM requirement_graph_batch_tasks WHERE rollout_id=?",
            (rollout_id,),
        ).fetchone()[0]
        if admitted_count >= BATCH_ROLLOUT_MAX_TASKS:
            return "cumulative_limit_reached", [candidate_task_id]
        if len(active_ids) >= BATCH_ROLLOUT_MAX_ACTIVE_TASKS:
            return "concurrency_limit_exceeded", sorted({*active_ids, candidate_task_id})
        return None

    def create_requirement_graph_draft(self, task_id: str, *, actor: str = "muse") -> dict[str, Any]:
        """Create a custom draft for a fresh proposal or a guarded rollout graph."""
        deferred_error: EngineError | None = None
        with self.db.transaction() as conn:
            task = self._get(task_id)
            is_canary = task_id == self.settings.requirement_graph_canary_task_id
            if is_canary:
                self._require_requirement_graph_canary(task)
                self._create_requirement_graph_draft_locked(
                    conn, task, actor=actor, rollout_mode="canary",
                )
            elif task.get("workflow_type") != "research":
                self._require_custom_requirement_graph_candidate(task)
                self._create_requirement_graph_draft_locked(
                    conn, task, actor=actor, rollout_mode="custom",
                )
            elif self.settings.requirement_graph_batch_enabled:
                rollout_id = self._require_requirement_graph_batch_candidate(task, conn)
                enrolled = conn.execute(
                    "SELECT rollout_id FROM requirement_graph_batch_tasks WHERE task_id=?",
                    (task_id,),
                ).fetchone()
                if enrolled is not None:
                    raise EngineError(
                        "task is already enrolled in a Requirement graph batch",
                        code="state_conflict",
                    )
                overrun = self._batch_admission_overrun_locked(conn, rollout_id, task_id)
                if overrun:
                    reason, affected_ids = overrun
                    if reason != "cumulative_limit_reached":
                        self.db.trip_requirement_graph_batch_rollout(
                            rollout_id, reason, affected_ids,
                        )
                    deferred_error = EngineError(
                        f"Requirement graph batch limit exceeded: {reason}",
                        code=("graph_rollout_limit_reached" if reason == "cumulative_limit_reached"
                              else "graph_rollout_tripped"),
                        context={"rollout_id": rollout_id, "trigger_reason": reason,
                                 "affected_task_ids": affected_ids},
                    )
                else:
                    conn.execute(
                        "INSERT OR IGNORE INTO requirement_graph_batch_rollouts "
                        "(rollout_id,created_at,updated_at) VALUES (?,?,?)",
                        (rollout_id, now_iso(), now_iso()),
                    )
                    conn.execute(
                        "INSERT INTO requirement_graph_batch_tasks(rollout_id,task_id,admitted_at) "
                        "VALUES (?,?,?)",
                        (rollout_id, task_id, now_iso()),
                    )
                    self._create_requirement_graph_draft_locked(
                        conn, task, actor=actor, rollout_mode="batch",
                    )
            else:
                self._require_requirement_graph_canary(task)
        if deferred_error:
            raise deferred_error
        return self.get_requirement_graph_state(task_id)

    def get_requirement_graph_state(self, task_id: str) -> dict[str, Any]:
        """Return a consistent graph view with its legacy root status projection."""
        with self.db.read_snapshot():
            task = self._get(task_id)
            graph = self._load_requirement_graph(self.db._conn, task_id)
            runtime = self.db._conn.execute(
                "SELECT * FROM requirement_graph_runtime WHERE task_id=?", (task_id,)
            ).fetchone()
            root_id = runtime["root_requirement_id"] if runtime else next(
                item.requirement_id for item in graph.requirements if item.depth == 0
            )
            root = next(item for item in graph.requirements if item.requirement_id == root_id)
            awaiting = root.status == "awaiting_acceptance"
            accepted = root.status == "succeeded" and task["status"] == TaskStatus.DONE.value
            approval_contexts = {
                node.node_id: context
                for node in graph.nodes
                if (node.kind == "approval" and node.required_gate and node.status == "in_review")
                if (context := self._graph_approval_context_locked(
                    self.db._conn, task, root, node.model_dump(mode="json"),
                )) is not None
            }
            return {
                "task_id": task_id,
                "active": runtime is not None,
                "runtime": dict(runtime) if runtime else None,
                "task_status": task["status"],
                "task_status_revision": task["status_revision"],
                "root_requirement_id": root_id,
                "revision": root.revision,
                "root_status": root.status,
                "root_acceptance": {
                    "awaiting_human_acceptance": awaiting,
                    "accepted": accepted,
                    "task_status": task["status"],
                    "requirement_status": root.status,
                },
                "approval_contexts": approval_contexts,
                **release_hint(task, graph.nodes),
                "graph": graph.model_dump(mode="json"),
            }

    def _graph_approval_context_locked(
        self, conn, task: dict[str, Any], root: GraphRequirement, node: dict[str, Any],
    ) -> dict[str, Any] | None:
        if (node.get("kind") != "approval" or not node.get("required_gate")
                or node.get("status") != "in_review"):
            return None
        requirement = conn.execute(
            "SELECT requirement_id,revision,manifest_sha256,parent_node_id "
            "FROM requirements WHERE requirement_id=? AND task_id=?",
            (node["requirement_id"], task["id"]),
        ).fetchone()
        if requirement is None:
            raise EngineError("approval Requirement is missing", code="invalid_graph")
        previous = conn.execute(
            "SELECT attempt_id,ordinal,outcome,verdict,finished_at FROM attempt_history "
            "WHERE task_id=? AND node_id=? ORDER BY ordinal DESC LIMIT 1",
            (task["id"], node["node_id"]),
        ).fetchone()
        nodes = self._graph_nodes(conn, task["id"])
        by_id = {item["node_id"]: item for item in nodes}
        pending = list(node.get("depends_on") or [])
        if requirement["parent_node_id"]:
            pending.append(requirement["parent_node_id"])
        visited: set[str] = set()
        upstream_snapshot: list[dict[str, Any]] = []
        while pending:
            ancestor_id = pending.pop()
            if ancestor_id in visited:
                continue
            visited.add(ancestor_id)
            ancestor = by_id.get(ancestor_id)
            if ancestor is None:
                raise EngineError("approval context has a missing prerequisite Node", code="invalid_graph")
            pending.extend(ancestor.get("depends_on") or [])
            ancestor_requirement = conn.execute(
                "SELECT parent_node_id FROM requirements WHERE requirement_id=?",
                (ancestor["requirement_id"],),
            ).fetchone()
            if ancestor_requirement and ancestor_requirement["parent_node_id"]:
                pending.append(ancestor_requirement["parent_node_id"])
            attempt = conn.execute(
                "SELECT attempt_id,ordinal,outcome,verdict,input_digest,finished_at,session_ref_json "
                "FROM attempt_history WHERE task_id=? AND node_id=? ORDER BY ordinal DESC LIMIT 1",
                (task["id"], ancestor_id),
            ).fetchone()
            attempt_snapshot: dict[str, Any] | None = None
            if attempt is not None:
                result = conn.execute(
                    "SELECT summary FROM result_summaries WHERE task_id=? AND node_id=? "
                    "AND source_attempt_id=? ORDER BY created_at DESC,summary_id DESC LIMIT 1",
                    (task["id"], ancestor_id, attempt["attempt_id"]),
                ).fetchone()
                summary = result["summary"] if result else ""
                session_ref = json.loads(attempt["session_ref_json"] or "{}")
                delivery = {
                    key: session_ref[key]
                    for key in (
                        "branch_name", "published_branch", "commit_sha", "observed_head",
                        "upstream_artifacts",
                    )
                    if key in session_ref
                }
                attempt_snapshot = {
                    "attempt_id": attempt["attempt_id"],
                    "ordinal": attempt["ordinal"],
                    "outcome": attempt["outcome"],
                    "verdict": attempt["verdict"],
                    "input_digest": attempt["input_digest"],
                    "finished_at": attempt["finished_at"],
                    "summary_sha256": hashlib.sha256(summary.encode("utf-8")).hexdigest(),
                    "delivery": delivery,
                    "artifacts": self._graph_attempt_artifact_refs_locked(
                        conn, task["id"], ancestor_id, attempt["attempt_id"],
                    ),
                }
            upstream_snapshot.append({
                "node_id": ancestor_id,
                "node_key": ancestor["node_key"],
                "status": ancestor["status"],
                "attempt": attempt_snapshot,
            })
        upstream_snapshot.sort(key=lambda item: item["node_id"])
        node_contract = {
            key: node.get(key)
            for key in (
                "node_id", "node_key", "instruction", "acceptance", "kind", "execution_mode",
                "depends_on", "permission_mode", "workspace_policy", "code_input", "code_output",
                "required_permissions", "required_capabilities", "session_permissions_max",
                "required_gate", "require_verdict", "on_reject", "max_reject_rounds",
            )
        }
        snapshot = {
            "task_id": task["id"],
            "root_requirement_id": root.requirement_id,
            "root_revision": root.revision,
            "root_manifest_sha256": root.manifest_sha256,
            "requirement_id": requirement["requirement_id"],
            "requirement_revision": requirement["revision"],
            "requirement_manifest_sha256": requirement["manifest_sha256"],
            "node_contract": node_contract,
            "task_description_sha256": hashlib.sha256(
                (task.get("description") or "").encode("utf-8"),
            ).hexdigest(),
            "next_decision_ordinal": (previous["ordinal"] if previous else 0) + 1,
            "previous_decision": ({
                "attempt_id": previous["attempt_id"],
                "ordinal": previous["ordinal"],
                "outcome": previous["outcome"],
                "verdict": previous["verdict"],
                "finished_at": previous["finished_at"],
            } if previous else None),
            "upstream": upstream_snapshot,
        }
        digest = hashlib.sha256(canonical_json(snapshot).encode("utf-8")).hexdigest()
        return {"context_digest": digest, **snapshot}

    def edit_requirement_graph_draft(
        self,
        task_id: str,
        expected_revision: int,
        specifications: list[RequirementNodeSpec],
        *,
        actor: str = "muse",
    ) -> dict[str, Any]:
        """Replace the root draft's Node contracts using optimistic concurrency."""
        with self.db.transaction() as conn:
            task = self._get(task_id)
            rows = conn.execute(
                "SELECT * FROM requirements WHERE task_id=? AND depth=0", (task_id,)
            ).fetchall()
            if not rows:
                raise EngineError("task has no Requirement graph draft", code="graph_not_found")
            raw = dict(rows[0])
            raw["manifest"] = json.loads(raw.pop("manifest_json"))
            raw["permission_ceiling_snapshot"] = json.loads(
                raw.pop("permission_ceiling_snapshot_json") or "[]"
            )
            root = GraphRequirement.model_validate(raw)
            if expected_revision != root.revision:
                raise self._graph_revision_conflict(expected_revision, root.revision)
            if root.status != "draft" or conn.execute(
                "SELECT 1 FROM requirement_graph_runtime WHERE task_id=?", (task_id,)
            ).fetchone():
                raise EngineError("only an unsealed Requirement draft can be edited",
                                  code="state_conflict")
            if conn.execute(
                "SELECT 1 FROM requirements WHERE task_id=? AND depth=1 LIMIT 1", (task_id,)
            ).fetchone():
                raise EngineError("root plan editing is closed after child expansion",
                                  code="state_conflict")
            current_nodes = self._graph_nodes(conn, task_id, root.requirement_id)
            required_keys = {node["node_key"] for node in current_nodes if node["required_gate"]}
            try:
                specs = [item if isinstance(item, RequirementNodeSpec)
                         else RequirementNodeSpec.model_validate(item)
                         for item in specifications]
            except (TypeError, ValueError) as exc:
                raise EngineError(f"invalid Node contract: {exc}", code="invalid_graph") from exc
            supplied_by_key = {item.node_key: item for item in specs}
            if len(supplied_by_key) != len(specs):
                raise EngineError("Node keys must be unique within a Requirement", code="invalid_graph")
            if not required_keys <= set(supplied_by_key):
                raise EngineError("required_gate Nodes cannot be removed", code="invalid_graph")
            for key in required_keys:
                if not supplied_by_key[key].required_gate:
                    raise EngineError("required_gate cannot be cleared", code="invalid_graph")
            nodes, edges = self._compile_requirement_node_specs(
                task_id, root.requirement_id, specs, existing_nodes=current_nodes,
            )
            spec_by_key = {item.node_key: item for item in specs}
            for index, node in enumerate(nodes):
                if self._graph_node_routing(task, node.model_dump(mode="json"))["executor"] != "dot":
                    continue
                if spec_by_key[node.node_key].can_expand is True:
                    raise EngineError(
                        "Dot's current protocol does not expose expand_plan; set can_expand=false",
                        code="graph_executor_contract_unsupported",
                        context={"node_key": node.node_key, "executor": "dot"},
                    )
                if spec_by_key[node.node_key].can_expand is None and node.can_expand:
                    nodes[index] = node.model_copy(update={"can_expand": False})
            next_revision = root.revision + 1
            manifest = {
                **root.manifest,
                "editable_nodes": [item.model_dump(mode="json") for item in specs],
                "graph_revision": next_revision,
            }
            updated_root = root.model_copy(update={
                "manifest": manifest,
                "manifest_sha256": manifest_digest(manifest),
                "revision": next_revision,
            })
            try:
                graph = self._load_requirement_graph(conn, task_id)
                replacement = RequirementGraph.model_validate({
                    "requirements": [updated_root], "nodes": nodes,
                    "dependencies": edges,
                    "attempt_history": graph.attempt_history,
                    "result_summaries": [item for item in graph.result_summaries
                                         if item.node_id is None],
                    "deliverables": [item for item in graph.deliverables
                                     if item.node_id is None],
                    "artifacts": [item for item in graph.artifacts
                                  if item.node_id is None],
                })
                if root.manifest.get("source") == "legacy_task_plan":
                    self._require_safe_requirement_graph_migration(task, replacement, conn)
                self._require_graph_code_input_preflight(replacement)
                self._preflight_dispatch(task, nodes, check_keys=True)
            except (TypeError, ValueError) as exc:
                if isinstance(exc, EngineError):
                    raise
                raise EngineError(f"invalid Requirement graph: {exc}", code="invalid_graph") from exc
            conn.execute("DELETE FROM node_dependencies WHERE requirement_id=?", (root.requirement_id,))
            conn.execute("DELETE FROM nodes WHERE requirement_id=?", (root.requirement_id,))
            conn.execute(
                "UPDATE requirements SET manifest_json=?,manifest_sha256=?,revision=? "
                "WHERE requirement_id=? AND revision=? AND status='draft'",
                (canonical_json(replacement.requirements[0].manifest),
                 replacement.requirements[0].manifest_sha256, next_revision,
                 root.requirement_id, expected_revision),
            )
            for node in replacement.nodes:
                self._insert_graph_node_locked(conn, node)
            self._insert_graph_dependencies_locked(conn, replacement.dependencies)
            self.db.add_event(
                task_id, actor, "requirement_graph_draft_edited",
                f"Requirement graph draft advanced to revision {next_revision}",
                {"root_requirement_id": root.requirement_id,
                 "expected_revision": expected_revision, "revision": next_revision},
            )
        return self.get_requirement_graph_state(task_id)

    def seal_requirement_graph(
        self, task_id: str, expected_revision: int, *, actor: str = "muse",
    ) -> dict[str, Any]:
        """Seal a valid root draft and atomically activate graph execution."""
        with self.db.transaction() as conn:
            self._seal_requirement_graph_locked(conn, task_id, expected_revision, actor=actor)
        return self.get_requirement_graph_state(task_id)

    def _seal_requirement_graph_locked(
        self, conn, task_id: str, expected_revision: int, *, actor: str,
    ) -> None:
        task = self._get(task_id)
        row = conn.execute(
            "SELECT * FROM requirements WHERE task_id=? AND depth=0", (task_id,)
        ).fetchone()
        if row is None:
            raise EngineError("task has no Requirement graph draft", code="graph_not_found")
        root = dict(row)
        root["manifest"] = json.loads(root.pop("manifest_json"))
        root["permission_ceiling_snapshot"] = json.loads(
            root.pop("permission_ceiling_snapshot_json") or "[]"
        )
        requirement = GraphRequirement.model_validate(root)
        if expected_revision != requirement.revision:
            raise self._graph_revision_conflict(expected_revision, requirement.revision)
        if requirement.status != "draft":
            raise EngineError("Requirement graph is already sealed", code="state_conflict")
        if task["status"] != TaskStatus.QUEUED.value:
            raise EngineError("only a queued task can seal its Requirement graph",
                              code="state_conflict")
        if task.get("locked_by_worker_id") or task.get("lease_expires_at"):
            raise EngineError("legacy task lease must be clear before graph activation",
                              code="state_conflict")
        if any(attempt.get("outcome") == "running" for attempt in task.get("stage_history") or []):
            raise EngineError("legacy task attempt is still running", code="state_conflict")
        try:
            graph = self._load_requirement_graph(conn, task_id)
        except ValueError as exc:
            raise EngineError(f"invalid Requirement graph: {exc}", code="invalid_graph") from exc
        code_input_preflight = self._require_graph_code_input_preflight(graph)
        self._preflight_dispatch(task, graph.nodes, check_keys=bool(requirement.manifest.get("editable_nodes")))
        if requirement.manifest.get("source") == "legacy_task_plan":
            self._require_safe_requirement_graph_migration(task, graph, conn)
        if any(
            node.permission_mode == "workspace-write"
            and "code.write" not in node.required_permissions
            for node in graph.nodes
        ):
            raise EngineError(
                "workspace-write Nodes must require code.write", code="invalid_graph",
            )
        plan = requirement.manifest.get("plan")
        stage_routes = requirement.manifest.get("stage_routes") or {}
        if not isinstance(plan, dict):
            raise EngineError("Requirement draft is missing its frozen task plan",
                              code="invalid_graph")
        expected_plan_sha256 = hashlib.sha256(canonical_json({
            "plan": plan, "stage_routes": stage_routes,
        }).encode("utf-8")).hexdigest()
        if expected_plan_sha256 != self._graph_plan_sha256(task):
            raise EngineError("the frozen task plan changed after graph draft creation",
                              code="state_conflict")
        reachability = self._requirement_graph_reachability_locked(
            conn, task, graph, now=now_iso(),
        )
        if reachability["conflicts"]:
            conflict_keys = ", ".join(
                item["node_key"] for item in reachability["conflicts"]
            )
            raise EngineError(
                f"Requirement graph has unreachable Node declarations: {conflict_keys}",
                code="graph_reachability_conflict",
                context={
                    "reachability": reachability,
                    "unreachable_nodes": reachability["unreachable_nodes"],
                },
            )
        sealed_at = now_iso()
        next_revision = requirement.revision + 1
        cursor = conn.execute(
            "UPDATE requirements SET status='sealed',sealed_at=?,revision=? "
            "WHERE requirement_id=? AND status='draft' AND revision=?",
            (sealed_at, next_revision, requirement.requirement_id, expected_revision),
        )
        if cursor.rowcount != 1:
            current = conn.execute(
                "SELECT revision FROM requirements WHERE requirement_id=?",
                (requirement.requirement_id,),
            ).fetchone()["revision"]
            raise self._graph_revision_conflict(expected_revision, current)
        self.db.add_event(
            task_id, actor, "requirement_graph_sealed",
            "Requirement graph sealed and activated",
            {"root_requirement_id": requirement.requirement_id,
             "revision": next_revision, "plan_sha256": expected_plan_sha256,
             "reachability": reachability, "code_input_preflight": code_input_preflight},
        )
        self.activate_requirement_graph(
            task_id, requirement.requirement_id,
            expected_status_revision=task["status_revision"],
            expected_plan_sha256=expected_plan_sha256,
            actor=actor,
        )

    def activate_requirement_graph(
        self,
        task_id: str,
        root_requirement_id: str,
        *,
        expected_status_revision: int,
        expected_plan_sha256: str,
        actor: str = "muse",
    ) -> dict[str, Any]:
        """Atomically make a validated v2 graph the sole execution owner of a task.

        Shadow graphs created by the legacy mapper have no runtime row, so merely
        projecting a task never moves it onto this scheduler.
        """
        with self.db.transaction() as conn:
            task = self._get(task_id)
            existing = conn.execute(
                "SELECT * FROM requirement_graph_runtime WHERE task_id=?", (task_id,)
            ).fetchone()
            if existing is not None:
                if (existing["root_requirement_id"] == root_requirement_id
                        and existing["plan_sha256"] == expected_plan_sha256):
                    return dict(existing)
                raise EngineError("task already has a different active Requirement graph", code="state_conflict")
            if task["status"] != TaskStatus.QUEUED.value:
                raise EngineError("only a queued task without an active legacy attempt can activate a graph",
                                  code="state_conflict")
            if task.get("locked_by_worker_id") or task.get("lease_expires_at"):
                raise EngineError("legacy task lease must be clear before graph activation", code="state_conflict")
            if any(attempt.get("outcome") == "running" for attempt in task.get("stage_history") or []):
                raise EngineError("legacy attempt history still contains a running attempt", code="state_conflict")
            if task["status_revision"] != expected_status_revision:
                raise EngineError("task status changed before graph activation", code="state_conflict")
            plan_sha256 = self._graph_plan_sha256(task)
            if plan_sha256 != expected_plan_sha256:
                raise EngineError("task plan changed before graph activation", code="state_conflict")
            try:
                graph = self._load_requirement_graph(conn, task_id)
            except ValueError as exc:
                raise EngineError(f"invalid Requirement graph: {exc}", code="invalid_graph") from exc
            root = next((item for item in graph.requirements
                         if item.requirement_id == root_requirement_id), None)
            if root is None or root.depth != 0 or root.status != "sealed":
                raise EngineError("activation requires the sealed root Requirement", code="invalid_graph")
            if root.manifest.get("source") == "legacy_task_plan":
                self._require_safe_requirement_graph_migration(task, graph, conn)
            self._preflight_dispatch(task, graph.nodes, check_keys=bool(root.manifest.get("editable_nodes")))
            activated_at = now_iso()
            conn.execute(
                "INSERT INTO requirement_graph_runtime(task_id,root_requirement_id,plan_sha256,"
                "activated_status_revision,activated_at,activated_by) VALUES (?,?,?,?,?,?)",
                (task_id, root_requirement_id, plan_sha256, expected_status_revision, activated_at, actor),
            )
            self.db.auto_assignment.release_stale_assignment(
                task_id, task["current_stage"], reason="requirement_graph_activated",
            )
            conn.execute(
                "UPDATE nodes SET status=CASE WHEN execution_mode='interactive' THEN 'in_review' ELSE 'ready' END "
                "WHERE requirement_id=? AND status='pending' "
                "AND NOT EXISTS (SELECT 1 FROM node_dependencies d JOIN nodes predecessor "
                "ON predecessor.node_id=d.depends_on_node_id WHERE d.node_id=nodes.node_id "
                "AND predecessor.status NOT IN ('succeeded','skipped'))",
                (root_requirement_id,),
            )
            self.db.add_event(
                task_id, actor, "requirement_graph_activated",
                "Requirement graph activated after status-revision and plan-digest checks",
                {"root_requirement_id": root_requirement_id,
                 "plan_sha256": plan_sha256,
                 "activated_status_revision": expected_status_revision},
            )
            if conn.execute(
                "SELECT 1 FROM nodes WHERE requirement_id=? AND status='in_review' LIMIT 1",
                (root_requirement_id,),
            ).fetchone():
                self._rollup_requirement_graph_locked(
                    conn, self._get(task_id), root_requirement_id,
                )
            return dict(conn.execute(
                "SELECT * FROM requirement_graph_runtime WHERE task_id=?", (task_id,)
            ).fetchone())

    @staticmethod
    def _decode_graph_node(row, dependencies: list[str] | None = None) -> dict[str, Any]:
        node = dict(row)
        node["depends_on"] = dependencies or []
        node["code_input"] = json.loads(node.pop("code_input_json"))
        node["required_permissions"] = json.loads(node.pop("required_permissions_json") or "[]")
        node["required_capabilities"] = json.loads(node.pop("required_capabilities_json") or "[]")
        node["session_permissions_max"] = json.loads(node.pop("session_permissions_max_json") or "[]")
        node["legacy_stage_config"] = json.loads(node.pop("legacy_stage_config_json") or "{}")
        for key in (
            "can_expand", "require_code_delivery", "require_verdict", "required_gate",
            "split_retry_policy",
        ):
            node[key] = bool(node[key])
        return node

    def _graph_node_with_dependencies(self, conn, row) -> dict[str, Any]:
        edges = conn.execute(
            "SELECT depends_on_node_id FROM node_dependencies WHERE requirement_id=? AND node_id=? "
            "ORDER BY depends_on_node_id", (row["requirement_id"], row["node_id"]),
        )
        return self._decode_graph_node(row, [edge[0] for edge in edges])

    def _graph_nodes(self, conn, task_id: str, requirement_id: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM nodes WHERE task_id=?"
        args: tuple[Any, ...] = (task_id,)
        if requirement_id is not None:
            sql += " AND requirement_id=?"
            args = (task_id, requirement_id)
        sql += " ORDER BY requirement_id,node_key,node_id"
        rows = conn.execute(sql, args).fetchall()
        return [self._graph_node_with_dependencies(conn, row) for row in rows]

    def _graph_ready_nodes_locked(self, conn, task_id: str, root_requirement_id: str) -> list[dict[str, Any]]:
        nodes = self._graph_nodes(conn, task_id)
        by_id = {node["node_id"]: node for node in nodes}
        requirements = {
            row["requirement_id"]: dict(row)
            for row in conn.execute(
                "SELECT requirement_id,status,depth,parent_node_id FROM requirements WHERE task_id=?",
                (task_id,),
            ).fetchall()
        }
        ready = []
        for node in nodes:
            requirement = requirements.get(node["requirement_id"])
            if (node["status"] not in {"pending", "ready"} or requirement is None
                    or requirement["status"] not in {"sealed", "running", "waiting_children"}):
                continue
            if requirement["depth"] == 1:
                parent = by_id.get(requirement["parent_node_id"])
                if parent is None or parent["status"] != "waiting_children":
                    continue
            if any(by_id[dependency]["status"] not in {"succeeded", "skipped"}
                   for dependency in node["depends_on"]):
                continue
            # Rework to another sibling waits for that exact target to finish.
            latest = conn.execute(
                "SELECT outcome FROM attempt_history WHERE node_id=? ORDER BY ordinal DESC LIMIT 1",
                (node["node_id"],),
            ).fetchone()
            on_reject = node.get("on_reject")
            if (latest and latest["outcome"] == "rejected" and on_reject
                    and on_reject not in {"needs_human", node["node_id"]}
                    and by_id[on_reject]["status"] not in {"succeeded", "skipped"}):
                continue
            ready.append({**node, "status": "ready"})
        return ready

    def list_ready_requirement_nodes(self, task_id: str) -> list[dict[str, Any]]:
        """Return graph nodes whose same-Requirement predecessors are all done or skipped."""
        with self.db.read_snapshot():
            task, runtime = self._require_graph_runtime(self.db._conn, task_id)
            if task.get("status") in {TaskStatus.CANCELLED.value, TaskStatus.DONE.value}:
                return []
            # The snapshot makes readiness and predecessor states consistent.
            return self._graph_ready_nodes_locked(
                self.db._conn, task_id, runtime["root_requirement_id"]
            )

    def _graph_identity_candidate(
        self,
        task: dict[str, Any],
        node: dict[str, Any],
        worker_id: str,
        executor: str,
        *,
        now: str,
        workers: list[dict[str, Any]] | None = None,
        registry: dict[str, Any] | None = None,
        allow_draining_worker: bool = False,
        allow_push_node: bool = False,
    ) -> dict[str, Any] | None:
        if (not self.settings.agent_registry_enabled or node["kind"] != "agent"
                or node["execution_mode"] != "auto" or executor == "human"):
            return None
        requirement = self.db.query_one(
            "SELECT depth FROM requirements WHERE task_id=? AND requirement_id=?",
            (task["id"], node["requirement_id"]),
        )
        if (requirement and requirement["depth"] == 1
                and self._graph_executor_contract_rejection(node, executor)):
            return None
        workers = workers if workers is not None else self.db.list_workers(
            self.settings.lease_seconds, as_of=now
        )
        registry = registry if registry is not None else self.db.agent_registry.snapshot()
        worker = next((item for item in workers if item["id"] == worker_id), None)
        # Renew and result callers opt in only after validating the existing attempt fence.
        if (worker is None or not worker["online"]
                or (worker["draining"] and not allow_draining_worker)
                or (worker["node_kind"] == "push_mcp" and not allow_push_node)
                or executor not in worker["capabilities"]):
            return None
        # Dot is a push-only readonly adviser. Its authenticated MCP fetch path
        # may claim a graph Node after the Dot assignment fence is validated,
        # while generic Worker graph claims remain pull-only.
        if allow_push_node and (
            worker["node_kind"] != "push_mcp"
            or executor != "dot"
            or node["permission_mode"] != "readonly"
            or set(node["required_permissions"]) & {"code.write", "code.push", "pr.merge", "deploy"}
        ):
            return None
        routing = self._graph_node_routing(task, node)
        if routing["executor"] not in {None, "auto", executor}:
            return None
        # Already running attempts must still be able to renew and report.
        if executor == "cue" and node["status"] != "running" and self._node_cue_missing(task, node, routing):
            return None
        required_permissions = set(node["required_permissions"])
        session_ceiling = set(node["session_permissions_max"])
        if not required_permissions <= session_ceiling:
            return None
        if required_permissions & HUMAN_ONLY_PERMISSION_ATOMS:
            return None
        if node["permission_mode"] == "readonly" and required_permissions & {"code.write", "code.push"}:
            return None
        if node["permission_mode"] == "workspace-write" and "code.write" not in required_permissions:
            return None
        required_capabilities = set(routing["required_capabilities"]) | {executor}
        project_id = task.get("repo") or "_none"
        for instance in registry["instances"]:
            if (instance["worker_id"] != worker_id or instance["executor"] not in {executor, "*"}
                    or instance["status"] != "active"):
                continue
            agent = next((item for item in registry["agents"]
                          if item["id"] == instance["agent_id"]), None)
            grant = next((item for item in registry["grants"] if (
                item["project_id"] == project_id and item["agent_id"] == instance["agent_id"]
                and item["workspace_id"] == instance["workspace_id"]
                and item["enabled"]
            )), None)
            pinned_agent_id = routing["pinned_agent_id"]
            if (agent is None or grant is None or agent["status"] != "active"
                    or agent["workspace_id"] != instance["workspace_id"]
                    or (pinned_agent_id and pinned_agent_id != agent["id"])):
                continue
            if (not required_permissions <= set(agent["permissions"])
                    or not required_permissions <= set(grant["permissions"])
                    or not required_permissions <= session_ceiling):
                continue
            if (not required_capabilities <= set(agent["capabilities"])
                    or not required_capabilities <= set(worker["capabilities"])):
                continue
            effective_permissions = (
                set(agent["permissions"]) & set(grant["permissions"]) & session_ceiling
            ) - HUMAN_ONLY_PERMISSION_ATOMS
            if node["permission_mode"] == "readonly":
                effective_permissions -= {"code.write", "code.push"}
            return {
                "worker": worker,
                "agent": agent,
                "instance": instance,
                "grant": grant,
                "executor": executor,
                "permissions_snapshot": sorted(effective_permissions),
                "capabilities_snapshot": sorted(
                    set(agent["capabilities"]) & set(worker["capabilities"])
                ),
            }
        return None

    @staticmethod
    def _graph_node_routing(task: dict[str, Any], node: dict[str, Any]) -> dict[str, Any]:
        """Resolve frozen per-stage routing overrides for legacy-mapped Nodes."""
        stage_config = node.get("legacy_stage_config") or {}
        stage_name = stage_config.get("name") or node.get("node_key")
        routes = task.get("stage_routes") or {}
        route = routes.get(stage_name, {}) if isinstance(routes, dict) else {}
        if not isinstance(route, dict):
            route = {}
        routed_capabilities = route.get("required_capabilities")
        required_capabilities = (
            routed_capabilities
            if routed_capabilities is not None
            else node["required_capabilities"]
        )
        return {
            "executor": route.get("executor") or stage_config.get("default_executor", "codex"),
            "pinned_agent_id": route.get("pinned_agent_id")
            or stage_config.get("pinned_agent_id"),
            "required_capabilities": required_capabilities or [],
        }

    def _graph_capacity_available(self, conn, candidate: dict[str, Any], *, now: str) -> bool:
        worker = candidate["worker"]
        agent = candidate["agent"]
        executor = candidate["executor"]
        running_by_executor = self.db.running_counts_by_executor(
            worker["id"], worker["capabilities"],
        )
        worker_load = sum(running_by_executor.values())
        executor_load = running_by_executor.get(executor, 0)
        graph_agent_load = conn.execute(
            "SELECT COUNT(*) FROM attempt_history WHERE outcome='running' AND lease_expires_at>? "
            "AND owner_kind='agent' AND owner_id=?", (now, agent["id"]),
        ).fetchone()[0]
        legacy_agent_load = conn.execute(
            "SELECT COUNT(*) FROM tasks AS task, json_each(task.stage_history_json) AS attempt "
            "WHERE task.status='running' AND json_extract(attempt.value,'$.outcome')='running' "
            "AND json_extract(attempt.value,'$.agent_id')=?", (agent["id"],),
        ).fetchone()[0]
        reserved_worker_load = conn.execute(
            "SELECT COUNT(*) FROM task_auto_assignments WHERE worker_id=? AND status='assigned' "
            "AND lease_expires_at>?", (worker["id"], now),
        ).fetchone()[0]
        reserved_executor_load = conn.execute(
            "SELECT COUNT(*) FROM task_auto_assignments WHERE worker_id=? AND executor=? "
            "AND status='assigned' AND lease_expires_at>?", (worker["id"], executor, now),
        ).fetchone()[0]
        reserved_agent_load = conn.execute(
            "SELECT COUNT(*) FROM task_auto_assignments WHERE agent_id=? AND status='assigned' "
            "AND lease_expires_at>?", (agent["id"], now),
        ).fetchone()[0]
        worker_limit = worker.get("max_concurrency")
        if worker_limit is not None and worker_load + reserved_worker_load >= worker_limit:
            return False
        executor_limit = worker.get("executor_concurrency", {}).get(executor)
        instance_limit = candidate["instance"].get("max_concurrency")
        executor_limits = [
            int(limit) for limit in (executor_limit, instance_limit) if limit is not None
        ]
        if executor_limits and executor_load + reserved_executor_load >= min(executor_limits):
            return False
        agent_limit = agent.get("max_concurrency")
        if agent_limit is not None and (
            graph_agent_load + legacy_agent_load + reserved_agent_load >= agent_limit
        ):
            return False
        return True

    @staticmethod
    def _graph_static_identity_candidates(
        task: dict[str, Any], node: dict[str, Any], executor: str,
        registry: dict[str, Any], *, enforce_executor_contract: bool = False,
    ) -> tuple[list[dict[str, Any]], list[str]]:
        """Find identities that could satisfy a Node contract independent of liveness.

        A seal dry-run must distinguish a bad declaration from an agent that is
        temporarily offline.  The live matcher below intentionally requires a
        heartbeat, so this pass checks the durable Agent, instance, and project
        grant records without treating a missing heartbeat as a contract error.
        """
        if not registry.get("agents") and not registry.get("instances"):
            return [], ["agent_registry_disabled"]
        routing = TaskEngine._graph_node_routing(task, node)
        contract_error = (
            TaskEngine._graph_executor_contract_rejection(node, executor)
            if enforce_executor_contract else None
        )
        if contract_error:
            return [], ["executor_contract_unsupported"]
        if routing["executor"] not in {None, "auto", executor}:
            return [], ["executor_route_mismatch"]
        required_permissions = set(node.get("required_permissions") or [])
        session_ceiling = set(node.get("session_permissions_max") or [])
        if not required_permissions <= session_ceiling:
            return [], ["required_permissions_not_in_session_ceiling"]
        if required_permissions & HUMAN_ONLY_PERMISSION_ATOMS:
            return [], ["human_only_permission_requires_gate"]
        if node.get("permission_mode") == "readonly" and required_permissions & {
            "code.write", "code.push",
        }:
            return [], ["readonly_write_permission"]
        if (node.get("permission_mode") == "workspace-write"
                and "code.write" not in required_permissions):
            return [], ["workspace_write_requires_code_write"]

        required_capabilities = set(routing["required_capabilities"] or []) | {executor}
        project_id = task.get("repo") or "_none"
        agents = {item["id"]: item for item in registry.get("agents", [])}
        static: list[dict[str, Any]] = []
        reasons: set[str] = set()
        for instance in registry.get("instances", []):
            if (instance.get("status") != "active"
                    or instance.get("executor") not in {executor, "*"}):
                continue
            agent = agents.get(instance.get("agent_id"))
            if agent is None or agent.get("status") != "active":
                reasons.add("agent_inactive")
                continue
            grant = next((item for item in registry.get("grants", []) if (
                item.get("project_id") == project_id
                and item.get("agent_id") == agent.get("id")
                and item.get("workspace_id") == instance.get("workspace_id")
                and item.get("enabled")
            )), None)
            if grant is None:
                reasons.add("missing_project_grant")
                continue
            pinned_agent_id = routing.get("pinned_agent_id")
            if pinned_agent_id and pinned_agent_id != agent.get("id"):
                reasons.add("pinned_agent_unavailable")
                continue
            if not required_permissions <= set(agent.get("permissions") or []):
                reasons.add("missing_agent_permissions")
                continue
            if not required_permissions <= set(grant.get("permissions") or []):
                reasons.add("missing_project_permissions")
                continue
            missing_capabilities = required_capabilities - set(agent.get("capabilities") or [])
            if missing_capabilities:
                reasons.add("missing_agent_capabilities")
                continue
            static.append({
                "worker_id": instance.get("worker_id"),
                "executor": executor,
                "agent_id": agent["id"],
                "agent_instance_id": instance["id"],
                "required_capabilities": sorted(required_capabilities),
                "required_permissions": sorted(required_permissions),
            })
        if not static and not reasons:
            reasons.add("no_active_instance")
        return static, sorted(reasons)

    def _requirement_graph_reachability_locked(
        self, conn, task: dict[str, Any], graph: RequirementGraph, *, now: str,
    ) -> dict[str, Any]:
        """Dry-run every Node's claim path before a draft is sealed.

        This method is deliberately side-effect free.  It returns a detailed
        report for audit/error responses and only marks a Node as a hard
        conflict when its frozen contract has no authorized execution identity.
        A known identity with no current heartbeat remains a transient
        ``temporarily_unavailable`` result.
        """
        workers = self.db.list_workers(self.settings.lease_seconds, as_of=now)
        registry = self.db.agent_registry.snapshot() if self.settings.agent_registry_enabled else {
            "agents": [], "instances": [], "grants": [],
        }
        nodes: list[dict[str, Any]] = []
        conflicts: list[dict[str, Any]] = []
        transient: list[dict[str, Any]] = []
        requirement_depths = {
            item.requirement_id: item.depth for item in graph.requirements
        }
        for node in graph.nodes:
            routing = self._graph_node_routing(task, node.model_dump(mode="json"))
            configured_executor = routing["executor"]
            contract = {
                "executor": configured_executor,
                "required_capabilities": sorted(set(routing["required_capabilities"] or [])),
                "required_permissions": sorted(set(node.required_permissions)),
                "session_permissions_max": sorted(set(node.session_permissions_max)),
                "required_gate": bool(node.required_gate),
            }
            base = {
                "node_id": node.node_id,
                "node_key": node.node_key,
                "kind": node.kind,
                "execution_mode": node.execution_mode,
                **contract,
            }
            if requirement_depths.get(node.requirement_id) == 1:
                reason = self._graph_executor_contract_rejection(
                    node.model_dump(mode="json"), configured_executor,
                )
                if reason:
                    report = {
                        **base, "reachable": False, "availability": "unreachable",
                        "gate": False, "candidates": [],
                        "rejections": [{"reason": "executor_contract_unsupported",
                                        "message": reason}],
                    }
                    nodes.append(report)
                    conflicts.append(report)
                    continue
            cue_agent = configured_executor == "cue" or routing["pinned_agent_id"] == "cue"
            # ``required_gate`` can mark an automated Agent verdict as required.
            # It must still pass the same executor, authorization and liveness
            # checks as any other auto Node. Only explicit human/interactive
            # Nodes are reachable without an agent candidate.
            if node.kind == "approval" or node.execution_mode == "interactive":
                nodes.append({
                    **base,
                    "reachable": True,
                    "availability": "human_gate",
                    "gate": True,
                    "candidates": [],
                    "rejections": [],
                })
                continue

            if cue_agent:
                base["agent_capabilities"] = cue_capabilities()
                missing = self._node_cue_missing(task, node.model_dump(), routing)
                if missing:
                    report = {
                        **base, "reachable": False, "availability": "unreachable",
                        "gate": False, "candidates": [],
                        "rejections": [{"reason": "agent_capability_conflict",
                                        "missing_capabilities": missing}],
                    }
                    nodes.append(report)
                    conflicts.append(report)
                    continue
            executors = (
                ["codex", "antigravity"]
                if configured_executor in {None, "auto"}
                else [configured_executor]
            )
            static_candidates: list[dict[str, Any]] = []
            static_reasons: set[str] = set()
            online_candidates: list[dict[str, Any]] = []
            online_contract_rejections: list[dict[str, Any]] = []
            for executor in executors:
                static, reasons = self._graph_static_identity_candidates(
                    task, node.model_dump(mode="json"), executor, registry,
                    enforce_executor_contract=requirement_depths.get(node.requirement_id) == 1,
                )
                # Match the explicit readonly push route in prepare_dot_dispatches.
                # A registry seed alone cannot grant access to a project.
                push = executor == "dot"
                if push:
                    principal = self.settings.dot_principal_id
                    push_worker = self.settings.dot_worker_id
                    project = task.get("repo") or "_none"
                    if (not self.settings.dot_enabled or node.permission_mode != "readonly"
                            or not conn.execute(
                                "SELECT 1 FROM dot_project_grants "
                                "WHERE principal_id=? AND project_key=? AND enabled=1",
                                (principal, project),
                            ).fetchone()):
                        static_reasons.add("executor_route_unavailable")
                        continue
                    static = [item for item in static if item["worker_id"] == push_worker]
                static_candidates.extend(static)
                static_reasons.update(reasons)
                if push and not conn.execute(
                    "SELECT 1 FROM dot_subscriptions WHERE principal_id=? AND worker_id=? "
                    "AND project_key=? AND event_name='task.assigned' "
                    "AND status='active' AND expires_at>?",
                    (principal, push_worker, project, now),
                ).fetchone():
                    # Subscription renewal is transient and must not occur during a dry-run.
                    continue
                # A newly expanded child Requirement is intentionally not inserted
                # yet. Do not let live candidate matching bypass the execution
                # contract rejection that the static matcher already recorded.
                if (requirement_depths.get(node.requirement_id) == 1
                        and self._graph_executor_contract_rejection(
                            node.model_dump(mode="json"), executor,
                        )):
                    continue
                for static_candidate in static:
                    worker = next(
                        (item for item in workers
                         if item["id"] == static_candidate["worker_id"]), None,
                    )
                    if worker is None or not worker["online"]:
                        continue
                    missing_capabilities = sorted(
                        set(static_candidate["required_capabilities"])
                        - set(worker.get("capabilities") or [])
                    )
                    if missing_capabilities:
                        online_contract_rejections.append({
                            "reason": "missing_capabilities",
                            "worker_id": worker["id"],
                            "missing_capabilities": missing_capabilities,
                        })
                for worker in workers:
                    if push and worker["id"] != push_worker:
                        continue
                    match = self._graph_identity_candidate(
                        task, node.model_dump(mode="json"), worker["id"], executor,
                        now=now, workers=workers, registry=registry, allow_push_node=push,
                    )
                    if match and self._graph_capacity_available(conn, match, now=now):
                        online_candidates.append({
                            "worker_id": worker["id"],
                            "executor": executor,
                            "agent_id": match["agent"]["id"],
                            "agent_instance_id": match["instance"]["id"],
                            "permissions": match["permissions_snapshot"],
                            "capabilities": match["capabilities_snapshot"],
                        })

            if online_candidates:
                node_report = {
                    **base,
                    "reachable": True,
                    "availability": "online",
                    "gate": False,
                    "candidates": online_candidates,
                    "rejections": [],
                }
            elif online_contract_rejections:
                node_report = {
                    **base,
                    "reachable": False,
                    "availability": "unreachable",
                    "gate": False,
                    "candidates": static_candidates,
                    "rejections": online_contract_rejections,
                }
                conflicts.append(node_report)
            elif static_candidates and not (static_reasons & {"executor_route_unavailable"}):
                node_report = {
                    **base,
                    "reachable": False,
                    "availability": "temporarily_unavailable",
                    "gate": False,
                    "candidates": static_candidates,
                    "rejections": [{"reason": "no_online_candidate"}],
                }
                transient.append(node_report)
            else:
                reasons = sorted(static_reasons or {"no_authorized_agent"})
                node_report = {
                    **base,
                    "reachable": False,
                    "availability": "unreachable",
                    "gate": False,
                    "candidates": static_candidates,
                    "rejections": [{"reason": reason} for reason in reasons],
                }
                conflicts.append(node_report)
            nodes.append(node_report)

        report = {
            "task_id": task["id"],
            "root_requirement_id": next(
                (item.requirement_id for item in graph.requirements if item.depth == 0), None,
            ),
            "revision": next(
                (item.revision for item in graph.requirements if item.depth == 0), None,
            ),
            "checked_at": now,
            # ``reachable`` is the strict live-worker result.  ``ok`` is the
            # sealability result, which stays true for a valid contract whose
            # only issue is a transiently missing heartbeat.
            "reachable": not conflicts and not transient,
            "ok": not conflicts,
            "nodes": nodes,
            "conflicts": conflicts,
            "unreachable_nodes": conflicts,
            "temporarily_unavailable_nodes": transient,
        }
        return report

    def dry_run_requirement_graph_reachability(self, task_id: str) -> dict[str, Any]:
        """Return a side-effect-free pre-seal claimability report for every Node."""
        with self.db.read_snapshot():
            task = self._get(task_id)
            graph = self._load_requirement_graph(self.db._conn, task_id)
            root = next((item for item in graph.requirements if item.depth == 0), None)
            if root is None:
                raise EngineError("task has no Requirement graph draft", code="graph_not_found")
            if root.status != "draft":
                raise EngineError("Requirement graph is already sealed", code="state_conflict")
            return self._requirement_graph_reachability_locked(
                self.db._conn, task, graph, now=now_iso(),
            )

    # Keep the noun-first spelling available to callers that use the graph
    # terminology from the MCP/API documentation.
    requirement_graph_reachability_dry_run = dry_run_requirement_graph_reachability

    def graph_authorized_candidates(
        self, task_id: str, node_id: str, *, executor: str | None = None,
    ) -> list[dict[str, Any]]:
        """Match an active ready Node against live workers, Agent identity, and project grants."""
        now = now_iso()
        with self.db.read_snapshot():
            task, runtime = self._require_graph_runtime(self.db._conn, task_id)
            row = self.db.query_one("SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task_id, node_id))
            if row is None:
                raise EngineError(f"Node {node_id} not found", code="not_found")
            node = self._decode_graph_node(row)
            if not any(item["node_id"] == node_id for item in self._graph_ready_nodes_locked(
                self.db._conn, task_id, runtime["root_requirement_id"]
            )):
                return []
            configured = self._graph_node_routing(task, node)["executor"]
            if executor is not None and configured not in {None, "auto", executor}:
                return []
            executors = [executor] if executor else (
                ["codex", "antigravity"] if configured in {None, "auto"} else [configured]
            )
            workers = self.db.list_workers(self.settings.lease_seconds, as_of=now)
            registry = self.db.agent_registry.snapshot() if self.settings.agent_registry_enabled else {
                "agents": [], "instances": [], "grants": [],
            }
            candidates = []
            for worker in workers:
                for executor_name in executors:
                    match = self._graph_identity_candidate(
                        task, node, worker["id"], executor_name, now=now,
                        workers=workers, registry=registry,
                    )
                    if match and self._graph_capacity_available(self.db._conn, match, now=now):
                        candidates.append({
                            "worker_id": worker["id"],
                            "executor": executor_name,
                            "agent_id": match["agent"]["id"],
                            "agent_instance_id": match["instance"]["id"],
                            "permissions": match["permissions_snapshot"],
                            "capabilities": match["capabilities_snapshot"],
                        })
            return candidates

    def refresh_requirement_graph(self, task_id: str) -> dict[str, Any]:
        """Persist dependency unlocks, child convergence, and deadlock guardrails."""
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            result = self._refresh_requirement_graph_locked(conn, task_id, runtime["root_requirement_id"])
            rolled = self._rollup_requirement_graph_locked(conn, task, runtime["root_requirement_id"])
            return {**result, **rolled}

    def _refresh_requirement_graph_locked(
        self, conn, task_id: str, root_requirement_id: str,
    ) -> dict[str, Any]:
        requirements = [dict(row) for row in conn.execute(
            "SELECT * FROM requirements WHERE task_id=? ORDER BY depth DESC,requirement_id",
            (task_id,),
        ).fetchall()]
        nodes = self._graph_nodes(conn, task_id)
        by_id = {node["node_id"]: node for node in nodes}
        changed = 0
        deadlock: str | None = None

        # The schema trigger rejects cycles on write. Repeat a bounded Kahn
        # check here so imported or manually repaired databases fail closed.
        for requirement in requirements:
            scoped = [node for node in nodes if node["requirement_id"] == requirement["requirement_id"]]
            indegree = {node["node_id"]: 0 for node in scoped}
            outgoing: dict[str, list[str]] = {node["node_id"]: [] for node in scoped}
            for node in scoped:
                for predecessor in node["depends_on"]:
                    if predecessor not in indegree:
                        deadlock = "dependency references a non-sibling Node"
                        break
                    indegree[node["node_id"]] += 1
                    outgoing[predecessor].append(node["node_id"])
            queue = [node_id for node_id, degree in indegree.items() if degree == 0]
            visited = 0
            while queue:
                node_id = queue.pop()
                visited += 1
                for successor in outgoing[node_id]:
                    indegree[successor] -= 1
                    if indegree[successor] == 0:
                        queue.append(successor)
            if deadlock or visited != len(scoped):
                deadlock = deadlock or "dependency cycle detected"
                break

        if deadlock:
            conn.execute(
                "UPDATE nodes SET status='blocked' WHERE task_id=? AND status IN ('pending','ready')",
                (task_id,),
            )
            conn.execute(
                "UPDATE requirements SET status='needs_review' WHERE task_id=? "
                "AND status IN ('sealed','running','waiting_children')", (task_id,),
            )
            self.db.add_event(
                task_id, "system", "requirement_graph_deadlock",
                f"Requirement graph scheduler stopped: {deadlock}",
                {"root_requirement_id": root_requirement_id, "reason": deadlock},
            )
            return {"deadlock": True, "reason": deadlock, "unlocked_nodes": 0}

        # Child Requirements settle independently. A successful child wakes
        # its yielded parent Node, which receives a fresh attempt on claim.
        for requirement in requirements:
            if requirement["depth"] != 1 or requirement["status"] not in {
                "sealed", "running", "waiting_children",
            }:
                continue
            scoped = [node for node in nodes if node["requirement_id"] == requirement["requirement_id"]]
            statuses = {node["status"] for node in scoped}
            if statuses and statuses <= {"succeeded", "skipped"}:
                conn.execute(
                    "UPDATE requirements SET status='succeeded' WHERE requirement_id=?",
                    (requirement["requirement_id"],),
                )
                parent = by_id.get(requirement["parent_node_id"])
                if parent and parent["status"] == "waiting_children":
                    conn.execute("UPDATE nodes SET status='ready' WHERE node_id=?", (parent["node_id"],))
                    conn.execute(
                        "UPDATE requirements SET status='running' WHERE requirement_id=? "
                        "AND status='waiting_children'", (requirement["parent_requirement_id"],),
                    )
                    self.db.add_event(
                        task_id, "system", "requirement_graph_children_settled",
                        "child Requirement converged; parent Node is ready to resume",
                        {"parent_node_id": parent["node_id"],
                         "child_requirement_id": requirement["requirement_id"]},
                    )
                    parent["status"] = "ready"
                changed += 1
            elif "failed" in statuses:
                conn.execute(
                    "UPDATE requirements SET status='failed' WHERE requirement_id=?",
                    (requirement["requirement_id"],),
                )
                if requirement["parent_node_id"]:
                    conn.execute(
                        "UPDATE nodes SET status='failed' WHERE node_id=? AND status='waiting_children'",
                        (requirement["parent_node_id"],),
                    )
                changed += 1
            elif "blocked" in statuses or "in_review" in statuses:
                conn.execute(
                    "UPDATE requirements SET status='needs_review' WHERE requirement_id=?",
                    (requirement["requirement_id"],),
                )
            elif "waiting_children" in statuses:
                conn.execute(
                    "UPDATE requirements SET status='waiting_children' WHERE requirement_id=?",
                    (requirement["requirement_id"],),
                )
            elif "running" in statuses:
                conn.execute(
                    "UPDATE requirements SET status='running' WHERE requirement_id=?",
                    (requirement["requirement_id"],),
                )

        # A failed predecessor blocks its transitive successors. Iterate until
        # no more nodes can be classified so a stranded graph cannot look live.
        while True:
            newly_blocked = []
            fresh_nodes = self._graph_nodes(conn, task_id)
            fresh_by_id = {node["node_id"]: node for node in fresh_nodes}
            for node in fresh_nodes:
                if node["status"] != "pending":
                    continue
                if any(fresh_by_id[dep]["status"] in {"failed", "cancelled", "blocked"}
                       for dep in node["depends_on"]):
                    newly_blocked.append(node["node_id"])
            if not newly_blocked:
                break
            marks = ",".join("?" for _ in newly_blocked)
            conn.execute(
                f"UPDATE nodes SET status='blocked' WHERE node_id IN ({marks})", newly_blocked,
            )
            changed += len(newly_blocked)

        unlocked = 0
        for node in self._graph_nodes(conn, task_id):
            if node["status"] != "pending":
                continue
            req = conn.execute(
                "SELECT status FROM requirements WHERE requirement_id=?", (node["requirement_id"],)
            ).fetchone()
            if req is None or req["status"] not in {"sealed", "running", "waiting_children"}:
                continue
            if any(by_id[dep]["status"] not in {"succeeded", "skipped"} for dep in node["depends_on"]):
                continue
            latest = conn.execute(
                "SELECT outcome FROM attempt_history WHERE node_id=? ORDER BY ordinal DESC LIMIT 1",
                (node["node_id"],),
            ).fetchone()
            target_id = node.get("on_reject")
            if (latest and latest["outcome"] == "rejected" and target_id
                    and target_id not in {"needs_human", node["node_id"]}
                    and by_id[target_id]["status"] not in {"succeeded", "skipped"}):
                continue
            next_status = "in_review" if node["execution_mode"] == "interactive" else "ready"
            conn.execute("UPDATE nodes SET status=? WHERE node_id=? AND status='pending'",
                         (next_status, node["node_id"]))
            unlocked += 1

        # With no live, ready, review, or child-waiting work, pending Nodes
        # indicate an invalid rejection route or an unreachable dependency.
        for requirement in requirements:
            if requirement["status"] not in {"sealed", "running", "waiting_children"}:
                continue
            if requirement["depth"] == 1:
                parent = conn.execute(
                    "SELECT status FROM nodes WHERE node_id=?", (requirement["parent_node_id"],)
                ).fetchone()
                if parent is None or parent["status"] != "waiting_children":
                    continue
            scoped = [node for node in self._graph_nodes(conn, task_id)
                      if node["requirement_id"] == requirement["requirement_id"]]
            statuses = {node["status"] for node in scoped}
            if ("pending" in statuses and not statuses & {
                "ready", "running", "waiting_children", "in_review",
            }):
                conn.execute(
                    "UPDATE nodes SET status='blocked' WHERE requirement_id=? AND status='pending'",
                    (requirement["requirement_id"],),
                )
                conn.execute(
                    "UPDATE requirements SET status='needs_review' WHERE requirement_id=?",
                    (requirement["requirement_id"],),
                )
                deadlock = "pending Nodes have no runnable predecessor or valid rework target"
                self.db.add_event(
                    task_id, "system", "requirement_graph_deadlock",
                    f"Requirement graph scheduler stopped: {deadlock}",
                    {"requirement_id": requirement["requirement_id"], "reason": deadlock},
                )
                changed += 1
        return {"deadlock": bool(deadlock), "reason": deadlock,
                "unlocked_nodes": unlocked, "state_changes": changed}

    def _rollup_requirement_graph_locked(
        self, conn, task: dict[str, Any], root_requirement_id: str,
    ) -> dict[str, Any]:
        task = self._get(task["id"])
        root = conn.execute(
            "SELECT * FROM requirements WHERE requirement_id=?", (root_requirement_id,)
        ).fetchone()
        nodes = self._graph_nodes(conn, task["id"])
        child_requirements = conn.execute(
            "SELECT status FROM requirements WHERE task_id=? AND depth=1", (task["id"],)
        ).fetchall()
        statuses = {node["status"] for node in nodes}
        children = {row["status"] for row in child_requirements}
        if root["status"] in {"cancelled", "succeeded"} or task["status"] in {
            TaskStatus.CANCELLED.value, TaskStatus.DONE.value,
        }:
            return {"root_status": root["status"], "task_status": task["status"], "changed": False}

        if "failed" in statuses or "failed" in children:
            root_status = "failed"
            task_status = TaskStatus.FAILED.value
            needs_human = True
        elif task.get("blocking_question") and "blocked" not in statuses:
            # Graph clarification and incomplete acceptance are held for a
            # human answer. Preserve that hold even while sibling Nodes run.
            root_status = "needs_review"
            task_status = TaskStatus.IN_REVIEW.value
            needs_human = True
        elif "blocked" in statuses or "needs_review" in children:
            root_status = "needs_review"
            task_status = TaskStatus.BLOCKED.value
            needs_human = True
        elif statuses and statuses <= {"succeeded", "skipped"} and children <= {"succeeded"}:
            root_status = "awaiting_acceptance"
            task_status = TaskStatus.IN_REVIEW.value
            needs_human = True
        elif statuses & {"ready", "running", "pending"}:
            root_status = "running"
            task_status = TaskStatus.RUNNING.value
            needs_human = False
        elif "waiting_children" in statuses:
            root_status = "waiting_children"
            task_status = TaskStatus.RUNNING.value
            needs_human = False
        elif "in_review" in statuses:
            root_status = "needs_review"
            task_status = TaskStatus.IN_REVIEW.value
            needs_human = True
        else:
            root_status = "sealed"
            task_status = TaskStatus.QUEUED.value
            needs_human = False

        if root_status == "failed" or (root_status == "needs_review" and "blocked" in statuses):
            stopped_status = "cancelled" if root_status == "failed" else "blocked"
            conn.execute(
                "UPDATE attempt_history SET outcome='cancelled',finished_at=? "
                "WHERE task_id=? AND outcome='running'", (now_iso(), task["id"]),
            )
            conn.execute(
                "UPDATE nodes SET status=? WHERE task_id=? AND status IN "
                "('pending','ready','running','waiting_children')",
                (stopped_status, task["id"]),
            )
            child_status = "cancelled" if root_status == "failed" else "needs_review"
            conn.execute(
                "UPDATE requirements SET status=? WHERE task_id=? AND depth=1 "
                "AND status IN ('draft','sealed','running','waiting_children')",
                (child_status, task["id"]),
            )

        before_root = root["status"]
        before_task = task["status"]
        if before_root != root_status:
            conn.execute(
                "UPDATE requirements SET status=? WHERE requirement_id=?",
                (root_status, root_requirement_id),
            )
        fields: dict[str, Any] = {}
        if before_task != task_status:
            fields["status"] = task_status
        if task.get("needs_human") != needs_human:
            fields["needs_human"] = needs_human
        terminal = task_status in {TaskStatus.DONE.value, TaskStatus.FAILED.value}
        if terminal and not task.get("finished_at"):
            fields["finished_at"] = now_iso()
        if task_status in {TaskStatus.QUEUED.value, TaskStatus.RUNNING.value, TaskStatus.IN_REVIEW.value}:
            if task.get("finished_at"):
                fields["finished_at"] = None
        changed = before_root != root_status or bool(fields)
        updated = self.db.update_task(task["id"], **fields) if fields else task
        if changed:
            self.db.add_event(
                task["id"], "system", "requirement_graph_rolled_up",
                f"Requirement graph root {before_root} -> {root_status}; task {before_task} -> {task_status}",
                {"root_requirement_id": root_requirement_id,
                 "root_status": root_status, "task_status": task_status},
            )
            if task_status in {TaskStatus.DONE.value, TaskStatus.FAILED.value}:
                self.cleanup.mark_terminal(task["id"])
            if before_task != task_status and task_status in {
                TaskStatus.BLOCKED.value, TaskStatus.FAILED.value, TaskStatus.IN_REVIEW.value,
            }:
                trigger = "in_review" if task_status == TaskStatus.IN_REVIEW.value else task_status
                self.notifier.maybe_enqueue_for_task(self._get(task["id"]), trigger)
        rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(task["id"], conn=conn)
        if rollout_id and task_status in {TaskStatus.BLOCKED.value, TaskStatus.FAILED.value}:
            self._trip_requirement_graph_batch_locked(
                conn, rollout_id, "graph_task_failed_or_blocked", [task["id"]],
            )
        return {"root_status": root_status, "task_status": task_status, "changed": changed}

    def _trip_requirement_graph_batch_locked(
        self, conn, rollout_id: str, reason: str, task_ids: list[str],
    ) -> None:
        members = conn.execute(
            "SELECT task_id FROM requirement_graph_batch_tasks WHERE rollout_id=?",
            (rollout_id,),
        ).fetchall()
        self.db.trip_requirement_graph_batch_rollout(
            rollout_id, reason, [*task_ids, *(row["task_id"] for row in members)],
        )

    def _graph_fenced_attempt(
        self,
        conn,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str,
        *,
        now: str,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        node_row = conn.execute(
            "SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task_id, node_id)
        ).fetchone()
        attempt_row = conn.execute(
            "SELECT * FROM attempt_history WHERE task_id=? AND node_id=? AND attempt_id=?",
            (task_id, node_id, attempt_id),
        ).fetchone()
        if node_row is None or attempt_row is None:
            raise EngineError("unknown graph Node attempt", code="not_found")
        node = self._graph_node_with_dependencies(conn, node_row)
        attempt = dict(attempt_row)
        ref = json.loads(attempt.pop("session_ref_json") or "{}")
        if (attempt["outcome"] != "running" or node["status"] != "running"
                or attempt["ordinal"] != fence or ref.get("worker_id") != worker_id):
            raise EngineError("stale Requirement graph attempt fence", code="stale_attempt")
        if not attempt["lease_expires_at"] or attempt["lease_expires_at"] <= now:
            raise EngineError("Requirement graph attempt lease expired", code="stale_attempt")
        attempt["session_ref"] = ref
        requirement = conn.execute(
            "SELECT * FROM requirements WHERE requirement_id=?", (node["requirement_id"],)
        ).fetchone()
        return node, attempt, dict(requirement)

    @staticmethod
    def _graph_attempt_identity_matches(
        candidate: dict[str, Any] | None, attempt: dict[str, Any],
    ) -> bool:
        if candidate is None:
            return False
        session_ref = attempt.get("session_ref") or {}
        return (
            candidate["agent"]["id"] == attempt.get("owner_id")
            and candidate["agent"]["id"] == session_ref.get("agent_id")
            and candidate["instance"]["id"] == session_ref.get("agent_instance_id")
            and candidate["executor"] == attempt.get("executor")
        )

    @staticmethod
    def _graph_live_delegation_ceiling(
        node: dict[str, Any], attempt: dict[str, Any], identity: dict[str, Any],
    ) -> set[str]:
        """Intersect the frozen attempt ceiling with the parent's current authorization."""
        return (
            set(node.get("session_permissions_max") or [])
            & set(json.loads(attempt.get("permissions_snapshot_json") or "[]"))
            & set(identity.get("permissions_snapshot") or [])
        ) - RELEASE_PERMISSIONS

    @staticmethod
    def _require_live_child_permission_ceiling(
        child_nodes: list[dict[str, Any]],
        inherited_ceiling: set[str],
        *,
        child_requirement_ceiling: list[str] | None = None,
    ) -> None:
        if child_requirement_ceiling is not None and not set(child_requirement_ceiling) <= inherited_ceiling:
            raise EngineError(
                "child Requirement ceiling exceeds the parent's current authorization",
                code="forbidden",
            )
        for child in child_nodes:
            if not set(child.get("session_permissions_max") or []) <= inherited_ceiling:
                raise EngineError(
                    f"child Node {child.get('node_key')} permissions exceed the parent's current authorization",
                    code="forbidden",
                )

    @staticmethod
    def _require_self_contained_child_briefs(nodes: list[Any]) -> None:
        reference_only = re.compile(
            r"(?:see (?:above|parent|task T-\d+)|as above|same as (?:above|parent)|"
            r"T-\d+|同上|见上文|见父(?:节点|任务)|参见 ?T-\d+|TBD|TODO)[.。]?", re.IGNORECASE,
        )
        if any(
            not instruction.strip() or not acceptance.strip()
            or reference_only.fullmatch(instruction.strip())
            or reference_only.fullmatch(acceptance.strip())
            for instruction, acceptance in (
                (node.instruction, node.acceptance) for node in nodes
            )
        ):
            raise EngineError(
                "each child Node needs a self-contained instruction and acceptance",
                code="invalid_graph",
            )

    @staticmethod
    def _latest_graph_node_rework_feedback_locked(
        conn, task_id: str, node_id: str,
    ) -> dict[str, Any] | None:
        event = conn.execute(
            "SELECT id,event_type,content,payload_json,created_at FROM task_events "
            "WHERE task_id=? AND ("
            "(event_type='requirement_graph_node_reopened' "
            "AND json_extract(payload_json,'$.node_id')=?) OR "
                "(event_type IN ('requirement_graph_node_rejected','requirement_graph_approval_rejected',"
                "'requirement_graph_approval_delegated_rejected') "
            "AND json_extract(payload_json,'$.on_reject')=?)) "
            "ORDER BY id DESC LIMIT 1",
            (task_id, node_id, node_id),
        ).fetchone()
        if event is None:
            return None
        payload = json.loads(event["payload_json"] or "{}")
        if event["event_type"] != "requirement_graph_node_reopened":
            snapshot_fields_present = any(
                key in payload for key in (
                    "rework_target_node_id", "rework_target_attempt_id",
                    "rework_target_fence", "rework_target_outcome",
                )
            )
            previous_attempt = None
            resolution_reason = None
            rework_trigger_status = "unknown"
            if snapshot_fields_present:
                target_node_matches = payload.get("rework_target_node_id", node_id) == node_id
                previous_attempt_id = payload.get("rework_target_attempt_id")
                if target_node_matches and previous_attempt_id:
                    previous_attempt = conn.execute(
                        "SELECT attempt_id,ordinal,outcome,created_at,finished_at FROM attempt_history "
                        "WHERE task_id=? AND node_id=? AND attempt_id=?",
                        (task_id, node_id, previous_attempt_id),
                    ).fetchone()
                    if previous_attempt is None or previous_attempt["created_at"] > event["created_at"]:
                        previous_attempt = None
                        resolution_reason = "snapshotted_target_attempt_not_found"
                    elif (previous_attempt["outcome"] == "running"
                          or not previous_attempt["finished_at"]
                          or previous_attempt["finished_at"] > event["created_at"]):
                        previous_attempt = None
                        resolution_reason = "snapshotted_target_attempt_not_settled_at_rejection"
                    elif (("rework_target_fence" in payload
                              and payload.get("rework_target_fence") != previous_attempt["ordinal"])
                          or ("rework_target_outcome" in payload
                              and payload.get("rework_target_outcome") != previous_attempt["outcome"])):
                        previous_attempt = None
                        resolution_reason = "snapshotted_target_attempt_metadata_mismatch"
                    else:
                        rework_trigger_status = "verified_triggered"
                else:
                    resolution_reason = (
                        "snapshotted_target_node_mismatch" if not target_node_matches
                        else "no_target_attempt_at_rejection"
                    )
            elif payload.get("node_id") == node_id:
                # Legacy self-rejections identify the rejected Node attempt in
                # node_id/attempt_id. on_reject always names the destination,
                # so it cannot distinguish self from cross-Node rejection.
                previous_attempt_id = payload.get("attempt_id")
                if previous_attempt_id:
                    previous_attempt = conn.execute(
                        "SELECT attempt_id,ordinal,outcome,created_at,finished_at FROM attempt_history "
                        "WHERE task_id=? AND node_id=? AND attempt_id=?",
                        (task_id, node_id, previous_attempt_id),
                    ).fetchone()
                    if previous_attempt is None or previous_attempt["created_at"] > event["created_at"]:
                        previous_attempt = None
                        resolution_reason = "self_rejected_attempt_not_found"
                    elif (previous_attempt["outcome"] == "running"
                          or not previous_attempt["finished_at"]
                          or previous_attempt["finished_at"] > event["created_at"]):
                        previous_attempt = None
                        resolution_reason = "self_rejected_attempt_not_settled_at_rejection"
                    else:
                        rework_trigger_status = (
                            "not_triggered"
                            if (payload.get("rejection_round") is not None
                                and payload.get("max_reject_rounds") is not None
                                and payload["rejection_round"] > payload["max_reject_rounds"])
                            else "verified_triggered"
                        )
                else:
                    resolution_reason = "self_rejected_attempt_missing"
            else:
                # Pre-snapshot cross-Node events carry the reviewer attempt in
                # attempt_id. Recover the latest settled target attempt that
                # existed before the rejection, never the reviewer attempt.
                prior_attempts = conn.execute(
                    "SELECT attempt_id,ordinal,outcome,created_at,finished_at FROM attempt_history "
                    "WHERE task_id=? AND node_id=? AND created_at<=? "
                    "ORDER BY created_at DESC,ordinal DESC",
                    (task_id, node_id, event["created_at"]),
                ).fetchall()
                if not prior_attempts:
                    resolution_reason = "no_target_attempt_before_rejection"
                elif (prior_attempts[0]["outcome"] == "running"
                      or not prior_attempts[0]["finished_at"]
                      or prior_attempts[0]["finished_at"] > event["created_at"]):
                    # A target that was still running when the old rejection
                    # was written has no settled delivery we can safely reuse.
                    # Do not fall back to an older attempt: the latest target
                    # version at rejection time is the one whose state matters.
                    previous_attempt = None
                    resolution_reason = "target_attempt_was_not_settled_at_rejection"
                elif sum(
                    attempt["created_at"] == prior_attempts[0]["created_at"]
                    for attempt in prior_attempts
                ) > 1:
                    # Pre-upgrade rows have no frozen target attempt id. Two
                    # candidates with the same timestamp cannot be ordered
                    # from the historical event, so fail closed instead of
                    # attaching one arbitrarily.
                    previous_attempt = None
                    resolution_reason = "ambiguous_target_attempt_at_rejection"
                else:
                    previous_attempt = prior_attempts[0]
                    if (payload.get("rejection_round") is not None
                            and payload.get("max_reject_rounds") is not None
                            and payload["rejection_round"] > payload["max_reject_rounds"]):
                        rework_trigger_status = "not_triggered"

            if snapshot_fields_present and not previous_attempt:
                if resolution_reason == "no_target_attempt_at_rejection":
                    rework_trigger_status = "not_triggered"
            elif resolution_reason in {
                "no_target_attempt_before_rejection", "self_rejected_attempt_missing",
                "self_rejected_attempt_not_found", "self_rejected_attempt_not_settled_at_rejection",
                "target_attempt_was_not_settled_at_rejection",
            }:
                rework_trigger_status = "not_triggered"

            previous_attempt_id = previous_attempt["attempt_id"] if previous_attempt else None
            previous_fence = previous_attempt["ordinal"] if previous_attempt else None
            previous_outcome = previous_attempt["outcome"] if previous_attempt else None
            previous_status = payload.get("rework_target_previous_status")
            rejected_artifacts = []
            if previous_attempt_id:
                rejected_artifacts = TaskEngine._graph_attempt_artifact_refs_locked(
                    conn, task_id, node_id, previous_attempt_id,
                    created_at_or_before=None if snapshot_fields_present else event["created_at"],
                )
                if snapshot_fields_present and "rejected_artifacts" in payload:
                    frozen_refs = payload.get("rejected_artifacts")
                    if not isinstance(frozen_refs, list) or any(
                        not isinstance(ref, dict)
                        or ref.get("node_id") != node_id
                        or ref.get("attempt_id") != previous_attempt_id
                        or not ref.get("id")
                        or not ref.get("sha256")
                        for ref in frozen_refs
                    ):
                        previous_attempt = None
                        previous_attempt_id = None
                        previous_fence = None
                        previous_outcome = None
                        rejected_artifacts = []
                        resolution_reason = "snapshotted_artifact_reference_unverifiable"
                    else:
                        stored_by_id = {ref["id"]: ref for ref in rejected_artifacts}
                        frozen_ids = [ref["id"] for ref in frozen_refs]
                        verified_refs = [
                            stored_by_id.get(ref["id"])
                            for ref in frozen_refs
                        ]
                        if (
                            len(frozen_ids) != len(set(frozen_ids))
                            or set(frozen_ids) != set(stored_by_id)
                            or any(
                                stored is None or stored["sha256"] != ref["sha256"]
                                for stored, ref in zip(verified_refs, frozen_refs)
                            )
                        ):
                            previous_attempt = None
                            previous_attempt_id = None
                            previous_fence = None
                            previous_outcome = None
                            rejected_artifacts = []
                            resolution_reason = "snapshotted_artifact_reference_unverifiable"
                        else:
                            rejected_artifacts = verified_refs
            if not previous_status:
                previous_status = "succeeded" if previous_outcome == "completed" else "in_review"
            return {
                "source": "on_reject",
                "reason": event["content"] or "",
                "previous_status": previous_status,
                "previous_attempt_id": previous_attempt_id,
                "previous_fence": previous_fence,
                "previous_outcome": previous_outcome,
                "previous_attempt_resolution": (
                    "verified" if previous_attempt_id else
                    "missing" if resolution_reason in {
                        "no_target_attempt_before_rejection", "no_target_attempt_at_rejection",
                        "self_rejected_attempt_missing",
                    } else "blocked"
                ),
                "previous_attempt_missing_reason": resolution_reason if not previous_attempt_id else None,
                "rework_trigger_status": rework_trigger_status,
                "previous_reason": None,
                "verdict": payload.get("verdict"),
                "review_node_id": payload.get("node_id"),
                "review_attempt_id": payload.get("attempt_id"),
                "rejection_round": payload.get("rejection_round"),
                "max_reject_rounds": payload.get("max_reject_rounds"),
                "rejected_artifacts": rejected_artifacts,
            }

        previous_attempt_id = payload.get("previous_attempt_id")
        previous_reason = None
        previous_attempt = None
        if previous_attempt_id:
            previous_attempt = conn.execute(
                "SELECT attempt_id,ordinal,outcome,created_at FROM attempt_history "
                "WHERE task_id=? AND node_id=? AND attempt_id=?",
                (task_id, node_id, previous_attempt_id),
            ).fetchone()
            if previous_attempt is not None:
                reason_event = conn.execute(
                    "SELECT payload_json FROM task_events "
                    "WHERE task_id=? AND event_type='requirement_graph_node_incomplete' "
                    "AND json_extract(payload_json,'$.node_id')=? "
                    "AND json_extract(payload_json,'$.attempt_id')=? ORDER BY id DESC LIMIT 1",
                    (task_id, node_id, previous_attempt_id),
                ).fetchone()
                if reason_event is not None:
                    previous_reason = json.loads(reason_event["payload_json"] or "{}").get("reason")
        previous_attempt_id = previous_attempt["attempt_id"] if previous_attempt else None
        previous_fence = previous_attempt["ordinal"] if previous_attempt else None
        previous_outcome = previous_attempt["outcome"] if previous_attempt else None
        rejected_artifacts = TaskEngine._graph_attempt_artifact_refs_locked(
            conn, task_id, node_id, previous_attempt_id,
        )
        return {
            "source": payload.get("source") or "manual_override",
            "reason": event["content"] or payload.get("reason") or "",
            "previous_status": payload.get("previous_status"),
            "previous_attempt_id": previous_attempt_id,
            "previous_fence": previous_fence,
            "previous_outcome": previous_outcome,
            "previous_reason": previous_reason,
            "previous_attempt_resolution": "verified" if previous_attempt else "missing",
            "rejection_round": payload.get("rejection_round"),
            "max_reject_rounds": payload.get("max_reject_rounds"),
            "rejected_artifacts": rejected_artifacts,
            "reset_reviews": payload.get("reset_reviews") or [],
        }

    @staticmethod
    def _graph_attempt_artifact_refs_locked(
        conn, task_id: str, node_id: str, attempt_id: str | None,
        *, created_at_or_before: str | None = None,
    ) -> list[dict[str, Any]]:
        if not attempt_id:
            return []
        time_filter = " AND created_at<=?" if created_at_or_before is not None else ""
        arguments: tuple[Any, ...] = (task_id, node_id, attempt_id)
        if created_at_or_before is not None:
            arguments = (*arguments, created_at_or_before)
        rows = conn.execute(
            "SELECT artifact_id,name,sha256,node_id,attempt_id FROM artifacts "
            "WHERE task_id=? AND node_id=? AND attempt_id=? AND legacy=0" + time_filter + " "
            "ORDER BY created_at,artifact_id",
            arguments,
        ).fetchall()
        return [
            {"id": row["artifact_id"], "sha256": row["sha256"], "name": row["name"],
             "node_id": row["node_id"], "attempt_id": row["attempt_id"]}
            for row in rows
        ]

    def _graph_child_requirement_snapshot_locked(
        self, conn, task: dict[str, Any], parent_node: dict[str, Any],
    ) -> dict[str, Any] | None:
        """Freeze the settled child results and owned artifacts for a resumed parent."""
        child = conn.execute(
            "SELECT requirement_id,manifest_sha256,status,manifest_json FROM requirements "
            "WHERE task_id=? AND depth=1 AND parent_node_id=?",
            (task["id"], parent_node["node_id"]),
        ).fetchone()
        if child is None or child["status"] != "succeeded":
            return None
        manifest = json.loads(child["manifest_json"])
        children: list[dict[str, Any]] = []
        for node in self._graph_nodes(conn, task["id"], child["requirement_id"]):
            attempt = conn.execute(
                "SELECT attempt_id,ordinal,outcome,verdict,session_ref_json FROM attempt_history "
                "WHERE task_id=? AND node_id=? ORDER BY ordinal DESC LIMIT 1",
                (task["id"], node["node_id"]),
            ).fetchone()
            summary = ""
            code_delivery = None
            artifacts: list[dict[str, Any]] = []
            if attempt is not None:
                result = conn.execute(
                    "SELECT summary FROM result_summaries WHERE task_id=? AND node_id=? "
                    "AND source_attempt_id=? ORDER BY created_at DESC,summary_id DESC LIMIT 1",
                    (task["id"], node["node_id"], attempt["attempt_id"]),
                ).fetchone()
                summary = result["summary"] if result else ""
                artifacts = self._graph_attempt_artifact_refs_locked(
                    conn, task["id"], node["node_id"], attempt["attempt_id"],
                )
                if GraphNode.model_validate(node).publishes_code and node["status"] == "succeeded":
                    if attempt["outcome"] != "completed" or not conn.execute(
                        "SELECT 1 FROM deliverables WHERE task_id=? AND node_id=? "
                        "AND code_attempt_id=? AND status='satisfied'",
                        (task["id"], node["node_id"], attempt["attempt_id"]),
                    ).fetchone():
                        raise EngineError("missing registered child delivery", code="missing_code_input")
                    try:
                        ref = json.loads(attempt["session_ref_json"] or "{}")
                        code_delivery = GraphCodeDelivery.from_attempt(
                            task["id"], task.get("repo"), node["node_id"],
                            attempt["attempt_id"], attempt["ordinal"], ref,
                        ).model_dump(mode="json")
                    except (TypeError, ValueError) as exc:
                        raise EngineError(
                            f"child writer {node['node_key']} has no verified code delivery",
                            code="missing_code_input",
                        ) from exc
            children.append({
                "node_id": node["node_id"],
                "node_key": node["node_key"],
                "status": node["status"],
                "attempt_id": attempt["attempt_id"] if attempt else None,
                "attempt_outcome": attempt["outcome"] if attempt else None,
                "verdict": attempt["verdict"] if attempt else None,
                "summary": summary,
                "artifacts": artifacts,
                "code_delivery": code_delivery,
            })
        return {
            "requirement_id": child["requirement_id"],
            "parent_inputs": manifest.get("parent_inputs", []),
            "parent_base": manifest.get("parent_base", []),
            "manifest_sha256": child["manifest_sha256"],
            "status": child["status"],
            "nodes": children,
        }

    @staticmethod
    def _graph_rework_target_snapshot_locked(
        conn, task_id: str, target_node_id: str, review_node_id: str,
        review_attempt_id: str, previous_status: str,
    ) -> dict[str, Any]:
        target_attempt = None
        if target_node_id == review_node_id:
            target_attempt = conn.execute(
                "SELECT attempt_id,ordinal,outcome FROM attempt_history WHERE task_id=? AND node_id=? "
                "AND attempt_id=?", (task_id, target_node_id, review_attempt_id),
            ).fetchone()
        else:
            target_attempt = conn.execute(
                "SELECT attempt_id,ordinal,outcome FROM attempt_history WHERE task_id=? AND node_id=? "
                "ORDER BY ordinal DESC LIMIT 1", (task_id, target_node_id),
            ).fetchone()
        attempt_id = target_attempt["attempt_id"] if target_attempt is not None else None
        return {
            "rework_target_node_id": target_node_id,
            "rework_target_previous_status": previous_status,
            "rework_target_attempt_id": attempt_id,
            "rework_target_fence": target_attempt["ordinal"] if target_attempt is not None else None,
            "rework_target_outcome": target_attempt["outcome"] if target_attempt is not None else None,
            "rejected_artifacts": TaskEngine._graph_attempt_artifact_refs_locked(
                conn, task_id, target_node_id, attempt_id,
            ),
        }

    def _resolve_graph_deliveries_locked(
        self, conn, task: dict[str, Any], node: dict[str, Any],
    ) -> list[dict[str, Any]]:
        """Freeze the current, successful writer attempts, never a task's mutable refs."""
        source = node["code_input"]
        if source == "none" and node["kind"] != "approval":
            return []
        upstream = self._resolve_graph_sibling_deliveries_locked(conn, task, node)
        child = self._graph_child_requirement_snapshot_locked(conn, task, node)
        if child:
            if child["parent_inputs"] != upstream:
                raise EngineError("parent inputs changed since expansion", code="stale_code_input")
            deliveries = [item["code_delivery"] for item in child["nodes"] if item["code_delivery"]]
            return deliveries or child["parent_base"] or upstream
        if upstream:
            return upstream
        # A child with no sibling producer inherits the yielding parent's
        # checkpoint. Never fall back to a moving task base when one was frozen.
        row = conn.execute(
            "SELECT manifest_json FROM requirements WHERE requirement_id=? AND depth=1",
            (node["requirement_id"],),
        ).fetchone()
        return json.loads(row["manifest_json"]).get("parent_base", []) if row else []

    def _resolve_graph_sibling_deliveries_locked(
        self, conn, task: dict[str, Any], node: dict[str, Any],
    ) -> list[dict[str, Any]]:
        source = node["code_input"]
        requires_delivery = source == "inherit" or isinstance(source, dict)
        if not task.get("repo"):
            if requires_delivery or source == "task_base" or node["workspace_policy"] == "isolated_checkout":
                raise EngineError("code input requires a repository", code="missing_code_input")
            return []
        if not node["depends_on"]:
            if requires_delivery:
                raise EngineError("no upstream code producer", code="missing_code_input")
            return []

        siblings = {
            item["node_id"]: GraphNode.model_validate(item)
            for item in self._graph_nodes(conn, task["id"], node["requirement_id"])
        }
        ancestors = siblings[node["node_id"]].code_ancestors(siblings)
        if source == "task_base":
            writers = sorted(item.node_key for item in ancestors if item.publishes_code)
            if writers:
                raise EngineError(
                    f"Node {node['node_key']} task_base cannot replace an upstream code delivery "
                    f"from writer(s): {', '.join(writers)}", code="invalid_code_input",
                )
        deliveries: list[dict[str, Any]] = []
        consumed: list[dict[str, Any]] = []
        producers = set()
        for ancestor in ancestors:
            if ancestor.status == "skipped" and not ancestor.publishes_code:
                continue
            attempt = conn.execute(
                "SELECT attempt_id,ordinal,outcome,verdict,session_ref_json FROM attempt_history "
                "WHERE task_id=? AND requirement_id=? AND node_id=? ORDER BY ordinal DESC LIMIT 1",
                (task["id"], node["requirement_id"], ancestor.node_id),
            ).fetchone()
            if (ancestor.status != "succeeded" or not attempt or attempt["outcome"] != "completed"
                    or (ancestor.kind == "approval" and attempt["verdict"] != "approved")):
                raise EngineError(f"no current successful attempt for {ancestor.node_key}",
                                  code="missing_code_input")
            if ancestor.publishes_code and ancestor.require_code_delivery and not conn.execute(
                "SELECT 1 FROM deliverables WHERE task_id=? AND node_id=? "
                "AND code_attempt_id=? AND status='satisfied'",
                (task["id"], ancestor.node_id, attempt["attempt_id"]),
            ).fetchone():
                raise EngineError(f"no registered delivery for {ancestor.node_key}",
                                  code="missing_code_input")
            try:
                ref = json.loads(attempt["session_ref_json"])
                if not isinstance(ref, dict):
                    raise ValueError
                if not ancestor.publishes_code:
                    # A test or human decision may bind a commit, never replace it
                    # with an adapter-provided SHA. Pre-upgrade rows have no snapshot.
                    prior = ref.get("upstream_artifacts", [])
                    if not isinstance(prior, list):
                        raise ValueError
                    # A guarded no-code repair can retire an old no-op branch.
                    # Keep real code snapshots (and unknown references) fenced.
                    consumed.extend(item for item in prior if not (
                        isinstance(item, dict) and item.get("node_id") in siblings
                        and siblings[item["node_id"]].code_output == "none"
                    ))
                    continue
                delivery = GraphCodeDelivery.from_attempt(
                    task["id"], task["repo"], ancestor.node_id,
                    attempt["attempt_id"], attempt["ordinal"], ref,
                )
            except (TypeError, ValueError) as exc:
                raise EngineError(
                    f"missing or invalid published branch or delivery SHA for {ancestor.node_key} "
                    f"(attempt {attempt['attempt_id']})", code="missing_code_input",
                ) from exc
            producers.add(ancestor.node_key)
            deliveries.append(delivery.model_dump())

        if (requires_delivery and not deliveries
                or isinstance(source, dict) and source["from_node"] not in producers):
            raise EngineError("required upstream code delivery is missing", code="missing_code_input")
        if len({item["commit_sha"] for item in deliveries}) > 1:
            raise EngineError("upstream writers delivered different commits, integrate them first",
                              code="ambiguous_code_input")
        if consumed and not deliveries:
            row = conn.execute(
                "SELECT manifest_json FROM requirements WHERE requirement_id=? AND depth=1",
                (node["requirement_id"],),
            ).fetchone()
            if row:
                deliveries = json.loads(row["manifest_json"]).get("parent_base", [])
        if any(item not in deliveries for item in consumed):
            raise EngineError("upstream review or approval refers to a superseded delivery",
                              code="stale_code_input")
        return sorted(deliveries, key=lambda item: item["node_id"])

    def _block_graph_code_input_locked(self, conn, node: dict[str, Any], error: EngineError) -> None:
        question = f"Node {node['node_key']} cannot use its code input. {error}"
        conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?", (node["node_id"],))
        self.db.update_task(node["task_id"], blocking_question=question, needs_human=True)
        self.db.add_event(
            node["task_id"], "system", "requirement_graph_code_input_blocked", question,
            {"node_id": node["node_id"], "reason": error.code, "code_input": node["code_input"]},
        )

    @staticmethod
    def _graph_current_delivery(
        upstream_artifacts: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        """Name the one repository checkout selected by a set of upstream deliveries."""
        if not upstream_artifacts:
            return None
        first = upstream_artifacts[0]
        return {
            "repo": first["repo"],
            "commit_sha": first["commit_sha"],
            "source_attempts": [
                {
                    "node_id": delivery["node_id"],
                    "attempt_id": delivery["attempt_id"],
                    "fence": delivery["fence"],
                }
                for delivery in upstream_artifacts
            ],
        }

    @staticmethod
    def _graph_node_input_digest(
        manifest_sha256: str,
        node: dict[str, Any],
        rework_feedback: dict[str, Any] | None = None,
        upstream_artifacts: list[dict[str, Any]] | None = None,
        upstream_approval_conditions: list[dict[str, Any]] | None = None,
        approval_context_digest: str | None = None,
        current_delivery: dict[str, Any] | None = None,
        child_requirement: dict[str, Any] | None = None,
    ) -> str:
        contract = {
            key: node.get(key)
            for key in (
                "node_id", "node_key", "instruction", "acceptance", "kind",
                "execution_mode", "depends_on", "can_expand", "permission_mode",
                "workspace_policy", "code_input",
                "required_permissions", "required_capabilities", "session_permissions_max",
                "require_code_delivery", "require_verdict", "required_gate", "on_reject",
                "max_reject_rounds", "legacy_stage_config",
            )
        }
        if node.get("split_retry_policy"):
            contract["split_retry_policy"] = True
        if node.get("code_output", "auto") != "auto":
            contract["code_output"] = node["code_output"]
        digest_material = {
            "manifest_sha256": manifest_sha256,
            "node_contract": contract,
        }
        if rework_feedback is not None:
            digest_material["orchestrator_rework"] = rework_feedback
        if upstream_artifacts:
            digest_material["upstream_artifacts"] = upstream_artifacts
        if current_delivery is not None:
            digest_material["current_delivery"] = current_delivery
        if child_requirement is not None:
            digest_material["child_requirement"] = child_requirement
        if upstream_approval_conditions:
            digest_material["upstream_approval_conditions"] = upstream_approval_conditions
        if approval_context_digest is not None:
            digest_material["approval_context_digest"] = approval_context_digest
        digest_payload = canonical_json(digest_material)
        return hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()

    def _graph_upstream_approval_conditions_locked(
        self, conn, task_id: str, node: dict[str, Any],
    ) -> list[dict[str, Any]]:
        nodes = self._graph_nodes(conn, task_id)
        by_id = {item["node_id"]: item for item in nodes}
        pending = list(node.get("depends_on") or [])
        visited: set[str] = set()
        conditions: list[dict[str, Any]] = []
        while pending:
            node_id = pending.pop()
            if node_id in visited:
                continue
            visited.add(node_id)
            upstream_node = by_id.get(node_id)
            if upstream_node is None:
                continue
            pending.extend(upstream_node.get("depends_on") or [])
            if upstream_node["kind"] != "approval":
                continue
            attempt = conn.execute(
                "SELECT history.attempt_id,history.finished_at,history.session_ref_json,"
                "result.summary FROM attempt_history AS history "
                "LEFT JOIN result_summaries AS result ON result.source_attempt_id=history.attempt_id "
                "WHERE history.task_id=? AND history.node_id=? AND history.outcome='completed' "
                "AND history.verdict='approved' ORDER BY history.ordinal DESC LIMIT 1",
                (task_id, node_id),
            ).fetchone()
            if attempt is None:
                continue
            session_ref = json.loads(attempt["session_ref_json"] or "{}")
            if session_ref.get("delegated") is not True:
                continue
            condition = {
                "node_id": node_id,
                "node_key": upstream_node["node_key"],
                "attempt_id": attempt["attempt_id"],
                "note": session_ref.get("note") or attempt["summary"] or "",
                "decided_at": attempt["finished_at"],
                "delegated": True,
            }
            for field in ("authorized_by", "authorization_at"):
                if session_ref.get(field) is not None:
                    condition[field] = session_ref[field]
            conditions.append(condition)
        return sorted(conditions, key=lambda item: (item["node_id"], item["attempt_id"]))

    def _finish_graph_attempt_locked(
        self,
        conn,
        task_id: str,
        node: dict[str, Any],
        attempt: dict[str, Any],
        *,
        outcome: str,
        summary: str,
        verdict: str | None,
        finished_at: str,
        session_ref_json: str | None = None,
    ) -> None:
        if session_ref_json is None:
            cursor = conn.execute(
                "UPDATE attempt_history SET outcome=?,finished_at=?,verdict=? "
                "WHERE attempt_id=? AND outcome='running'",
                (outcome, finished_at, verdict, attempt["attempt_id"]),
            )
        else:
            # Persist adapter references in the same running-to-finished write.
            # The append-only trigger intentionally rejects separate updates to
            # an active AttemptHistory row.
            cursor = conn.execute(
                "UPDATE attempt_history SET outcome=?,finished_at=?,verdict=?,session_ref_json=? "
                "WHERE attempt_id=? AND outcome='running'",
                (outcome, finished_at, verdict, session_ref_json, attempt["attempt_id"]),
            )
        if cursor.rowcount != 1:
            raise EngineError("Requirement graph attempt was already settled", code="stale_attempt")
        requirement = conn.execute(
            "SELECT manifest_sha256 FROM requirements WHERE requirement_id=?",
            (node["requirement_id"],),
        ).fetchone()
        input_digest = attempt.get("input_digest") or self._graph_node_input_digest(
            requirement["manifest_sha256"], node,
        )
        conn.execute(
            "INSERT INTO result_summaries(summary_id,task_id,requirement_id,node_id,source_attempt_id,"
            "input_version,outcome,verdict,summary,created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (uuid4().hex, task_id, node["requirement_id"], node["node_id"],
             attempt["attempt_id"], input_digest, outcome, verdict, summary, finished_at),
        )

    def _revoke_graph_attempt_locked(
        self, conn, task_id: str, root_requirement_id: str,
        node: dict[str, Any], attempt: dict[str, Any], *, now: str,
    ) -> None:
        conn.execute(
            "UPDATE attempt_history SET outcome='revoked',finished_at=? "
            "WHERE attempt_id=? AND outcome='running'", (now, attempt["attempt_id"]),
        )
        conn.execute(
            "UPDATE nodes SET status='pending' WHERE node_id=? AND status='running'",
            (node["node_id"],),
        )
        self.db.add_event(
            task_id, "system", "requirement_graph_attempt_revoked",
            "active graph attempt lost its required authorization",
            {"node_id": node["node_id"], "attempt_id": attempt["attempt_id"],
             "worker_id": attempt["session_ref"].get("worker_id")},
        )
        self._refresh_requirement_graph_locked(conn, task_id, root_requirement_id)
        task = self._get(task_id)
        self._rollup_requirement_graph_locked(conn, task, root_requirement_id)

    def _graph_candidate_for_worker_locked(
        self, conn, task: dict[str, Any], node: dict[str, Any], worker_id: str,
        executor: str | None, *, now: str, allow_push_node: bool = False,
    ) -> dict[str, Any] | None:
        workers = self.db.list_workers(self.settings.lease_seconds, as_of=now)
        registry = self.db.agent_registry.snapshot() if self.settings.agent_registry_enabled else {
            "agents": [], "instances": [], "grants": [],
        }
        configured = self._graph_node_routing(task, node)["executor"]
        if executor is not None and configured not in {None, "auto", executor}:
            return None
        executor_names = [executor] if executor else (
            ["codex", "antigravity"] if configured in {None, "auto"} else [configured]
        )
        for name in executor_names:
            candidate = self._graph_identity_candidate(
                task, node, worker_id, name, now=now, workers=workers, registry=registry,
                allow_push_node=allow_push_node,
            )
            if candidate and self._graph_capacity_available(conn, candidate, now=now):
                return candidate
        return None

    def claim_requirement_graph_node(
        self,
        task_id: str,
        node_id: str,
        worker_id: str,
        *,
        executor: str | None = None,
        allow_push_node: bool = False,
    ) -> dict[str, Any]:
        """Claim one ready graph Node with a 90-second lease and monotonic fence."""
        denied: str | None = None
        denied_code: str | None = None
        claim: dict[str, Any] | None = None
        at = now_dt()
        now = iso(at)
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            rollout_mode = ""
            root_manifest_row = conn.execute(
                "SELECT manifest_json FROM requirements WHERE requirement_id=?",
                (runtime["root_requirement_id"],),
            ).fetchone()
            if root_manifest_row and json.loads(root_manifest_row["manifest_json"]).get(
                "source"
            ) == "legacy_task_plan":
                rollout_mode = self._require_requirement_graph_claim_mode(task, conn, worker_id)
                if rollout_mode == "batch":
                    rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                        task_id, conn=conn,
                    )
                    active_rows = conn.execute(
                        "SELECT batch.task_id FROM requirement_graph_batch_tasks AS batch "
                        "JOIN tasks ON tasks.id=batch.task_id "
                        "WHERE tasks.status NOT IN ('done','failed','cancelled') "
                        "ORDER BY batch.task_id"
                    ).fetchall()
                    if len(active_rows) > BATCH_ROLLOUT_MAX_ACTIVE_TASKS:
                        affected_ids = [row["task_id"] for row in active_rows]
                        self._trip_requirement_graph_batch_locked(
                            conn, rollout_id, "concurrency_limit_exceeded", affected_ids,
                        )
                        denied = "Requirement graph batch concurrency limit exceeded"
            if denied is None and task["status"] not in {
                TaskStatus.QUEUED.value, TaskStatus.RUNNING.value,
            }:
                if rollout_mode == "batch":
                    rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                        task_id, conn=conn,
                    )
                    self._trip_requirement_graph_batch_locked(
                        conn, rollout_id, "duplicate_claim", [task_id],
                    )
                denied = f"task is {task['status']}, not queueable"
            elif denied is None:
                refreshed = self._refresh_requirement_graph_locked(
                    conn, task_id, runtime["root_requirement_id"],
                )
                task = self._get(task_id)
                self._rollup_requirement_graph_locked(conn, task, runtime["root_requirement_id"])
                if refreshed["deadlock"]:
                    denied = refreshed["reason"] or "Requirement graph is deadlocked"
            row = conn.execute(
                "SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task_id, node_id)
            ).fetchone()
            if denied is None and row is None:
                denied = f"Node {node_id} not found"
            if denied is None:
                node = self._graph_node_with_dependencies(conn, row)
                self._preflight_dispatch(task, [GraphNode.model_validate(node)], dispatch=True)
                if executor == "cue":
                    routing = self._graph_node_routing(task, node)
                    if routing["executor"] in {None, "auto"}:
                        self._require_cue_controls(node["node_key"], self._node_cue_missing(task, node, routing))
                ready_ids = {item["node_id"] for item in self._graph_ready_nodes_locked(
                    conn, task_id, runtime["root_requirement_id"],
                )}
                if node_id not in ready_ids:
                    if rollout_mode == "batch" and node["status"] in {
                        "running", "succeeded", "failed", "in_review", "cancelled",
                    }:
                        rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                            task_id, conn=conn,
                        )
                        self._trip_requirement_graph_batch_locked(
                            conn, rollout_id, "duplicate_claim", [task_id],
                        )
                    denied = "Node is not ready because its Requirement or dependencies are unsettled"
                else:
                    if node["permission_mode"] == "workspace-write" and task.get("repo"):
                        # The v2 contract serializes writers for a repository and
                        # target branch, including writers claimed by other tasks.
                        writer = conn.execute(
                            "SELECT active.task_id,active.node_id FROM attempt_history AS active "
                            "JOIN nodes AS active_node ON active_node.node_id=active.node_id "
                            "JOIN tasks AS active_task ON active_task.id=active.task_id "
                            "WHERE active_task.repo=? "
                            "AND COALESCE(NULLIF(active_task.integration_branch,''), "
                            "NULLIF(active_task.pr_base,''), NULLIF(active_task.base_branch,''),'main')=? "
                            "AND active.outcome='running' "
                            "AND active.lease_expires_at>? "
                            "AND active_node.permission_mode='workspace-write' "
                            "LIMIT 1",
                            (task["repo"], task.get("integration_branch") or task.get("pr_base")
                             or task.get("base_branch") or "main", now),
                        ).fetchone()
                        if writer is not None:
                            denied = (
                                f"repo_write_locked by task {writer['task_id']} "
                                f"Node {writer['node_id']}"
                            )
                    if denied is None:
                        candidate = self._graph_candidate_for_worker_locked(
                            conn, task, node, worker_id, executor, now=now,
                            allow_push_node=allow_push_node,
                        )
                        if candidate is None:
                            denied = "worker is not an authorized, available candidate for this Node"
            if denied is None:
                try:
                    upstream = self._resolve_graph_deliveries_locked(conn, task, node)
                    child_requirement = self._graph_child_requirement_snapshot_locked(
                        conn, task, node,
                    )
                except EngineError as exc:
                    self._block_graph_code_input_locked(conn, node, exc)
                    self._rollup_requirement_graph_locked(conn, task, runtime["root_requirement_id"])
                    denied, denied_code = str(exc), exc.code
            if denied is None:
                node_input = {
                    field: node.get(field) or ""
                    for field in ("instruction", "acceptance")
                }
                claim_node = {**node, **node_input}
                current_delivery = self._graph_current_delivery(upstream)
                prior = conn.execute(
                    "SELECT attempt_id,ordinal FROM attempt_history WHERE node_id=? "
                    "ORDER BY ordinal DESC LIMIT 1", (node_id,),
                ).fetchone()
                ordinal = (prior["ordinal"] if prior else 0) + 1
                attempt_id = uuid4().hex
                deadline = iso(at + timedelta(seconds=90))
                requirement = conn.execute(
                    "SELECT manifest_sha256 FROM requirements WHERE requirement_id=?",
                    (node["requirement_id"],),
                ).fetchone()
                rework_feedback = self._latest_graph_node_rework_feedback_locked(
                    conn, task_id, node_id,
                )
                approval_conditions = self._graph_upstream_approval_conditions_locked(
                    conn, task_id, node,
                )
                input_digest = self._graph_node_input_digest(
                    requirement["manifest_sha256"], claim_node, rework_feedback, upstream,
                    approval_conditions, current_delivery=current_delivery,
                    child_requirement=child_requirement,
                )
                session_ref = {
                    "worker_id": worker_id,
                    "agent_id": candidate["agent"]["id"],
                    "agent_instance_id": candidate["instance"]["id"],
                    "executor": candidate["executor"],
                    "fence": ordinal,
                    "permission_mode": node["permission_mode"],
                    "model": (node.get("legacy_stage_config") or {}).get("model"),
                    "node_input": node_input,
                    "current_delivery": current_delivery,
                }
                if rework_feedback is not None:
                    # Keep the exact context paired with the digest so recovery
                    # reads cannot silently substitute a later event or artifact.
                    session_ref["rework_feedback"] = rework_feedback
                if task.get("repo"):
                    session_ref["repo"] = task["repo"]
                if node.get("code_output", "auto") != "auto":
                    session_ref["code_output"] = node["code_output"]
                if upstream:
                    session_ref["upstream_artifacts"] = upstream
                if child_requirement is not None:
                    session_ref["child_requirement"] = child_requirement
                if approval_conditions:
                    session_ref["upstream_approval_conditions"] = approval_conditions
                conn.execute(
                    "INSERT INTO attempt_history(attempt_id,task_id,requirement_id,node_id,ordinal,"
                    "owner_kind,owner_id,executor,started_at,lease_expires_at,outcome,"
                    "permissions_snapshot_json,capabilities_snapshot_json,input_digest,previous_attempt_id,"
                    "session_ref_json,created_at) VALUES (?,?,?,?,?,'agent',?,?,?,?, 'running',?,?,?,?,?,?)",
                    (attempt_id, task_id, node["requirement_id"], node_id, ordinal,
                     candidate["agent"]["id"], candidate["executor"], now, deadline,
                     canonical_json(candidate["permissions_snapshot"]),
                     canonical_json(candidate["capabilities_snapshot"]),
                     input_digest,
                     prior["attempt_id"] if prior else None,
                     canonical_json(session_ref), now),
                )
                conn.execute("UPDATE nodes SET status='running' WHERE node_id=?", (node_id,))
                conn.execute(
                    "UPDATE requirements SET status='running' WHERE requirement_id=? "
                    "AND status IN ('sealed','waiting_children')", (node["requirement_id"],),
                )
                task_fields: dict[str, Any] = {}
                if task["status"] != TaskStatus.RUNNING.value:
                    task_fields["status"] = TaskStatus.RUNNING.value
                if task.get("needs_human"):
                    task_fields["needs_human"] = False
                if task.get("finished_at"):
                    task_fields["finished_at"] = None
                if task_fields:
                    task = self.db.update_task(task_id, **task_fields)
                self.db.add_event(
                    task_id, f"worker:{worker_id}", "requirement_graph_node_claimed",
                    f"claimed Node {node_id} with a 90-second lease",
                    {"node_id": node_id, "attempt_id": attempt_id, "fence": ordinal,
                     "worker_id": worker_id, "agent_id": candidate["agent"]["id"],
                     "executor": candidate["executor"], "lease_expires_at": deadline},
                )
                self._rollup_requirement_graph_locked(
                    conn, self._get(task_id), runtime["root_requirement_id"],
                )
                claim = {
                    "task_id": task_id, "requirement_id": node["requirement_id"],
                    "node_id": node_id, "attempt_id": attempt_id, "fence": ordinal,
                    "worker_id": worker_id, "agent_id": candidate["agent"]["id"],
                    "agent_instance_id": candidate["instance"]["id"],
                    "executor": candidate["executor"], "lease_expires_at": deadline,
                    "lease_seconds": 90,
                    "permission_mode": node["permission_mode"],
                    "model": session_ref.get("model"),
                    "permissions": candidate["permissions_snapshot"],
                    "capabilities": candidate["capabilities_snapshot"],
                    "rework_feedback": rework_feedback,
                    "node_input": node_input,
                    "current_delivery": current_delivery,
                    "upstream_approval_conditions": approval_conditions,
                    "child_requirement": child_requirement,
                }
        if denied:
            code = denied_code or (
                "not_ready" if "not ready" in denied or "deadlocked" in denied
                else "repo_write_locked" if "repo_write_locked" in denied
                else "forbidden"
            )
            raise EngineError(denied, code=code)
        assert claim is not None
        # Return the same immutable inputs recorded for this specific fence.
        return {**claim, "input_digest": input_digest,
                "upstream_artifacts": session_ref.get("upstream_artifacts", []),
                "current_delivery": session_ref.get("current_delivery")}

    def claim_next_requirement_graph_node(
        self, worker_id: str, *, available_executors: list[str],
    ) -> dict[str, Any] | None:
        """Claim the first ready graph Node available to this worker.

        Readiness and authorization are only hints during selection. The actual
        claim is rechecked transactionally by ``claim_requirement_graph_node``.
        """
        candidates: list[tuple[str, str, str]] = []
        if not available_executors:
            return None
        with self.db.read_snapshot():
            task_rows = self.db._conn.execute(
                "SELECT task.id FROM tasks AS task "
                "JOIN requirement_graph_runtime AS runtime ON runtime.task_id=task.id "
                "WHERE task.status IN (?,?) ORDER BY task.created_at,task.id",
                (TaskStatus.QUEUED.value, TaskStatus.RUNNING.value),
            ).fetchall()
            for task_row in task_rows:
                task_id = task_row["id"]
                task, runtime = self._require_graph_runtime(self.db._conn, task_id)
                root_manifest_row = self.db._conn.execute(
                    "SELECT manifest_json FROM requirements WHERE requirement_id=?",
                    (runtime["root_requirement_id"],),
                ).fetchone()
                if root_manifest_row and json.loads(root_manifest_row["manifest_json"]).get(
                    "source"
                ) == "legacy_task_plan":
                    try:
                        self._require_requirement_graph_claim_mode(
                            task, self.db._conn, worker_id,
                        )
                    except EngineError:
                        continue
                for node in self._graph_ready_nodes_locked(
                    self.db._conn, task_id, runtime["root_requirement_id"],
                ):
                    for executor in available_executors:
                        candidate = self._graph_candidate_for_worker_locked(
                            self.db._conn, task, node, worker_id, executor, now=now_iso(),
                        )
                        if candidate is not None:
                            candidates.append((task_id, node["node_id"], executor))
                            break

        for task_id, node_id, executor in candidates:
            try:
                claim = self.claim_requirement_graph_node(
                    task_id, node_id, worker_id, executor=executor,
                )
            except EngineError as exc:
                if exc.code in {
                    "not_ready", "forbidden", "repo_write_locked", "graph_rollout_tripped",
                    "graph_rollout_disabled", "missing_code_input", "ambiguous_code_input",
                    "stale_code_input", "invalid_code_input", "release_permission_conflict",
                    "agent_capability_conflict",
                }:
                    continue
                raise
            with self.db.read_snapshot():
                task = self._get(task_id)
                row = self.db.query_one(
                    "SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task_id, node_id),
                )
                node = self._graph_node_with_dependencies(self.db._conn, row)
            node.update(claim.get("node_input") or {})
            rework_feedback = claim.pop("rework_feedback", None)
            if rework_feedback is not None:
                node["rework_feedback"] = rework_feedback
            return {**claim, "task": task, "node": node}
        return None

    def worker_requirement_graph_attempt_state(
        self, task_id: str, node_id: str, attempt_id: str, fence: int, worker_id: str,
    ) -> dict[str, Any]:
        """Read the state of a worker-owned attempt for restart/finalize recovery."""
        with self.db.read_snapshot():
            row = self.db._conn.execute(
                "SELECT attempt.*,node.status AS node_status,node.require_verdict AS node_require_verdict "
                "FROM attempt_history AS attempt "
                "JOIN nodes AS node ON node.node_id=attempt.node_id "
                "WHERE attempt.task_id=? AND attempt.node_id=? AND attempt.attempt_id=?",
                (task_id, node_id, attempt_id),
            ).fetchone()
            if row is None:
                raise EngineError("unknown graph Node attempt", code="not_found")
            session_ref = json.loads(row["session_ref_json"] or "{}")
            if row["ordinal"] != fence or session_ref.get("worker_id") != worker_id:
                raise EngineError("graph attempt belongs to a different worker or fence", code="forbidden")
            task = self._get(task_id)
            latest = self.db._conn.execute(
                "SELECT attempt_id FROM attempt_history WHERE node_id=? ORDER BY ordinal DESC LIMIT 1",
                (node_id,),
            ).fetchone()
            result = self.db._conn.execute(
                "SELECT summary FROM result_summaries WHERE source_attempt_id=? "
                "ORDER BY created_at DESC LIMIT 1", (attempt_id,),
            ).fetchone()
            activity = self.db._conn.execute(
                "SELECT MAX(created_at) AS ts FROM task_events WHERE task_id=? "
                "AND actor NOT LIKE 'worker:%' AND event_type IN (?,?,?) "
                "AND json_extract(payload_json,'$.node_id')=? "
                "AND json_extract(payload_json,'$.attempt_id')=?",
                (task_id, EventType.PROGRESS.value, EventType.ATTACHMENT_ADDED.value,
                 "requirement_graph_external_result_submitted", node_id, attempt_id),
            ).fetchone()
            submitted = self.db._conn.execute(
                "SELECT content,payload_json FROM task_events WHERE task_id=? AND event_type=? "
                "AND json_extract(payload_json,'$.node_id')=? "
                "AND json_extract(payload_json,'$.attempt_id')=? ORDER BY id DESC LIMIT 1",
                (task_id, "requirement_graph_external_result_submitted", node_id, attempt_id),
            ).fetchone()
            pending_result = None
            if submitted is not None:
                payload = json.loads(submitted["payload_json"])
                pending_result = {"summary": submitted["content"], "exit_code": payload["exit_code"],
                                  "verdict": payload.get("verdict")}
            return {
                "task_id": task_id,
                "node_id": node_id,
                "attempt_id": attempt_id,
                "fence": row["ordinal"],
                "worker_id": worker_id,
                "outcome": row["outcome"],
                "lease_expires_at": row["lease_expires_at"],
                "node_status": row["node_status"],
                "require_verdict": bool(row["node_require_verdict"]),
                "task_status": task["status"],
                "session_ref": session_ref,
                "is_current": latest["attempt_id"] == attempt_id,
                "verdict": row["verdict"],
                "summary": result["summary"] if result else "",
                "evidence_artifact_ids": self._graph_attempt_evidence_ids_locked(self.db._conn, attempt_id),
                "last_agent_activity_at": activity["ts"],
                "pending_result": pending_result,
            }

    def submit_requirement_graph_node_result(
        self, task_id: str, node_id: str, attempt_id: str, fence: int,
        worker_id: str | None, summary: str, *, exit_code: int = 0,
        verdict: str | None = None, actor: str = "executor",
    ) -> dict[str, Any]:
        """Queue Cue's fenced result for its worker's checkout proof and final commit.

        This is an external adapter handoff, not a second finalizer. The worker
        remains the only source of checkout attestations; the ordinary Engine
        result path still enforces verdict, evidence and human acceptance holds.
        """
        if verdict is None and _has_explicit_blocked_verdict(summary):
            # T-695 Cue emitted this explicit marker before its MCP request
            # carried a structured verdict field.
            verdict = "blocked"
        with self.db.transaction() as conn:
            context = self.get_my_requirement_graph_node(
                task_id, node_id, attempt_id, fence, worker_id, actor=actor,
            )
            if context["attempt"]["executor"] != "cue":
                raise EngineError("only Cue external attempts submit through this handoff",
                                  code="forbidden")
            if not summary.strip():
                raise EngineError("summary must contain non-whitespace characters", code="invalid_arguments")
            if ((exit_code != 0 or not context["node"]["require_verdict"])
                    and verdict not in {None, "blocked"}):
                raise EngineError("verdict requires a successful require_verdict Node", code="invalid_arguments")
            if (exit_code == 0 and context["node"]["require_verdict"]
                    and verdict not in {"approved", "changes_requested", "blocked"}):
                raise EngineError("an explicit approved or changes_requested verdict is required",
                                  code="verdict_required")
            submitted = conn.execute(
                "SELECT content,payload_json FROM task_events WHERE task_id=? AND event_type=? "
                "AND json_extract(payload_json,'$.attempt_id')=? LIMIT 1",
                (task_id, "requirement_graph_external_result_submitted", attempt_id),
            ).fetchone()
            if submitted:
                old = json.loads(submitted["payload_json"])
                if (submitted["content"] != summary or old["exit_code"] != exit_code
                        or old.get("verdict") != verdict):
                    raise EngineError("Cue attempt already submitted a different result", code="result_conflict")
            else:
                self.db.add_event(
                    task_id, actor, "requirement_graph_external_result_submitted", summary,
                    {"node_id": node_id, "attempt_id": attempt_id, "fence": fence,
                     "exit_code": exit_code, "verdict": verdict},
                )
            return {"ok": True, "pending_worker_confirmation": True, "attempt_id": attempt_id,
                    "node_id": node_id, "fence": fence, "idempotent_replay": submitted is not None}

    def finalize_requirement_graph_attempt(
        self, task_id: str, node_id: str, attempt_id: str, fence: int, worker_id: str,
    ) -> dict[str, Any]:
        """Acknowledge a durable result without changing graph or task state."""
        state = self.worker_requirement_graph_attempt_state(
            task_id, node_id, attempt_id, fence, worker_id,
        )
        if state["outcome"] == "running":
            raise EngineError("graph result has not been finalized", code="state_conflict")
        if state["outcome"] not in {"completed", "failed", "rejected", "blocked"}:
            return {"ok": False, "reason": "stale_attempt", **state}
        return {"ok": True, **state}

    def get_my_requirement_graph_node(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str | None = None,
        fence: int | None = None,
        worker_id: str | None = None,
        *,
        actor: str = "executor",
        allow_push_node: bool = False,
    ) -> dict[str, Any]:
        """Read a live fenced Node attempt, deriving its worker from the stored claim when omitted."""
        now = now_iso()
        with self.db.read_snapshot():
            task, runtime = self._require_graph_runtime(self.db._conn, task_id)
            if attempt_id is None or fence is None:
                raise EngineError(
                    "attempt_id and fence are required. To refresh a stale worker identity, keep both claim values and omit worker_id.",
                    code="invalid_arguments",
                )
            if fence is not None and fence <= 0:
                raise EngineError("fence must be greater than zero", code="invalid_arguments")
            if worker_id is None:
                stored = self.db._conn.execute(
                    "SELECT session_ref_json FROM attempt_history "
                    "WHERE task_id=? AND node_id=? AND attempt_id=?",
                    (task_id, node_id, attempt_id),
                ).fetchone()
                if stored is None:
                    raise EngineError("unknown graph Node attempt", code="not_found")
                worker_id = json.loads(stored["session_ref_json"] or "{}").get("worker_id")
            if not worker_id:
                raise EngineError(
                    "the current Requirement graph attempt has no worker identity; stop and report this assignment",
                    code="state_conflict",
                )
            try:
                node, attempt, requirement = self._graph_fenced_attempt(
                    self.db._conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
                )
            except EngineError as exc:
                if exc.code != "stale_attempt":
                    raise
                raise EngineError(
                    f"{exc}. Retry once with the same attempt_id and fence but omit worker_id. "
                    "If the attempt is still stale, stop and let scheduler policy decide whether to retry.",
                    code="stale_attempt",
                ) from exc
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
                allow_push_node=allow_push_node,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                raise EngineError("agent authorization for this Node attempt was revoked",
                                  code="authorization_revoked")
            if actor != "executor":
                actor_name = actor.partition(":")[2] if actor.startswith("executor:") else actor
                agent = identity["agent"]
                if actor_name not in {agent.get("id"), agent.get("name")}:
                    raise EngineError("agent MCP identity does not own this Node attempt",
                                      code="forbidden")
            root = self.db._conn.execute(
                "SELECT requirement_id,revision FROM requirements WHERE requirement_id=?",
                (runtime["root_requirement_id"],),
            ).fetchone()
            permissions_snapshot = json.loads(
                attempt.pop("permissions_snapshot_json") or "[]"
            )
            capabilities_snapshot = json.loads(
                attempt.pop("capabilities_snapshot_json") or "[]"
            )
            if "current_delivery" not in attempt["session_ref"]:
                prior_upstream = attempt["session_ref"].get("upstream_artifacts", [])
                attempt["session_ref"]["current_delivery"] = self._graph_current_delivery(
                    prior_upstream if isinstance(prior_upstream, list) else [],
                )
            rework_feedback = attempt["session_ref"].get("rework_feedback")
            node.update(attempt["session_ref"].get("node_input") or {})
            if rework_feedback is not None:
                node["rework_feedback"] = rework_feedback
            return {
                "task_id": task_id,
                "root_requirement_id": runtime["root_requirement_id"],
                "root_revision": root["revision"],
                "upstream_artifacts": attempt["session_ref"].get("upstream_artifacts", []),
                "current_delivery": attempt["session_ref"].get("current_delivery"),
                "upstream_approval_conditions": attempt["session_ref"].get(
                    "upstream_approval_conditions", [],
                ),
                "child_requirement": attempt["session_ref"].get("child_requirement"),
                "requirement": {
                    "requirement_id": requirement["requirement_id"],
                    "parent_requirement_id": requirement["parent_requirement_id"],
                    "parent_node_id": requirement["parent_node_id"],
                    "depth": requirement["depth"],
                    "status": requirement["status"],
                    "revision": requirement["revision"],
                    "permission_ceiling_snapshot": json.loads(
                        requirement["permission_ceiling_snapshot_json"] or "[]"
                    ),
                },
                "node": node,
                "attempt": {
                    key: attempt[key]
                    for key in (
                        "attempt_id", "ordinal", "owner_kind", "owner_id", "executor",
                        "started_at", "lease_expires_at", "outcome", "input_digest", "session_ref",
                    )
                } | {
                    "model": attempt["session_ref"].get("model"),
                    "permissions_snapshot": permissions_snapshot,
                    "capabilities_snapshot": capabilities_snapshot,
                },
            }

    def renew_requirement_graph_lease(
        self, task_id: str, node_id: str, attempt_id: str, fence: int, worker_id: str,
        *, allow_push_node: bool = False,
    ) -> dict[str, Any]:
        """Renew only a live, authorized attempt whose monotonic fence still matches."""
        now_dt_value = now_dt()
        now = iso(now_dt_value)
        revoked = False
        result = None
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            node, attempt, _ = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
            )
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
                allow_draining_worker=True,
                allow_push_node=allow_push_node,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                self._revoke_graph_attempt_locked(
                    conn, task_id, runtime["root_requirement_id"], node, attempt, now=now,
                )
                revoked = True
            else:
                deadline = iso(now_dt_value + timedelta(seconds=90))
                conn.execute(
                    "UPDATE attempt_history SET lease_expires_at=? WHERE attempt_id=? AND outcome='running'",
                    (deadline, attempt_id),
                )
                self.db.add_event(
                    task_id, f"worker:{worker_id}", "requirement_graph_lease_renewed",
                    f"renewed Node {node_id} lease",
                    {"node_id": node_id, "attempt_id": attempt_id, "fence": fence,
                     "lease_expires_at": deadline},
                )
                result = {"attempt_id": attempt_id, "fence": fence,
                          "lease_expires_at": deadline, "lease_seconds": 90}
        if revoked:
            return {"ok": False, "reason": "authorization_revoked", "attempt_id": attempt_id}
        assert result is not None
        return {"ok": True, **result}

    @staticmethod
    def _graph_checkout_error(
        node: dict[str, Any], claim_ref: dict[str, Any], outcome: str,
        session_ref: dict[str, Any] | None, summary: str,
    ) -> str | None:
        """Apply the same checkout proof rule to first reports and journal replays."""
        upstream = claim_ref.get("upstream_artifacts")
        execution = session_ref or {}
        if outcome == "failed":
            return summary if execution.get("code_input_error") else None
        if (claim_ref.get("code_output") == "none" and node["permission_mode"] == "workspace-write"
                and execution.get("no_code_changes_verified") is not True):
            return "worker did not verify the non-code Node left its checkout unchanged"
        if not upstream or node["workspace_policy"] == "none":
            return None
        expected = upstream[0]["commit_sha"]
        if execution.get("observed_head") != expected:
            return f"worker did not verify checkout HEAD against delivery SHA {expected}"
        return None

    @staticmethod
    def _graph_completion_hold_reason(
        node: dict[str, Any], summary: str, *, has_structured_evidence: bool = False,
    ) -> str | None:
        """Return why a nominally successful Node result needs human clarification."""
        if not summary.strip():
            return "empty_result"
        lines = summary.splitlines()
        markers = [
            (index, match.group(1).lower())
            for index, line in enumerate(lines)
            if (match := re.fullmatch(
                r"\s*AgentTodo acceptance:\s*(satisfied|incomplete)\s*", line, re.IGNORECASE,
            ))
        ]
        evidence = "\n".join(
            line for line in lines
            if not re.fullmatch(
                r"\s*AgentTodo acceptance:\s*(?:satisfied|incomplete)\s*",
                line, re.IGNORECASE,
            )
        ).strip()
        if not evidence:
            return "empty_result"
        if len(markers) > 1 or (
            markers and any(lines[index].strip() for index in range(markers[0][0] + 1, len(lines)))
        ):
            return "acceptance_unconfirmed"
        if markers and markers[-1][1] == "incomplete":
            return "acceptance_incomplete"
        if node.get("acceptance", "").strip() and (
            not markers or markers[-1][1] != "satisfied"
        ):
            return "acceptance_unconfirmed"
        acceptance_text = node.get("acceptance", "")
        evidence_requested = bool(re.search(
            r"(?:\b(?:evidence|reports?|logs?|artifacts?|attachments?)\b|证据|报告|日志|附件)",
            acceptance_text,
            re.IGNORECASE,
        ))
        if evidence_requested and not has_structured_evidence:
            return "evidence_missing"
        return None

    def upload_requirement_graph_node_evidence(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str | None,
        upload: AttachmentUpload,
        *,
        actor: str = "executor",
    ) -> dict[str, Any]:
        """Persist a Hub-visible attachment owned by one live fenced Node attempt."""
        attempt_view = self.get_my_requirement_graph_node(
            task_id, node_id, attempt_id, fence, worker_id, actor=actor,
        )
        worker_id = attempt_view["attempt"]["session_ref"].get("worker_id")
        if not worker_id:
            raise EngineError("graph attempt has no worker identity", code="state_conflict")
        now = now_iso()
        with self.db.transaction() as conn:
            task, _runtime = self._require_graph_runtime(conn, task_id)
            node, attempt, _requirement = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
            )
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                raise EngineError(
                    "agent authorization for this Node attempt was revoked",
                    code="authorization_revoked",
                )
            if actor != "executor":
                actor_name = actor.partition(":")[2] if actor.startswith("executor:") else actor
                agent = identity["agent"]
                if actor_name not in {agent.get("id"), agent.get("name")}:
                    raise EngineError("agent MCP identity does not own this Node attempt",
                                      code="forbidden")

            with self.attachments.add_many(
                task_id, [upload], node_id=node_id, attempt_id=attempt_id,
            ) as records:
                record = records[0]
                uri = f"/api/ui/tasks/{task_id}/attachments/{record['id']}"
                conn.execute(
                    "INSERT INTO artifacts(artifact_id,task_id,requirement_id,node_id,attempt_id,"
                    "name,media_type,size_bytes,sha256,uri,legacy,created_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,0,?)",
                    (record["id"], task_id, node["requirement_id"], node_id, attempt_id,
                     record["name"], record["media_type"], record["size_bytes"],
                     record["sha256"], uri, record["created_at"]),
                )
                self.db.add_event(
                    task_id, actor, EventType.ATTACHMENT_ADDED,
                    f"Node evidence: {record['name']} ({record['size_bytes']} bytes)",
                    {**record, "node_id": node_id, "node_key": node["node_key"],
                     "requirement_id": node["requirement_id"], "attempt_id": attempt_id,
                     "fence": fence, "uri": uri},
                )
                self.db.update_task(
                    task_id,
                    agent_seen_at=task.get("agent_seen_at") or now,
                    last_agent_activity_at=now,
                )
                return {
                    **record,
                    "node_id": node_id,
                    "node_key": node["node_key"],
                    "requirement_id": node["requirement_id"],
                    "attempt_id": attempt_id,
                    "uri": uri,
                }

    @staticmethod
    def _graph_attempt_evidence_ids_locked(conn, attempt_id: str) -> list[str]:
        rows = conn.execute(
            "SELECT artifact.artifact_id FROM artifacts AS artifact "
            "JOIN task_attachments AS attachment "
            "ON attachment.id=artifact.artifact_id AND attachment.task_id=artifact.task_id "
            "WHERE artifact.attempt_id=? AND artifact.legacy=0 "
            "ORDER BY artifact.created_at,artifact.artifact_id",
            (attempt_id,),
        ).fetchall()
        return [row["artifact_id"] for row in rows]

    def _sync_requirement_graph_task_result_locked(self, conn, task_id: str) -> str:
        """Expose each Node's latest result in the legacy task-level result field."""
        rows = conn.execute(
            "SELECT node.node_key,result.outcome,result.summary,result.created_at,result.summary_id "
            "FROM result_summaries AS result JOIN nodes AS node ON node.node_id=result.node_id "
            "JOIN requirements AS req ON req.requirement_id=node.requirement_id AND req.depth=0 "
            "WHERE result.task_id=? AND NOT EXISTS ("
            "SELECT 1 FROM result_summaries AS newer WHERE newer.node_id=result.node_id AND ("
            "newer.created_at>result.created_at OR (newer.created_at=result.created_at "
            "AND newer.summary_id>result.summary_id))) ORDER BY node.node_key",
            (task_id,),
        ).fetchall()
        sections = [f"Node {row['node_key']} ({row['outcome']})\n{row['summary']}" for row in rows]
        summary = "\n\n".join(sections)
        max_chars = 50_000
        if len(summary) > max_chars:
            summary = "[Earlier Node results omitted from the task summary. See graph results.]\n\n" + summary[-49_900:]
        self.db.update_task(task_id, result_summary=summary or None)
        return summary

    def _register_graph_delivery_locked(
        self, conn, task: dict[str, Any], node: GraphNode, attempt_id: str,
        fence: int, ref: dict[str, Any], *, actor: str,
    ) -> GraphCodeDelivery | None:
        """Link one satisfied deliverable to its append-only publication proof."""
        if not node.publishes_code or not (node.require_code_delivery or ref.get("child_requirement")):
            return None
        try:
            delivery = GraphCodeDelivery.from_attempt(
                task["id"], task["repo"], node.node_id, attempt_id, fence, ref,
            )
        except ValueError:
            return None
        key = f"code:{attempt_id}"
        conn.execute(
            "INSERT INTO deliverables(deliverable_id,task_id,requirement_id,node_id,code_attempt_id,"
            "deliverable_key,description,required,status,created_at) VALUES (?,?,?,?,?,?,?,1,'satisfied',?)",
            (key, task["id"], node.requirement_id, node.node_id, attempt_id, key,
             f"{delivery.repo} @ {delivery.commit_sha}", now_iso()),
        )
        self.db.add_event(
            task["id"], actor, "requirement_graph_delivery_registered",
            f"Node {node.node_key} published {delivery.commit_sha}",
            {"deliverable_id": key, **delivery.model_dump()},
        )
        return delivery

    def recover_requirement_graph_delivery(
        self, task_id: str, node_id: str, attempt_id: str,
    ) -> dict[str, Any]:
        """Reconcile a pre-upgrade writer hold from stored proof, without a new attempt."""
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            graph = self._load_requirement_graph(conn, task_id)
            node = next((n for n in graph.nodes if n.node_id == node_id), None)
            attempt = max((a for a in graph.attempt_history if a.node_id == node_id),
                          key=lambda a: a.ordinal, default=None)
            if not node or not attempt or attempt.attempt_id != attempt_id:
                raise EngineError("expected the current Node attempt", code="stale_attempt")
            if node.status == "succeeded" and any(
                item.code_delivery and item.code_delivery.attempt_id == attempt_id
                for item in graph.deliverables
            ):
                return {"node_status": node.status, "attempt_id": attempt_id, "idempotent_replay": True}
            expected_verdict = ReviewVerdict.APPROVED.value if node.require_verdict else None
            if (task["status"] != TaskStatus.RUNNING.value or task.get("blocking_question")
                    or node.status != "in_review" or not node.require_code_delivery
                    or not node.publishes_code or node.execution_mode != "auto"
                    or attempt.owner_kind != "agent" or attempt.outcome != "completed"
                    or attempt.verdict != expected_verdict):
                raise EngineError("Node is not held for a completed code delivery", code="state_conflict")

            result = next((r for r in graph.result_summaries if r.source_attempt_id == attempt_id), None)
            if (not result or result.outcome != "completed" or result.verdict != expected_verdict
                    or result.input_version != attempt.input_digest):
                raise EngineError("missing or inconsistent stored result", code="state_conflict")
            contract = node.model_dump(mode="json")
            ref = attempt.session_ref
            evidence = self._graph_attempt_evidence_ids_locked(conn, attempt_id)
            hold = self._graph_completion_hold_reason(
                contract, result.summary, has_structured_evidence=bool(evidence),
            )
            upstream = self._resolve_graph_deliveries_locked(conn, task, contract)
            if hold or ref.get("upstream_artifacts", []) != upstream or self._graph_checkout_error(
                contract, ref, attempt.outcome, ref.get("execution_session_ref"), result.summary,
            ):
                raise EngineError("stored result does not satisfy the Node contract", code="state_conflict")
            delivery = self._register_graph_delivery_locked(
                conn, task, node, attempt_id, attempt.ordinal, ref, actor="muse",
            )
            if not delivery:
                raise EngineError("missing or invalid stored code delivery", code="missing_code_input")
            conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (node_id,))
            refreshed = self._refresh_requirement_graph_locked(conn, task_id, runtime["root_requirement_id"])
            rolled = self._rollup_requirement_graph_locked(conn, task, runtime["root_requirement_id"])
            return {"node_status": "succeeded", "attempt_id": attempt_id,
                    "code_delivery": delivery.model_dump(), **refreshed, **rolled}

    @staticmethod
    def _graph_retry_limit(task: dict[str, Any], node: dict[str, Any]) -> int:
        limit = max(0, int(task.get("max_retries", 2)))
        return min(2, limit) if node["split_retry_policy"] else limit

    def finish_requirement_graph_node(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str,
        summary: str,
        *,
        outcome: str = "completed",
        verdict: str | None = None,
        session_ref: dict[str, Any] | None = None,
        allow_push_node: bool = False,
    ) -> dict[str, Any]:
        """Finish or retry a Node attempt without allowing stale owners to write."""
        if outcome not in {"completed", "failed"}:
            raise EngineError("outcome must be completed or failed", code="invalid_arguments")
        if verdict is None and _has_explicit_blocked_verdict(summary):
            verdict = "blocked"
        now = now_iso()
        result: dict[str, Any] | None = None
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            settled = conn.execute(
                "SELECT * FROM attempt_history WHERE task_id=? AND node_id=? AND attempt_id=?",
                (task_id, node_id, attempt_id),
            ).fetchone()
            if settled is not None and settled["outcome"] != "running":
                if settled["outcome"] not in {"completed", "failed", "rejected", "blocked"}:
                    raise EngineError("stale Requirement graph attempt fence", code="stale_attempt")
                latest = conn.execute(
                    "SELECT MAX(ordinal) FROM attempt_history WHERE node_id=?", (node_id,),
                ).fetchone()[0]
                if latest is not None and latest > fence:
                    raise EngineError("stale Requirement graph attempt fence", code="stale_attempt")
                expected_outcome = (
                    "blocked" if verdict == "blocked" else
                    "rejected" if outcome == "completed"
                    and verdict == ReviewVerdict.CHANGES_REQUESTED.value else outcome
                )
                settled_node_row = conn.execute(
                    "SELECT * FROM nodes WHERE task_id=? AND node_id=?",
                    (task_id, node_id),
                ).fetchone()
                if settled_node_row is None or settled_node_row["status"] in {"pending", "ready"}:
                    raise EngineError(
                        "stale Requirement graph attempt fence",
                        code="stale_attempt",
                    )
                settled_node = self._decode_graph_node(settled_node_row)
                stored_ref = json.loads(settled["session_ref_json"] or "{}")
                evidence_ids = self._graph_attempt_evidence_ids_locked(conn, attempt_id)
                if (self._graph_checkout_error(settled_node, stored_ref, outcome, session_ref, summary)
                        or (expected_outcome == "completed"
                            and self._graph_completion_hold_reason(
                                settled_node, summary, has_structured_evidence=bool(evidence_ids),
                            ))):
                    expected_outcome = "blocked"
                stored_result = conn.execute(
                    "SELECT outcome,verdict,summary FROM result_summaries "
                    "WHERE source_attempt_id=? ORDER BY created_at DESC LIMIT 1",
                    (attempt_id,),
                ).fetchone()
                same_result = (
                    settled["ordinal"] == fence
                    and stored_ref.get("worker_id") == worker_id
                    and settled["outcome"] == expected_outcome
                    and stored_result is not None
                    and stored_result["outcome"] == expected_outcome
                    and stored_result["verdict"] == verdict
                    and stored_result["summary"] == summary
                    and (stored_ref.get("execution_session_ref") or {}) == (session_ref or {})
                )
                if not same_result:
                    raise EngineError(
                        "graph attempt was already settled with a different result",
                        code="result_conflict",
                    )
                rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                    task_id, conn=conn,
                )
                if rollout_id:
                    self._trip_requirement_graph_batch_locked(
                        conn, rollout_id, "duplicate_result", [task_id],
                    )
                root = conn.execute(
                    "SELECT status FROM requirements WHERE requirement_id=?",
                    (runtime["root_requirement_id"],),
                ).fetchone()
                return {
                    "ok": True,
                    "attempt_id": attempt_id,
                    "node_status": settled_node["status"],
                    "root_status": root["status"],
                    "task_status": task["status"],
                    "changed": False,
                    "idempotent_replay": True,
                }
            node, attempt, _ = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
            )
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
                allow_draining_worker=True,
                allow_push_node=allow_push_node,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                self._revoke_graph_attempt_locked(
                    conn, task_id, runtime["root_requirement_id"], node, attempt, now=now,
                )
                rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                    task_id, conn=conn,
                )
                if rollout_id:
                    self._trip_requirement_graph_batch_locked(
                        conn, rollout_id, "graph_result_state_mismatch", [task_id],
                    )
                result = {"ok": False, "reason": "authorization_revoked", "attempt_id": attempt_id}
            else:
                finished_session_ref_json = None
                if session_ref:
                    # Keep the worker/Agent/fence identity immutable. Adapter
                    # references are nested so they cannot overwrite the claim.
                    attempt["session_ref"]["execution_session_ref"] = session_ref
                    finished_session_ref_json = canonical_json(attempt["session_ref"])
                if outcome == "completed" and node["require_verdict"]:
                    if verdict not in {
                        ReviewVerdict.APPROVED.value, ReviewVerdict.CHANGES_REQUESTED.value, "blocked",
                    }:
                        raise EngineError(
                            "an explicit approved, changes_requested, or blocked verdict is required",
                            code="verdict_required",
                        )
                elif verdict not in {None, "blocked"}:
                    raise EngineError("verdict is only accepted on a require_verdict Node",
                                      code="invalid_arguments")

                settled_outcome = (
                    "blocked" if verdict == "blocked" else
                    "rejected" if outcome == "completed"
                    and verdict == ReviewVerdict.CHANGES_REQUESTED.value else outcome
                )
                evidence_ids = self._graph_attempt_evidence_ids_locked(conn, attempt_id)
                checkout_error = self._graph_checkout_error(
                    node, attempt["session_ref"], outcome, session_ref, summary,
                )
                completion_hold_reason = None
                if checkout_error:
                    settled_outcome = "blocked"
                elif settled_outcome == "completed":
                    completion_hold_reason = self._graph_completion_hold_reason(
                        node, summary, has_structured_evidence=bool(evidence_ids),
                    )
                    if completion_hold_reason:
                        settled_outcome = "blocked"
                self._finish_graph_attempt_locked(
                    conn, task_id, node, attempt, outcome=settled_outcome,
                    summary=summary, verdict=verdict, finished_at=now,
                    session_ref_json=finished_session_ref_json,
                )
                task_result_summary = self._sync_requirement_graph_task_result_locked(
                    conn, task_id,
                )
                if checkout_error:
                    self._block_graph_code_input_locked(
                        conn, node, EngineError(checkout_error, code="invalid_code_checkout"),
                    )
                elif outcome == "failed" and settled_outcome != "blocked":
                    failures = conn.execute(
                        "SELECT COUNT(*) FROM attempt_history WHERE node_id=? "
                        "AND outcome IN ('failed','lease_expired')", (node_id,),
                    ).fetchone()[0]
                    rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                        task_id, conn=conn,
                    )
                    if rollout_id:
                        node_status = "failed"
                    else:
                        task_retry_limit = self._graph_retry_limit(task, node)
                        node_status = "pending" if failures <= task_retry_limit else "failed"
                    conn.execute("UPDATE nodes SET status=? WHERE node_id=?", (node_status, node_id))
                elif settled_outcome == "rejected":
                    rejections = conn.execute(
                        "SELECT COUNT(*) FROM attempt_history WHERE node_id=? AND outcome='rejected'",
                        (node_id,),
                    ).fetchone()[0]
                    target_id = node.get("on_reject")
                    rework_snapshot: dict[str, Any] = {}
                    if (not target_id or target_id == "needs_human"
                            or (not node.get("split_retry_policy")
                                and rejections > node["max_reject_rounds"])):
                        conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?", (node_id,))
                    elif target_id == node_id:
                        rework_snapshot = self._graph_rework_target_snapshot_locked(
                            conn, task_id, target_id, node_id, attempt_id, "running",
                        )
                        conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (node_id,))
                    else:
                        target = conn.execute(
                            "SELECT status FROM nodes WHERE task_id=? AND node_id=?",
                            (task_id, target_id),
                        ).fetchone()
                        if target is None or target["status"] in {
                            "running", "waiting_children", "in_review", "blocked", "cancelled",
                        }:
                            conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?", (node_id,))
                        else:
                            rework_snapshot = self._graph_rework_target_snapshot_locked(
                                conn, task_id, target_id, node_id, attempt_id, target["status"],
                            )
                            conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (node_id,))
                            conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (target_id,))
                    self.db.add_event(
                        task_id, f"worker:{worker_id}", "requirement_graph_node_rejected",
                        summary or f"Node {node_id} rejected",
                        {"node_id": node_id, "attempt_id": attempt_id,
                         "verdict": verdict, "rejection_round": rejections,
                         "max_reject_rounds": None if node["split_retry_policy"] else node["max_reject_rounds"],
                         "on_reject": target_id, **rework_snapshot},
                    )
                elif settled_outcome == "blocked":
                    conn.execute("UPDATE nodes SET status='in_review' WHERE node_id=?", (node_id,))
                    question = {
                        "empty_result": f"Node {node_id} returned no substantive result. Please provide the missing output or explain the blocker.",
                        "acceptance_incomplete": f"Node {node_id} reported that its acceptance criteria are incomplete. Please provide guidance before it retries.",
                        "acceptance_unconfirmed": f"Node {node_id} did not confirm its acceptance criteria. Please inspect the result and provide guidance before it retries.",
                        "evidence_missing": f"Node {node_id} reported satisfied acceptance without a structured evidence attachment. Please inspect the result and provide evidence before it retries.",
                    }.get(completion_hold_reason)
                    if not question:
                        blocker = summary.strip() or "External executor reported a blocker."
                        question = f"Node {node_id} is blocked: {blocker}"
                    self.db.update_task(task_id, blocking_question=question, needs_human=True)
                    self.db.add_event(
                        task_id, "system",
                        "requirement_graph_node_incomplete" if completion_hold_reason else "requirement_graph_node_blocked",
                        question,
                        {"node_id": node_id, "attempt_id": attempt_id, "fence": fence,
                         "reason": completion_hold_reason or "external_blocked_verdict",
                         "verdict": verdict,
                         "evidence_artifact_ids": evidence_ids},
                    )
                elif node["require_code_delivery"] or (
                    attempt["session_ref"].get("child_requirement")
                    and GraphNode.model_validate(node).publishes_code
                ):
                    delivery = self._register_graph_delivery_locked(
                        conn, task, GraphNode.model_validate(node), attempt_id, fence,
                        attempt["session_ref"], actor=f"worker:{worker_id}",
                    )
                    conn.execute("UPDATE nodes SET status=? WHERE node_id=?",
                                 ("succeeded" if delivery else "in_review", node_id))
                else:
                    conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (node_id,))

                if settled_outcome not in {"rejected", "blocked"}:
                    self.db.add_event(
                        task_id, f"worker:{worker_id}", "requirement_graph_node_finished",
                        summary or f"Node {node_id} {settled_outcome}",
                        {"node_id": node_id, "attempt_id": attempt_id, "fence": fence,
                         "outcome": settled_outcome, "verdict": verdict,
                         "evidence_artifact_ids": evidence_ids},
                    )
                refreshed = self._refresh_requirement_graph_locked(
                    conn, task_id, runtime["root_requirement_id"],
                )
                rolled = self._rollup_requirement_graph_locked(
                    conn, self._get(task_id), runtime["root_requirement_id"],
                )
                result = {"ok": True, "attempt_id": attempt_id,
                          "node_status": conn.execute(
                              "SELECT status FROM nodes WHERE node_id=?", (node_id,)
                          ).fetchone()["status"],
                          "evidence_artifact_ids": evidence_ids,
                          "task_result_summary": task_result_summary,
                          **refreshed, **rolled}
                if completion_hold_reason or checkout_error:
                    result["completion_status"] = "needs_human_guidance"
                    result["completion_reason"] = completion_hold_reason or "invalid_code_checkout"
        assert result is not None
        return result

    def report_requirement_graph_node_result(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str,
        *,
        exit_code: int,
        summary: str,
        verdict: str | None = None,
        session_ref: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Persist a worker result and finalize its Node in one fenced transaction."""
        if exit_code != 0 and verdict not in {None, "blocked"}:
            raise EngineError("failed Node results cannot include a verdict", code="invalid_arguments")
        try:
            return self.finish_requirement_graph_node(
                task_id, node_id, attempt_id, fence, worker_id, summary,
                outcome="completed" if exit_code == 0 else "failed",
                verdict=verdict,
                session_ref=session_ref,
            )
        except EngineError as exc:
            if exc.code in {"not_found", "result_conflict", "stale_attempt", "state_conflict"}:
                intentionally_reopened = False
                if exc.code == "stale_attempt":
                    with self.db.read_snapshot():
                        intentionally_reopened = self.db._conn.execute(
                            "SELECT 1 FROM task_events WHERE task_id=? "
                            "AND event_type='requirement_graph_node_reopened' "
                            "AND json_extract(payload_json,'$.node_id')=? "
                            "AND json_extract(payload_json,'$.previous_attempt_id')=? LIMIT 1",
                            (task_id, node_id, attempt_id),
                        ).fetchone() is not None
                if not intentionally_reopened:
                    self.db.trip_requirement_graph_batch_for_task(
                        task_id, "graph_result_state_mismatch",
                    )
            raise

    def yield_requirement_graph_node_for_children(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str,
        child_requirement_id: str,
        summary: str = "",
    ) -> dict[str, Any]:
        """Yield an expandable root Node and release its lease while children run."""
        now = now_iso()
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            node, attempt, _ = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
            )
            if node["kind"] != "agent" or not node["can_expand"] or node["requirement_id"] != runtime["root_requirement_id"]:
                raise EngineError("only an expandable root agent Node can yield for children", code="invalid_graph")
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                self._revoke_graph_attempt_locked(
                    conn, task_id, runtime["root_requirement_id"], node, attempt, now=now,
                )
                return {"ok": False, "reason": "authorization_revoked", "attempt_id": attempt_id}
            inherited_ceiling = self._graph_live_delegation_ceiling(node, attempt, identity)
            child = conn.execute(
                "SELECT * FROM requirements WHERE task_id=? AND requirement_id=?",
                (task_id, child_requirement_id),
            ).fetchone()
            if (child is None or child["depth"] != 1
                    or child["parent_requirement_id"] != runtime["root_requirement_id"]
                    or child["parent_node_id"] != node_id or child["status"] != "draft"):
                raise EngineError("child Requirement must be a draft owned by this Node", code="invalid_graph")
            try:
                child_graph = self._load_requirement_graph(conn, task_id)
                child_requirement_model = next(
                    item for item in child_graph.requirements
                    if item.requirement_id == child_requirement_id
                )
                child_nodes = [
                    item for item in child_graph.nodes
                    if item.requirement_id == child_requirement_id
                ]
                if not child_nodes or len(child_nodes) > MAX_CHILD_REQUIREMENT_NODES:
                    raise EngineError(
                        f"a child Requirement must contain 1..{MAX_CHILD_REQUIREMENT_NODES} Nodes",
                        code="invalid_graph",
                    )
                if len(child_graph.nodes) > MAX_REQUIREMENT_GRAPH_NODES:
                    raise EngineError(
                        f"a task may contain at most {MAX_REQUIREMENT_GRAPH_NODES} Nodes",
                        code="invalid_graph",
                    )
                self._require_self_contained_child_briefs(child_nodes)
                self._require_live_child_permission_ceiling(
                    [item.model_dump(mode="json") for item in child_nodes],
                    inherited_ceiling,
                    child_requirement_ceiling=child_requirement_model.permission_ceiling_snapshot,
                )
                write_nodes = [item for item in child_nodes if item.permission_mode == "workspace-write"]
                if len(write_nodes) > 1:
                    raise EngineError(
                        "a child plan may contain at most one workspace-write Node",
                        code="invalid_graph",
                    )
                if write_nodes and not GraphNode.model_validate(node).publishes_code:
                    raise EngineError(
                        "the parent integration Node must publish code when its child plan writes code",
                        code="invalid_graph",
                    )
                if any(not item.publishes_code for item in write_nodes):
                    raise EngineError(
                        "a child writer needs a repository checkout and code output",
                        code="invalid_graph",
                    )
                if write_nodes:
                    raise EngineError(
                        "a pre-drafted child writer needs a parent checkpoint; use expand_plan",
                        code="invalid_graph",
                    )
                parent_capabilities = set(node["required_capabilities"])
                if any(
                    "server-ops" in self._graph_node_routing(
                        task, item.model_dump(mode="json"),
                    )["required_capabilities"]
                    and "server-ops" not in parent_capabilities
                    for item in child_nodes
                ):
                    raise EngineError("child cannot acquire server-ops", code="invalid_graph")
                self._require_graph_code_input_preflight(child_graph)
                self._preflight_dispatch(task, child_nodes, child=True)
                reachability = self._requirement_graph_reachability_locked(
                    conn, task, child_graph.model_copy(update={"nodes": child_nodes}), now=now,
                )
                if reachability["conflicts"]:
                    raise EngineError(
                        "unreachable child Node", code="graph_reachability_conflict",
                        context={"reachability": reachability},
                    )
            except ValueError as exc:
                if isinstance(exc, EngineError):
                    raise
                raise EngineError(f"invalid child Requirement: {exc}", code="invalid_graph") from exc
            self._finish_graph_attempt_locked(
                conn, task_id, node, attempt, outcome="yielded", summary=summary,
                verdict=None, finished_at=now,
            )
            self._sync_requirement_graph_task_result_locked(conn, task_id)
            conn.execute("UPDATE nodes SET status='waiting_children' WHERE node_id=?", (node_id,))
            conn.execute(
                "UPDATE requirements SET status='sealed' WHERE requirement_id=? AND status='draft'",
                (child_requirement_id,),
            )
            conn.execute(
                "UPDATE requirements SET status='waiting_children' WHERE requirement_id=?",
                (runtime["root_requirement_id"],),
            )
            self.db.add_event(
                task_id, f"worker:{worker_id}", "requirement_graph_waiting_children",
                summary or f"Node {node_id} yielded for child Requirement",
                {"node_id": node_id, "attempt_id": attempt_id,
                 "child_requirement_id": child_requirement_id},
            )
            refreshed = self._refresh_requirement_graph_locked(
                conn, task_id, runtime["root_requirement_id"],
            )
            rolled = self._rollup_requirement_graph_locked(
                conn, self._get(task_id), runtime["root_requirement_id"],
            )
            return {"ok": True, "node_status": "waiting_children",
                    "child_requirement_id": child_requirement_id,
                    "unlocked_nodes": refreshed["unlocked_nodes"], **rolled}

    def expand_requirement_graph(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str,
        expected_revision: int,
        manifest: dict[str, Any],
        specifications: list[RequirementNodeSpec],
        summary: str = "",
        *,
        actor: str = "executor",
        parent_commit_sha: str | None = None,
    ) -> dict[str, Any]:
        """Create and seal one child Requirement while yielding a fenced parent attempt."""
        now = now_iso()
        try:
            specs = [item if isinstance(item, RequirementNodeSpec)
                     else RequirementNodeSpec.model_validate(item)
                     for item in specifications]
        except (TypeError, ValueError) as exc:
            raise EngineError(f"invalid child Node contract: {exc}", code="invalid_graph") from exc
        if not specs or len(specs) > MAX_CHILD_REQUIREMENT_NODES:
            raise EngineError(
                f"a child Requirement must contain 1..{MAX_CHILD_REQUIREMENT_NODES} Nodes",
                code="invalid_graph",
            )
        # Reject reference-only briefs. The content's accuracy still needs parent review.
        self._require_self_contained_child_briefs(specs)
        child_requirement_id = f"requirement:{uuid4().hex}"
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            node, attempt, parent_requirement = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
            )
            if (parent_requirement["requirement_id"] != runtime["root_requirement_id"]
                    or parent_requirement["depth"] != 0
                    or node["kind"] != "agent" or not node["can_expand"]):
                raise EngineError("only a root expandable agent Node can expand a child Requirement",
                                  code="invalid_graph")
            root_row = conn.execute(
                "SELECT * FROM requirements WHERE requirement_id=?",
                (runtime["root_requirement_id"],),
            ).fetchone()
            current_revision = root_row["revision"]
            if expected_revision != current_revision:
                raise self._graph_revision_conflict(expected_revision, current_revision)
            if conn.execute(
                "SELECT 1 FROM requirements WHERE task_id=? AND depth=1 AND parent_node_id=?",
                (task_id, node_id),
            ).fetchone():
                raise EngineError("expandable Node already owns a child Requirement",
                                  code="state_conflict")
            current_nodes = self._graph_nodes(conn, task_id)
            if len(current_nodes) + len(specs) > MAX_REQUIREMENT_GRAPH_NODES:
                raise EngineError(
                    f"a task may contain at most {MAX_REQUIREMENT_GRAPH_NODES} Nodes",
                    code="invalid_graph",
                )
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                self._revoke_graph_attempt_locked(
                    conn, task_id, runtime["root_requirement_id"], node, attempt, now=now,
                )
                return {"ok": False, "reason": "authorization_revoked", "attempt_id": attempt_id}
            if actor != "executor":
                actor_name = actor.partition(":")[2] if actor.startswith("executor:") else actor
                agent = identity["agent"]
                if actor_name not in {agent.get("id"), agent.get("name")}:
                    raise EngineError("agent MCP identity does not own this Node attempt",
                                      code="forbidden")
            inherited_ceiling = self._graph_live_delegation_ceiling(node, attempt, identity)
            for spec in specs:
                if ("server-ops" in spec.required_capabilities
                        and "server-ops" not in node["required_capabilities"]):
                    raise EngineError("child cannot acquire server-ops", code="invalid_graph")
                child_permissions = set(spec.session_permissions_max or [])
                if spec.permission_mode == "readonly" and child_permissions & {"code.write", "code.push"}:
                    raise EngineError(
                        "readonly child Nodes cannot receive code.write or code.push permissions",
                        code="invalid_graph",
                    )
            # A writing child always owes a registered publication, even when
            # the caller omitted the optional delivery flag on its Node spec.
            specs = [
                spec.model_copy(update={"require_code_delivery": True})
                if spec.permission_mode == "workspace-write" and spec.code_output != "none"
                else spec for spec in specs
            ]
            child_nodes, child_edges = self._compile_requirement_node_specs(
                task_id, child_requirement_id, specs, depth=1,
            )
            self._require_live_child_permission_ceiling(
                [item.model_dump(mode="json") for item in child_nodes], inherited_ceiling,
            )
            write_nodes = [child for child in child_nodes if child.permission_mode == "workspace-write"]
            if len(write_nodes) > 1:
                raise EngineError(
                    "a child plan may contain at most one workspace-write Node",
                    code="invalid_graph",
                )
            if write_nodes and not GraphNode.model_validate(node).publishes_code:
                raise EngineError(
                    "the parent integration Node must publish code when its child plan writes code",
                    code="invalid_graph",
                )
            if any(not child.publishes_code for child in write_nodes):
                raise EngineError("a child writer needs a repository checkout and code output",
                                  code="invalid_graph")
            for child in child_nodes:
                routing = self._graph_node_routing(task, child.model_dump())
                if ("server-ops" in routing["required_capabilities"]
                        and "server-ops" not in self._graph_node_routing(task, node)["required_capabilities"]):
                    raise EngineError("child cannot acquire server-ops", code="invalid_graph")
            # Only the Hub chooses the branch. The worker fetches this exact
            # attempt ref and verifies its SHA before running any child code.
            parent_inputs = attempt["session_ref"].get("upstream_artifacts", [])
            parent_base = parent_inputs
            if task.get("repo") and GraphNode.model_validate(node).publishes_code:
                try:
                    base = GraphCodeDelivery(
                        repo=task["repo"], node_id=node_id, attempt_id=attempt_id, fence=fence,
                        branch_name=graph_attempt_branch(task_id, node_id, attempt_id),
                        commit_sha=parent_commit_sha,
                    )
                    if not base.commit_sha.strip("0"):
                        raise ValueError("null object")
                except ValueError as exc:
                    raise EngineError("publish the parent attempt branch and supply its parent_commit_sha",
                                      code="invalid_graph") from exc
                parent_base = [base.model_dump()]
            elif write_nodes or parent_commit_sha is not None:
                raise EngineError("a parent checkpoint requires a repository writer", code="invalid_graph")
            if parent_base and any(child.code_input == "task_base" for child in child_nodes):
                raise EngineError("child task_base cannot replace the parent checkpoint", code="invalid_graph")
            try:
                child_manifest = {
                    "source": "agent_expand",
                    "parent_requirement_id": runtime["root_requirement_id"],
                    "parent_node_id": node_id,
                    "parent_attempt_id": attempt_id,
                    "parent_revision": expected_revision,
                    "parent_base": parent_base,
                    "parent_inputs": parent_inputs,
                    "input": manifest,
                    "nodes": [spec.model_dump(mode="json") for spec in specs],
                }
                child_requirement = GraphRequirement(
                    requirement_id=child_requirement_id,
                    task_id=task_id,
                    parent_requirement_id=runtime["root_requirement_id"],
                    parent_node_id=node_id,
                    depth=1,
                    template_key=None,
                    manifest=child_manifest,
                    manifest_sha256=manifest_digest(child_manifest),
                    revision=1,
                    status="sealed",
                    sealed_at=now,
                    permission_ceiling_snapshot=sorted(inherited_ceiling),
                    created_by=actor,
                    created_at=now,
                )
                current_graph = self._load_requirement_graph(conn, task_id)
                expanded_graph = RequirementGraph.model_validate({
                    "requirements": [
                        *current_graph.requirements,
                        child_requirement,
                    ],
                    "nodes": [*current_nodes, *child_nodes],
                    "dependencies": [
                        *current_graph.dependencies,
                        *child_edges,
                    ],
                    "attempt_history": current_graph.attempt_history,
                    "result_summaries": current_graph.result_summaries,
                    "deliverables": current_graph.deliverables,
                    "artifacts": current_graph.artifacts,
                })
                self._require_graph_code_input_preflight(expanded_graph)
                self._preflight_dispatch(task, child_nodes, child=True)
                reachability = self._requirement_graph_reachability_locked(
                    conn, task, expanded_graph.model_copy(update={"nodes": child_nodes}), now=now,
                )
                if reachability["conflicts"]:
                    raise EngineError("unreachable child Node", code="graph_reachability_conflict",
                                      context={"reachability": reachability})
            except (TypeError, ValueError) as exc:
                if isinstance(exc, EngineError):
                    raise
                raise EngineError(f"invalid child Requirement graph: {exc}",
                                  code="invalid_graph") from exc
            self._insert_graph_requirement_locked(conn, child_requirement)
            for child_node in child_nodes:
                self._insert_graph_node_locked(conn, child_node)
            self._insert_graph_dependencies_locked(conn, child_edges)
            # Validate the persisted graph in the same transaction before any
            # attempt or root state is changed.
            try:
                self._load_requirement_graph(conn, task_id)
            except ValueError as exc:
                raise EngineError(f"invalid child Requirement graph: {exc}",
                                  code="invalid_graph") from exc
            self._finish_graph_attempt_locked(
                conn, task_id, node, attempt, outcome="yielded", summary=summary,
                verdict=None, finished_at=now,
            )
            conn.execute("UPDATE nodes SET status='waiting_children' WHERE node_id=?", (node_id,))
            next_revision = current_revision + 1
            cursor = conn.execute(
                "UPDATE requirements SET status='waiting_children',revision=? "
                "WHERE requirement_id=? AND revision=?",
                (next_revision, runtime["root_requirement_id"], expected_revision),
            )
            if cursor.rowcount != 1:
                latest = conn.execute(
                    "SELECT revision FROM requirements WHERE requirement_id=?",
                    (runtime["root_requirement_id"],),
                ).fetchone()["revision"]
                raise self._graph_revision_conflict(expected_revision, latest)
            self.db.add_event(
                task_id, f"agent:{actor}", "requirement_graph_expanded",
                summary or f"Node {node_id} expanded one child Requirement",
                {"root_requirement_id": runtime["root_requirement_id"],
                 "child_requirement_id": child_requirement_id,
                 "node_id": node_id, "attempt_id": attempt_id,
                 "expected_revision": expected_revision, "revision": next_revision},
            )
            refreshed = self._refresh_requirement_graph_locked(
                conn, task_id, runtime["root_requirement_id"],
            )
            rolled = self._rollup_requirement_graph_locked(
                conn, self._get(task_id), runtime["root_requirement_id"],
            )
            return {
                "ok": True,
                "child_requirement_id": child_requirement_id,
                "root_revision": next_revision,
                "node_status": "waiting_children",
                "unlocked_nodes": refreshed["unlocked_nodes"],
                **rolled,
            }

    def request_child_rework(
        self, task_id: str, node_id: str, attempt_id: str, fence: int, worker_id: str,
        child_node_id: str, feedback: str, *, actor: str = "executor",
    ) -> dict[str, Any]:
        """Return a settled child and invalidate only its dependent results."""
        if not feedback.strip():
            raise EngineError("child rework requires feedback", code="invalid_arguments")
        with self.db.transaction() as conn:
            context = self.get_my_requirement_graph_node(
                task_id, node_id, attempt_id, fence, worker_id, actor=actor,
            )
            child = context["child_requirement"]
            target = next((item for item in (child or {}).get("nodes", [])
                           if item["node_id"] == child_node_id), None)
            if not target or target["status"] != "succeeded" or not target["attempt_id"]:
                raise EngineError("expected a succeeded child owned by this parent", code="invalid_graph")
            scoped = self._graph_nodes(conn, task_id, child["requirement_id"])
            reset = {child_node_id}
            while additions := {n["node_id"] for n in scoped
                                if reset.intersection(n["depends_on"])} - reset:
                reset.update(additions)
            if (any(n["kind"] != "agent" or n["status"] != "succeeded"
                    for n in scoped if n["node_id"] in reset)
                    or child != self._graph_child_requirement_snapshot_locked(
                        conn, self._get(task_id), context["node"],
                    )):
                raise EngineError("child changed or rework would affect a gate", code="state_conflict")
            now = now_iso()
            self._finish_graph_attempt_locked(
                conn, task_id, context["node"], context["attempt"], outcome="yielded",
                summary=feedback, verdict=None, finished_at=now,
            )
            conn.execute("UPDATE nodes SET status='waiting_children' WHERE node_id=?", (node_id,))
            conn.execute("UPDATE requirements SET status='running' WHERE requirement_id=?",
                         (child["requirement_id"],))
            conn.executemany("UPDATE nodes SET status='pending' WHERE node_id=?",
                             [(key,) for key in sorted(reset)])
            round_no = 1 + conn.execute(
                "SELECT COUNT(*) FROM task_events WHERE task_id=? "
                "AND event_type='requirement_graph_node_reopened' "
                "AND json_extract(payload_json,'$.source')='parent_rework' "
                "AND json_extract(payload_json,'$.node_id')=?",
                (task_id, child_node_id),
            ).fetchone()[0]
            self.db.add_event(
                task_id, actor, "requirement_graph_node_reopened", feedback,
                {"source": "parent_rework", "node_id": child_node_id,
                 "previous_attempt_id": target["attempt_id"], "previous_status": target["status"],
                 "parent_node_id": node_id, "parent_attempt_id": attempt_id,
                 "rejection_round": round_no, "reset_node_ids": sorted(reset)},
            )
            root_id = context["root_requirement_id"]
            self._sync_requirement_graph_task_result_locked(conn, task_id)
            self._refresh_requirement_graph_locked(conn, task_id, root_id)
            rolled = self._rollup_requirement_graph_locked(conn, self._get(task_id), root_id)
            return {"ok": True, "node_status": "waiting_children", "rejection_round": round_no, **rolled}

    def reclaim_expired_requirement_graph_leases(self, *, as_of=None) -> int:
        """Fence timed-out graph attempts, append their outcome, and retry within task limits."""
        now_value = as_of or now_dt()
        now = iso(now_value) if isinstance(now_value, datetime) else str(now_value)
        reclaimed = 0
        with self.db.transaction() as conn:
            workers = {
                worker["id"]: worker
                for worker in self.db.list_workers(self.settings.lease_seconds, as_of=now_value)
            }
            active_batch_attempts = conn.execute(
                "SELECT attempt.task_id,attempt.node_id,"
                "json_extract(attempt.session_ref_json,'$.worker_id') AS worker_id "
                "FROM attempt_history AS attempt "
                "JOIN requirement_graph_batch_tasks AS batch ON batch.task_id=attempt.task_id "
                "WHERE attempt.outcome='running' AND attempt.lease_expires_at>?",
                (now,),
            ).fetchall()
            for attempt in active_batch_attempts:
                worker = workers.get(attempt["worker_id"])
                if worker is None or not worker["online"]:
                    rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                        attempt["task_id"], conn=conn,
                    )
                    if rollout_id:
                        self._trip_requirement_graph_batch_locked(
                            conn, rollout_id, "worker_heartbeat_lost", [attempt["task_id"]],
                        )
            expired = conn.execute(
                "SELECT attempt_id,task_id,node_id FROM attempt_history "
                "WHERE outcome='running' AND lease_expires_at<=? ORDER BY lease_expires_at,attempt_id",
                (now,),
            ).fetchall()
            for row in expired:
                runtime_row = conn.execute(
                    "SELECT root_requirement_id FROM requirement_graph_runtime WHERE task_id=?",
                    (row["task_id"],),
                ).fetchone()
                if runtime_row is None:
                    continue
                attempt_row = conn.execute(
                    "SELECT * FROM attempt_history WHERE attempt_id=? AND outcome='running'",
                    (row["attempt_id"],),
                ).fetchone()
                node_row = conn.execute("SELECT * FROM nodes WHERE node_id=?", (row["node_id"],)).fetchone()
                if attempt_row is None or node_row is None or node_row["status"] != "running":
                    continue
                attempt = dict(attempt_row)
                attempt["session_ref"] = json.loads(attempt.pop("session_ref_json") or "{}")
                node = self._decode_graph_node(node_row)
                task = self._get(row["task_id"])
                self._finish_graph_attempt_locked(
                    conn, row["task_id"], node, attempt, outcome="lease_expired",
                    summary="lease expired", verdict=None, finished_at=now,
                )
                self._sync_requirement_graph_task_result_locked(conn, row["task_id"])
                failures = conn.execute(
                    "SELECT COUNT(*) FROM attempt_history WHERE node_id=? "
                    "AND outcome IN ('failed','lease_expired')", (row["node_id"],),
                ).fetchone()[0]
                rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(
                    row["task_id"], conn=conn,
                )
                next_status = "failed" if rollout_id else (
                    "pending" if failures <= self._graph_retry_limit(task, node) else "failed"
                )
                if rollout_id:
                    self._trip_requirement_graph_batch_locked(
                        conn, rollout_id, "graph_lease_expired", [row["task_id"]],
                    )
                conn.execute("UPDATE nodes SET status=? WHERE node_id=?", (next_status, row["node_id"]))
                self.db.add_event(
                    row["task_id"], "system", "requirement_graph_lease_expired",
                    f"Node {row['node_id']} lease expired; attempt fenced",
                    {"node_id": row["node_id"], "attempt_id": row["attempt_id"],
                     "next_node_status": next_status},
                )
                root_id = runtime_row["root_requirement_id"]
                self._refresh_requirement_graph_locked(conn, row["task_id"], root_id)
                self._rollup_requirement_graph_locked(conn, self._get(row["task_id"]), root_id)
                reclaimed += 1
        return reclaimed

    def detect_stalled_requirement_graph_attempts(self, *, as_of=None) -> dict[str, int]:
        """Warn on silent live attempts, then hold them with a durable progress checkpoint."""
        now_value = as_of or now_dt()
        now = iso(now_value) if isinstance(now_value, datetime) else str(now_value)
        warning_after = self.settings.requirement_graph_progress_warning_seconds
        block_after = self.settings.requirement_graph_progress_block_seconds
        warned = 0
        blocked = 0
        with self.db.transaction() as conn:
            rows = conn.execute(
                "SELECT attempt.*,runtime.root_requirement_id FROM attempt_history AS attempt "
                "JOIN nodes AS node ON node.node_id=attempt.node_id "
                "JOIN requirement_graph_runtime AS runtime ON runtime.task_id=attempt.task_id "
                "WHERE attempt.outcome='running' AND attempt.lease_expires_at>? "
                "AND node.status='running' ORDER BY attempt.started_at,attempt.attempt_id",
                (now,),
            ).fetchall()
            for row in rows:
                if not row["started_at"]:
                    continue
                latest = conn.execute(
                    "SELECT id,created_at,content FROM task_events WHERE task_id=? "
                    "AND event_type IN (?,?,?) "
                    "AND json_extract(payload_json,'$.node_id')=? "
                    "AND json_extract(payload_json,'$.attempt_id')=? "
                    "ORDER BY created_at DESC,id DESC LIMIT 1",
                    (row["task_id"], EventType.PROGRESS.value, EventType.ATTACHMENT_ADDED.value,
                     "requirement_graph_external_result_submitted", row["node_id"], row["attempt_id"]),
                ).fetchone()
                checkpoint_at = latest["created_at"] if latest else row["started_at"]
                try:
                    last_activity = datetime.fromisoformat(checkpoint_at.replace("Z", "+00:00"))
                    current = datetime.fromisoformat(now.replace("Z", "+00:00"))
                except (TypeError, ValueError):
                    continue
                idle_seconds = max(0.0, (current - last_activity).total_seconds())
                if idle_seconds < warning_after:
                    continue
                checkpoint = {
                    "attempt_id": row["attempt_id"],
                    "fence": row["ordinal"],
                    "started_at": row["started_at"],
                    "last_progress_at": latest["created_at"] if latest else None,
                    "last_progress_message": _normalize_progress(latest["content"], 500) if latest else None,
                    "idle_seconds": int(idle_seconds),
                }
                warning_exists = conn.execute(
                    "SELECT 1 FROM task_events WHERE task_id=? "
                    "AND event_type='requirement_graph_node_stall_warning' AND id>? "
                    "AND json_extract(payload_json,'$.attempt_id')=? LIMIT 1",
                    (row["task_id"], latest["id"] if latest else 0, row["attempt_id"]),
                ).fetchone()
                if warning_exists is None:
                    self.db.add_event(
                        row["task_id"], "system", "requirement_graph_node_stall_warning",
                        f"Node {row['node_id']} has made no reported progress for {int(idle_seconds)} seconds",
                        {"node_id": row["node_id"], **checkpoint,
                         "warning_after_seconds": warning_after},
                        created_at=now,
                    )
                    warned += 1
                if idle_seconds < block_after:
                    continue
                attempt = dict(row)
                attempt["session_ref"] = json.loads(attempt.pop("session_ref_json") or "{}")
                node_row = conn.execute(
                    "SELECT * FROM nodes WHERE task_id=? AND node_id=?",
                    (row["task_id"], row["node_id"]),
                ).fetchone()
                if node_row is None:
                    continue
                node = self._decode_graph_node(node_row)
                summary = (
                    f"No progress was reported for {int(idle_seconds)} seconds. "
                    "Execution is held for a human decision.\n"
                    f"Checkpoint: last progress at {checkpoint['last_progress_at'] or 'attempt start'}.\n"
                    f"Last progress: {checkpoint['last_progress_message'] or '[no progress report]'}"
                )
                self._finish_graph_attempt_locked(
                    conn, row["task_id"], node, attempt, outcome="blocked",
                    summary=summary, verdict="blocked", finished_at=now,
                )
                conn.execute(
                    "UPDATE nodes SET status='in_review' WHERE task_id=? AND node_id=? "
                    "AND status='running'",
                    (row["task_id"], row["node_id"]),
                )
                question = (
                    f"Node {row['node_id']} stopped after {int(idle_seconds)} seconds without "
                    "reported progress. The last progress checkpoint is available in the Node result."
                )
                self.db.update_task(
                    row["task_id"], blocking_question=question, needs_human=True,
                )
                self.db.add_event(
                    row["task_id"], "system", "requirement_graph_node_stall_blocked",
                    question,
                    {"node_id": row["node_id"], **checkpoint,
                     "block_after_seconds": block_after},
                    created_at=now,
                )
                root_id = row["root_requirement_id"]
                self._sync_requirement_graph_task_result_locked(conn, row["task_id"])
                self._refresh_requirement_graph_locked(conn, row["task_id"], root_id)
                self._rollup_requirement_graph_locked(conn, self._get(row["task_id"]), root_id)
                blocked += 1
        return {"warned": warned, "blocked": blocked}

    def _verify_external_release_ancestor_inputs_locked(
        self, conn, task: dict[str, Any], graph: RequirementGraph, release: GraphNode,
    ) -> None:
        """Compare each consumer's own frozen input to its live writer attempts."""
        by_id = {node.node_id: node for node in graph.nodes}
        latest: dict[str, GraphAttemptHistory] = {}
        for attempt in graph.attempt_history:
            prior = latest.get(attempt.node_id)
            if prior is None or prior.ordinal < attempt.ordinal:
                latest[attempt.node_id] = attempt

        # A release without a checkout still depends on both sides of a join.
        visited: set[str] = set()
        pending = list(release.depends_on)
        while pending:
            node_id = pending.pop()
            if node_id in visited:
                continue
            visited.add(node_id)
            node = by_id[node_id]
            pending.extend(node.depends_on)
            attempt = latest.get(node_id)
            if (not attempt or attempt.outcome != "completed"
                    or ((node.kind == "approval" or node.require_verdict) and attempt.verdict != "approved")):
                raise EngineError(f"missing successful attempt for {node.node_key}", code="missing_code_input")
            contract = node.model_dump(mode="json")
            expected = self._resolve_graph_deliveries_locked(conn, task, contract)
            ref = attempt.session_ref
            if (ref.get("upstream_artifacts", []) != expected
                    or ("current_delivery" in ref
                        and ref["current_delivery"] != self._graph_current_delivery(expected))):
                raise EngineError(f"stale or missing delivery binding for {node.node_key}",
                                  code="stale_code_input")
            execution = ref.get("execution_session_ref")
            if expected and node.kind == "agent" and (
                not isinstance(execution, dict)
                or self._graph_checkout_error(contract, ref, "completed", execution, "")
            ):
                raise EngineError(f"missing checkout verification for {node.node_key}",
                                  code="stale_code_input")
        if any(n.publishes_code and n.node_id not in visited for n in graph.nodes):
            raise EngineError("release must depend on the code producer", code="missing_code_input")

    def _release_context_locked(self, conn, task_id: str, node_id: str) -> dict[str, Any]:
        task, runtime = self._require_graph_runtime(conn, task_id)
        graph = self._load_requirement_graph(conn, task_id)
        root = graph.requirements[0]
        node = next((n for n in graph.nodes if n.node_id == node_id), None)
        if (task.get("parent_id") or not task.get("repo") or len(graph.requirements) != 1
                or root.requirement_id != runtime["root_requirement_id"]
                or (root.status, task["status"]) not in {
                    ("needs_review", "blocked"), ("needs_review", "in_review")}
                or not task["needs_human"] or task.get("locked_by_worker_id")
                or any(a.outcome == "running" for a in graph.attempt_history)
                or any(n.status in {"running", "waiting_children"} for n in graph.nodes)
                or not node or node.kind != "agent" or node.required_gate or node.require_verdict
                or node.can_expand or node.require_code_delivery
                or node.status not in {"blocked", "in_review"}
                or any(node_id in n.depends_on for n in graph.nodes)):
            raise EngineError("expected a held, idle release leaf on a root graph", code="state_conflict")
        actions = set(node.required_permissions) & RELEASE_PERMISSIONS
        plan_intent = task.get("plan", {}).get("release")
        intent = ReleaseIntent.model_validate(plan_intent) if plan_intent else None
        historical = historical_release_leaf(task_id, graph, node_id)
        if historical:
            actions.add("deploy")
            if actions != {"deploy"}:
                raise EngineError("registered legacy release permissions changed", code="state_conflict")
            release_scope = {
                "operation": "execute", "target_branch": target_base(task),
                "environment": "osaka-production",
            }
        elif (not actions or node.execution_mode != "interactive" or node.workspace_policy != "none"
              or node.permission_mode != "readonly"):
            raise EngineError("not a declared or reviewed release Node", code="forbidden")
        else:
            if intent is None:
                raise EngineError(
                    "unscoped legacy release requires an explicit trusted migration scope",
                    code="release_scope_required", field="release",
                    context={"node_key": node.node_key, "actions": sorted(actions)},
                )
            if intent.node_key != node.node_key:
                raise EngineError("release scope names a different Node", code="release_scope_required")
            self._require_release_scope(node.node_key, actions, intent)
            if intent.target_branch and intent.target_branch != target_base(task):
                raise EngineError("release target branch changed", code="state_conflict")
            release_scope = intent.model_dump()
        blocker = None
        if (any(n.node_id != node_id and n.status != "succeeded" for n in graph.nodes)
                or any(d.required and d.status != "satisfied" for d in graph.deliverables)):
            blocker = "state_conflict"
        else:
            try:
                self._verify_external_release_ancestor_inputs_locked(conn, task, graph, node)
            except EngineError as exc:
                # Supersession remains possible without claiming successful acceptance.
                blocker = exc.code
        repo = self.github.repository(task["repo"])
        base = target_base(task)
        snapshot = {
            "runtime": runtime, "graph": graph.model_dump(mode="json"),
            "repository": repo, "base": base, "node_id": node_id,
            "release_scope": release_scope,
            "task": {k: task.get(k) for k in (
                "id", "repo", "title", "description", "acceptance_criteria", "integration_branch",
                "status_revision", "status", "blocking_question", "updated_at", "result_summary", "plan",
            )},
        }
        return {
            "task_id": task_id, "node_id": node_id, "root_requirement_id": root.requirement_id,
            "context_digest": manifest_digest(snapshot), "repository": repo, "base": base,
            "actions": sorted(actions), "task_status": task["status"], "root_status": root.status,
            "node_statuses": {n.node_id: n.status for n in graph.nodes},
            "can_accept": blocker is None, "accept_blocker": blocker,
            "target_branch": release_scope["target_branch"],
            "environment": release_scope["environment"],
        }

    def external_release_context(self, task_id: str, node_id: str) -> dict[str, Any]:
        with self.db.read_snapshot():
            return self._release_context_locked(self.db._conn, task_id, node_id)

    def _check_external_release_locked(
        self, conn, task_id: str, record: ExternalReleaseRecord,
    ) -> dict[str, Any]:
        context = self._release_context_locked(conn, task_id, record.node_id)
        if context["context_digest"] != record.context_digest:
            raise EngineError("stale release context", code="state_conflict")
        if "deploy" in context["actions"]:
            if not record.deployed_sha or not record.environment or not record.deployment_version:
                raise EngineError("deployment environment and commit evidence required", code="invalid_arguments")
            if record.environment != context["environment"]:
                raise EngineError("deployment environment does not match frozen release scope",
                                  code="invalid_evidence")
        elif record.environment or record.deployed_sha or record.deployment_version:
            raise EngineError("deployment evidence is outside the declared release scope",
                              code="invalid_evidence")
        task = self._get(task_id)
        branches = {f"agent/{task_id}", f"agent/{task_id}-integration"}
        if record.decision == "accept":
            if not context["can_accept"]:
                raise EngineError("unsettled work or stale inputs prevent acceptance", code=context["accept_blocker"])
            deliveries = self._current_graph_code_deliveries_locked(conn, task)
            if deliveries:
                if len(deliveries) != 1 or deliveries[0]["commit_sha"] != record.head_sha:
                    raise EngineError("release does not match current delivery", code="state_conflict")
                branches = {deliveries[0]["branch_name"]}
        elif record.head_branch not in branches:
            branches = {
                item["branch_name"] for item in self._current_graph_code_deliveries_locked(conn, task)
                if item["commit_sha"] == record.head_sha
            }
        if record.head_branch not in branches or record.head_branch == context["base"]:
            raise EngineError("PR head is not owned by this task", code="forbidden")
        # An attachment is evidence only in conjunction with the independent
        # admin attestation. A worker cannot attest to its own uploaded report.
        source = conn.execute(
            "SELECT a.node_id,a.attempt_id,a.size_bytes FROM artifacts a "
            "JOIN tasks t ON t.id=a.task_id JOIN nodes n ON n.node_id=a.node_id "
            "JOIN attempt_history h ON h.attempt_id=a.attempt_id AND h.node_id=n.node_id "
            "WHERE a.task_id=? AND a.artifact_id=? AND a.sha256=? AND t.repo=? "
            "AND n.task_id=t.id AND h.task_id=t.id AND t.status IN ('in_review','done') "
            "AND a.legacy=0 AND n.status='succeeded' AND h.outcome='completed' "
            "AND NOT EXISTS (SELECT 1 FROM attempt_history newer WHERE newer.node_id=n.node_id "
            "AND newer.ordinal>h.ordinal)",
            (record.evidence_task_id, record.attachment_id, record.attachment_sha256, task["repo"]),
        ).fetchone()
        if not source:
            raise EngineError("expected current same-repository Node evidence", code="invalid_evidence")
        try:
            meta, data = self.attachments.read(record.evidence_task_id, record.attachment_id,
                                               0, source["size_bytes"] + 1)
        except (OSError, ValueError):
            raise EngineError("release attachment unavailable", code="invalid_evidence") from None
        if (not data or len(data) != source["size_bytes"] or len(data) != meta["size_bytes"]
                or meta["sha256"] != record.attachment_sha256
                or hashlib.sha256(data).hexdigest() != record.attachment_sha256):
            raise EngineError("release attachment changed", code="invalid_evidence")
        if not record.matches_report(data, self.github.pr_url(context["repository"], record.pr_number)):
            raise EngineError("release identifiers missing from report", code="invalid_evidence")
        return {**context, "evidence_source": dict(source)}

    def attest_external_release(
        self, task_id: str, record: ExternalReleaseRecord, *, actor: str,
    ) -> dict[str, Any]:
        self._require_authenticated_human_actor(actor)
        with self.db.transaction() as conn:
            context = self._check_external_release_locked(conn, task_id, record)
            event_id = self.db.add_event(
                task_id, actor, "external_release_attested", record.reason,
                {"record": record.model_dump(), "context": context},
            )
            return {"task_id": task_id, "attestation_id": event_id, "context": context}

    def close_external_release(
        self, task_id: str, attestation_id: int, *, actor: str,
    ) -> dict[str, Any]:
        """Verify GitHub outside the write lock, then consume only the latest admin decision."""
        if actor != "muse":
            raise EngineError("external release closure is Muse-only", code="forbidden")

        def read_attestation(conn) -> tuple[ExternalReleaseRecord, dict[str, Any]]:
            latest = conn.execute(
                "SELECT MAX(id) FROM task_events WHERE task_id=? AND event_type='external_release_attested' "
                "AND actor='admin'", (task_id,),
            ).fetchone()[0]
            if latest != attestation_id:
                raise EngineError("missing or superseded admin attestation", code="forbidden")
            event = self.db.get_event(task_id, attestation_id)
            if not self._delegated_evidence_is_fresh({"verified_at": event["created_at"]}):
                raise EngineError("external release attestation expired; recheck and attest again",
                                  code="state_conflict")
            payload = event["payload"]
            record = ExternalReleaseRecord.model_validate(payload["record"])
            context = self._check_external_release_locked(conn, task_id, record)
            if context != payload["context"]:
                raise EngineError("release evidence changed", code="state_conflict")
            return record, context

        with self.db.read_snapshot():
            record, context = read_attestation(self.db._conn)
        verified_at = now_iso()
        try:
            pr = self.github.verify_release(
                context["repository"], record.pr_number, record.head_branch, context["base"],
                record.head_sha, record.merge_sha, record.deployed_sha,
            )
        except GitHubError as exc:
            raise EngineError(f"release PR verification failed: {exc}", code="pr_not_merged") from None
        with self.db.transaction() as conn:
            if (read_attestation(conn) != (record, context)
                    or not self._delegated_evidence_is_fresh({"verified_at": verified_at})):
                raise EngineError("stale external release verification", code="state_conflict")
            accepted = record.decision == "accept"
            summary = (f"External release {record.decision} · {pr.url} @ {record.merge_sha}"
                       f" · {record.deployment_version or 'merge only'}\n{record.reason}")
            conn.execute("UPDATE nodes SET status=? WHERE task_id=? AND node_id=?",
                         ("succeeded" if accepted else "skipped", task_id, record.node_id))
            conn.execute(
                "INSERT INTO result_summaries(summary_id,task_id,requirement_id,node_id,"
                "input_version,outcome,summary,created_at) VALUES (?,?,?,?,?,?,?,?)",
                (uuid4().hex, task_id, context["root_requirement_id"], record.node_id,
                 record.context_digest, "external_release", summary, now_iso()),
            )
            self._sync_requirement_graph_task_result_locked(conn, task_id)
            task = self._get(task_id)
            if accepted:
                self.db.update_task(task_id, blocking_question=None)
                self._rollup_requirement_graph_locked(conn, task, context["root_requirement_id"])
                self._accept_graph_locked(conn, task_id, summary="", actor=actor, attestation_id=attestation_id)
            else:
                # External work can supersede a rejected graph. Never fabricate
                # a successful review, release approval or worker attempt.
                self._cancel_requirement_graph_locked(conn, task, summary, actor)
            state = self.get_requirement_graph_state(task_id)
            result = {
                "task_id": task_id, "node_id": record.node_id, "attestation_id": attestation_id,
                "decision": record.decision, "root_status": state["root_status"],
                "task_status": state["task_status"], "pr_url": pr.url, "verified_at": verified_at,
                "node_statuses": {n["node_id"]: n["status"] for n in state["graph"]["nodes"]},
            }
            self.db.add_event(task_id, actor, "external_release_closed", summary,
                              {**result, "before": context, "record": record.model_dump()})
            return result

    def accept_requirement_graph(self, task_id: str, note: str = "", *, actor: str = "admin") -> dict[str, Any]:
        """Record final human acceptance after all graph Nodes have settled."""
        with self.db.transaction() as conn:
            self._require_authenticated_human_actor(actor)
            return self._accept_graph_locked(conn, task_id, summary=note, actor=actor)

    def _accept_graph_locked(
        self, conn, task_id: str, *, summary: str, actor: str, attestation_id: int | None = None,
    ) -> dict[str, Any]:
        task, runtime = self._require_graph_runtime(conn, task_id)
        root = conn.execute(
            "SELECT status FROM requirements WHERE requirement_id=?",
            (runtime["root_requirement_id"],),
        ).fetchone()
        if root is None or root["status"] != "awaiting_acceptance":
            raise EngineError("Requirement graph is not awaiting final acceptance", code="state_conflict")
        if task["status"] != TaskStatus.IN_REVIEW.value:
            raise EngineError("task is not awaiting graph acceptance", code="state_conflict")
        conn.execute(
            "UPDATE requirements SET status='succeeded' WHERE requirement_id=?",
            (runtime["root_requirement_id"],),
        )
        self.db.update_task(
            task_id, status=TaskStatus.DONE.value, finished_at=now_iso(),
            needs_human=False, result_summary=summary or task.get("result_summary"),
        )
        self.db.add_event(
            task_id, actor, EventType.COMPLETED, summary or "Requirement graph accepted",
            {"root_requirement_id": runtime["root_requirement_id"],
             "verdict": "approved", "execution_owner": "requirement_graph",
             **({"attestation_id": attestation_id} if attestation_id else {})},
        )
        self.cleanup.mark_terminal(task_id)
        return self._get(task_id)

    def decide_requirement_graph_approval(
        self,
        task_id: str,
        node_id: str,
        *,
        approved: bool,
        note: str = "",
        actor: str = "admin",
        authorized_by: str | None = None,
        authorization_quote: str | None = None,
        authorization_at: str | datetime | None = None,
        authorization_id: str | None = None,
        expected_context_digest: str | None = None,
    ) -> dict[str, Any]:
        """Record a Dashboard human verdict or a fully attributed Muse delegation."""
        delegated = actor == "muse"
        if delegated:
            if not isinstance(authorized_by, str) or authorized_by.strip() != "Ning":
                raise EngineError("authorized_by must identify the authorized owner Ning",
                                  code="invalid_arguments", field="authorized_by")
            if not isinstance(authorization_quote, str) or not authorization_quote.strip():
                raise EngineError("authorization_quote is required for delegated approval",
                                  code="invalid_arguments", field="authorization_quote")
            if not isinstance(authorization_id, str) or not authorization_id.strip():
                raise EngineError("authorization_id is required for delegated approval",
                                  code="invalid_arguments", field="authorization_id")
            if (not isinstance(expected_context_digest, str)
                    or re.fullmatch(r"[0-9a-f]{64}", expected_context_digest) is None):
                raise EngineError("expected_context_digest must be a SHA-256 approval context",
                                  code="invalid_arguments", field="expected_context_digest")
            try:
                parsed_authorization_at = (
                    authorization_at if isinstance(authorization_at, datetime)
                    else datetime.fromisoformat(str(authorization_at).replace("Z", "+00:00"))
                )
            except (TypeError, ValueError) as exc:
                raise EngineError("authorization_at must be an ISO-8601 timestamp with timezone",
                                  code="invalid_arguments", field="authorization_at") from exc
            if (parsed_authorization_at.tzinfo is None
                    or parsed_authorization_at.utcoffset() is None):
                raise EngineError("authorization_at must include a timezone",
                                  code="invalid_arguments", field="authorization_at")
            if parsed_authorization_at > datetime.now().astimezone():
                raise EngineError("authorization_at cannot be in the future",
                                  code="invalid_arguments", field="authorization_at")
            if not isinstance(note, str) or not note.strip():
                raise EngineError("note is required for delegated approval",
                                  code="invalid_arguments", field="note")
            authorized_by = authorized_by.strip()
            normalized_authorization_at = parsed_authorization_at.isoformat()
        else:
            if any(value is not None for value in (
                authorized_by, authorization_quote, authorization_at, authorization_id,
                expected_context_digest,
            )):
                raise EngineError("delegated authorization fields require the Muse actor",
                                  code="invalid_arguments")
            self._require_authenticated_human_actor(actor)
        if not approved and not note.strip():
            raise EngineError("rejection feedback is required", code="invalid_arguments", field="note")
        now = now_iso()
        verdict = "approved" if approved else "changes_requested"
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            row = conn.execute(
                "SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task_id, node_id)
            ).fetchone()
            if row is None:
                raise EngineError(f"Node {node_id} not found", code="not_found")
            node = self._graph_node_with_dependencies(conn, row)
            if node["kind"] != "approval" or not node["required_gate"]:
                raise EngineError("human verdicts are only allowed for required approval Nodes",
                                  code="forbidden")
            if node["status"] != "in_review":
                raise EngineError("approval Node is not waiting for a human verdict",
                                  code="state_conflict")
            graph = self._load_requirement_graph(conn, task_id)
            root = next(
                item for item in graph.requirements
                if item.requirement_id == runtime["root_requirement_id"]
            )
            approval_context = self._graph_approval_context_locked(conn, task, root, node)
            if approval_context is None:
                raise EngineError("approval Node has no active decision context", code="state_conflict")
            if delegated:
                if conn.execute(
                    "SELECT 1 FROM task_events WHERE json_extract(payload_json,'$.authorization_id')=? "
                    "LIMIT 1", (authorization_id.strip(),),
                ).fetchone():
                    raise EngineError("delegated authorization has already been consumed",
                                      code="authorization_replayed")
                if approval_context["context_digest"] != expected_context_digest:
                    raise EngineError("approval context changed; reread the current gate before deciding",
                                      code="approval_context_stale")
            try:
                upstream = self._resolve_graph_deliveries_locked(conn, task, node)
            except EngineError as exc:
                self._block_graph_code_input_locked(conn, node, exc)
                rolled = self._rollup_requirement_graph_locked(conn, task, runtime["root_requirement_id"])
                return {"task": self._get(task_id), "node_id": node_id,
                        "verdict": "blocked", "reason": exc.code, **rolled}
            current_delivery = self._graph_current_delivery(upstream)
            previous = conn.execute(
                "SELECT attempt_id,ordinal FROM attempt_history WHERE node_id=? "
                "ORDER BY ordinal DESC LIMIT 1", (node_id,),
            ).fetchone()
            ordinal = (previous["ordinal"] if previous else 0) + 1
            attempt_id = uuid4().hex
            requirement = conn.execute(
                "SELECT manifest_sha256 FROM requirements WHERE requirement_id=?",
                (node["requirement_id"],),
            ).fetchone()
            attempt = {
                "attempt_id": attempt_id,
                "ordinal": ordinal,
                "input_digest": self._graph_node_input_digest(
                    requirement["manifest_sha256"], node, upstream_artifacts=upstream,
                    approval_context_digest=(
                        approval_context["context_digest"] if delegated else None
                    ),
                    current_delivery=current_delivery,
                ),
                "session_ref": (
                    {"actor": "muse", "delegated": True,
                     "authorized_by": authorized_by,
                     "authorization_quote": authorization_quote,
                     "authorization_at": normalized_authorization_at,
                     "authorization_id": authorization_id.strip(),
                     "authorization_context_digest": approval_context["context_digest"],
                     "note": note}
                    if delegated else
                    {"actor": actor,
                     "human_principal_source": "authenticated_dashboard_session"}
                ),
            }
            attempt["session_ref"]["current_delivery"] = current_delivery
            if upstream:
                attempt["session_ref"]["upstream_artifacts"] = upstream
            conn.execute(
                "INSERT INTO attempt_history(attempt_id,task_id,requirement_id,node_id,ordinal,"
                "owner_kind,owner_id,executor,started_at,lease_expires_at,outcome,verdict,"
                "input_digest,previous_attempt_id,session_ref_json,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,NULL,'running',NULL,?,?,?,?)",
                (attempt_id, task_id, node["requirement_id"], node_id, ordinal,
                 "orchestrator" if delegated else "human",
                 "muse" if delegated else "human-ning",
                 "muse" if delegated else "human", now, attempt["input_digest"],
                 previous["attempt_id"] if previous else None,
                 canonical_json(attempt["session_ref"]), now),
            )
            self._finish_graph_attempt_locked(
                conn, task_id, node, attempt,
                outcome="completed" if approved else "rejected",
                summary=note or "approval accepted", verdict=verdict, finished_at=now,
            )
            self._sync_requirement_graph_task_result_locked(conn, task_id)
            if approved:
                conn.execute("UPDATE nodes SET status='succeeded' WHERE node_id=?", (node_id,))
                event_type = (
                    "requirement_graph_approval_delegated_accepted" if delegated
                    else "requirement_graph_approval_accepted"
                )
            else:
                rejections = conn.execute(
                    "SELECT COUNT(*) FROM attempt_history WHERE node_id=? AND outcome='rejected'",
                    (node_id,),
                ).fetchone()[0]
                target_id = node.get("on_reject")
                rework_snapshot: dict[str, Any] = {}
                if (not target_id or target_id == "needs_human"
                        or (not node.get("split_retry_policy") and rejections > node["max_reject_rounds"])):
                    conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?", (node_id,))
                elif target_id == node_id:
                    rework_snapshot = self._graph_rework_target_snapshot_locked(
                        conn, task_id, target_id, node_id, attempt_id, "in_review",
                    )
                    conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (node_id,))
                else:
                    target = conn.execute(
                        "SELECT status FROM nodes WHERE task_id=? AND node_id=?",
                        (task_id, target_id),
                    ).fetchone()
                    if target is None or target["status"] in {
                        "running", "waiting_children", "in_review", "blocked", "cancelled",
                    }:
                        conn.execute("UPDATE nodes SET status='blocked' WHERE node_id=?", (node_id,))
                    else:
                        rework_snapshot = self._graph_rework_target_snapshot_locked(
                            conn, task_id, target_id, node_id, attempt_id, target["status"],
                        )
                        conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (node_id,))
                        conn.execute("UPDATE nodes SET status='pending' WHERE node_id=?", (target_id,))
                event_type = (
                    "requirement_graph_approval_rejected"
                )
            event_payload = {
                "node_id": node_id, "attempt_id": attempt_id, "verdict": verdict,
                "upstream_artifacts": upstream, "input_digest": attempt["input_digest"],
                "rejection_round": None if approved else rejections,
                "max_reject_rounds": None if approved or node["split_retry_policy"] else node["max_reject_rounds"],
                **({} if approved else rework_snapshot),
                "on_reject": None if approved else node.get("on_reject"),
            }
            if delegated:
                event_payload.update({
                    "delegated": True,
                    "authorized_by": authorized_by,
                    "authorization_quote": authorization_quote,
                    "authorization_at": normalized_authorization_at,
                    "authorization_id": authorization_id.strip(),
                    "context_digest": approval_context["context_digest"],
                    "note": note,
                    "operator": "muse",
                })
            self.db.add_event(
                task_id, actor, event_type, note or "approval Node accepted",
                event_payload,
            )
            self._refresh_requirement_graph_locked(conn, task_id, runtime["root_requirement_id"])
            result = self._rollup_requirement_graph_locked(
                conn, self._get(task_id), runtime["root_requirement_id"],
            )
            return {"task": self._get(task_id), "node_id": node_id,
                    "attempt_id": attempt_id, "verdict": verdict,
                    **({"authorization_id": authorization_id.strip(),
                        "context_digest": approval_context["context_digest"]} if delegated else {}),
                    **result}

    def _cancel_requirement_graph_locked(
        self, conn, task: dict[str, Any], reason: str, actor: str,
    ) -> dict[str, Any]:
        runtime = conn.execute(
            "SELECT root_requirement_id FROM requirement_graph_runtime WHERE task_id=?",
            (task["id"],),
        ).fetchone()
        if runtime is None:
            raise EngineError("task has no active Requirement graph", code="graph_not_active")
        now = now_iso()
        conn.execute(
            "UPDATE attempt_history SET outcome='cancelled',finished_at=? WHERE task_id=? AND outcome='running'",
            (now, task["id"]),
        )
        conn.execute(
            "UPDATE nodes SET status='cancelled' WHERE task_id=? AND status NOT IN ('succeeded','skipped')",
            (task["id"],),
        )
        conn.execute(
            "UPDATE requirements SET status='cancelled' WHERE task_id=? AND status!='succeeded'",
            (task["id"],),
        )
        updated = self.db.update_task(
            task["id"], status=TaskStatus.CANCELLED.value, finished_at=now,
            locked_by_worker_id=None, lease_expires_at=None, needs_human=False,
            blocking_question=None,
        )
        self.db.add_event(
            task["id"], actor, EventType.CANCELLED, reason or "cancelled",
            {"root_requirement_id": runtime["root_requirement_id"],
             "execution_owner": "requirement_graph"},
        )
        self.cleanup.mark_terminal(task["id"])
        self.notifier.maybe_enqueue_for_task(updated, "cancelled")
        return updated

    def claim(
        self, worker_id: str, capabilities: list[str],
        *, available_executors: list[str] | None = None,
        finalize_push_check: bool = False,
    ) -> dict[str, Any] | None:
        validated_assignments: dict[tuple[str, str], dict[str, Any]] = {}
        assignment_registry: dict[str, Any] | None = None
        reserved_by_worker = 0
        reserved_by_worker_executor: dict[str, int] = {}
        dispatch_conflict = None

        def eligible(task: dict[str, Any]) -> bool:
            nonlocal assignment_registry, dispatch_conflict
            if self._has_requirement_graph(task["id"]):
                return False
            try:
                self._preflight_dispatch(task, dispatch=True)
            except EngineError as exc:
                # A stale legacy order must not starve unrelated queued work.
                dispatch_conflict = exc
                return False
            if task["stage_executor"] == "dot":
                return False  # Push nodes claim only a fenced, explicit dispatch.
            if not self._claimable_stage(task):
                return False
            executor = task["stage_executor"]
            if not executor or executor == "auto":
                executor = next((name for name in ("codex", "antigravity")
                                 if name in executor_capabilities), None)
            # Pull/fallback claims have no independently authenticated human
            # principal. Never let them execute a human-only stage, even when
            # project auto-assignment is disabled.
            if set(task_stage(task).required_permissions) & HUMAN_ONLY_PERMISSION_ATOMS:
                return False
            if available_executors is not None and executor not in available_executors:
                return False
            assignment = None
            if (self.settings.agent_registry_enabled
                    and self.db.auto_assignment.is_enabled(task.get("repo") or "_none")):
                if assignment_registry is None:
                    assignment_registry = self.db.agent_registry.snapshot()
                assignment = self.db.auto_assignment.get_assignment(
                    task["id"], task["current_stage"],
                )
                if not self._auto_assignment_claim_allowed(
                    task,
                    assignment,
                    worker_id=worker_id,
                    worker=worker,
                    executor=executor,
                    registry=assignment_registry,
                ):
                    return False
                validated_assignments[(task["id"], task["current_stage"])] = assignment
            if worker:
                current_worker_load = sum(running.values()) + reserved_by_worker
                current_executor_load = (
                    running.get(executor, 0) + reserved_by_worker_executor.get(executor, 0)
                )
                worker_limit = worker["max_concurrency"]
                executor_limit = worker["executor_concurrency"].get(executor)
                uses_reserved_slot = assignment is not None
                if worker_limit is not None and (
                    current_worker_load > worker_limit if uses_reserved_slot
                    else current_worker_load >= worker_limit
                ):
                    return False
                if executor_limit is not None and (
                    current_executor_load > executor_limit if uses_reserved_slot
                    else current_executor_load >= executor_limit
                ):
                    full_executors[executor] = (current_executor_load, executor_limit)
                    return False
            return True

        with self.db.transaction():
            # The outer BEGIN IMMEDIATE fences quota reads and the claim write,
            # including claims arriving through other Hub database connections.
            worker = next((w for w in self.db.list_workers() if w["id"] == worker_id), None)
            if worker and worker["node_kind"] == "push_mcp":
                raise EngineError("push nodes must fetch an assigned dispatch")
            # Unregistered clients retain the legacy claim contract. Registered
            # workers without executor limits share only max_concurrency.
            executor_capabilities = worker["capabilities"] if worker else capabilities
            running = self.db.running_counts_by_executor(worker_id, executor_capabilities)
            total = sum(running.values())
            if worker and total >= worker["max_concurrency"]:
                raise EngineError(
                    f"worker {worker_id} capacity exhausted: running={total}, "
                    f"max_concurrency={worker['max_concurrency']}",
                    code="worker_capacity_exceeded",
                )
            if worker and self.settings.agent_registry_enabled:
                enabled_projects = {
                    setting["project_id"] for setting in self.db.auto_assignment.list_projects()
                    if setting["enabled"]
                }
                for assignment in self.db.auto_assignment.active_assignments(as_of=now_iso()):
                    if (assignment["project_id"] not in enabled_projects
                            or assignment["worker_id"] != worker_id
                            or assignment["executor"] == "human"):
                        continue
                    reserved_task = self.db.get_task(assignment["task_id"])
                    if (not reserved_task or reserved_task["status"] != TaskStatus.QUEUED.value
                            or reserved_task["current_stage"] != assignment["stage"]):
                        continue
                    reserved_by_worker += 1
                    executor_name = assignment["executor"]
                    reserved_by_worker_executor[executor_name] = (
                        reserved_by_worker_executor.get(executor_name, 0) + 1
                    )
            full_executors: dict[str, tuple[int, int]] = {}
            task = self.db.claim_next_task(
                worker_id, capabilities, self.settings.lease_seconds,
                eligible=eligible,
            )
            if task is None:
                if dispatch_conflict:
                    raise dispatch_conflict
                if full_executors:
                    detail = "; ".join(
                        f"{executor}: running={count}, executor_concurrency={limit}"
                        for executor, (count, limit) in sorted(full_executors.items())
                    )
                    raise EngineError(
                        f"worker {worker_id} executor capacity exhausted: {detail}",
                        code="executor_capacity_exceeded",
                    )
                return None
            stage = task["current_stage"]
            # Remember which worker ran this stage -> affinity for resume/rework,
            # and issue a fresh per-claim attempt id across all workflows.
            refs = self._merge_session_ref(
                task,
                stage,
                {
                    "worker_id": worker_id,
                    "claim_id": uuid4().hex,
                    "executor": task["stage_executor"],
                    # Negotiated per attempt so rolling upgrades preserve old
                    # workers and remote executors that own their own checkout.
                    "push_check_required": bool(
                        finalize_push_check and task.get("repo")
                        and task["permission_mode"] == "workspace-write"
                        and task["stage_executor"] != "cue"
                    ),
                    "pending_submission": None,
                    "attachment_ids_before": [a["id"] for a in self.list_attachments(task["id"])],
                },
            )
            if task["workflow_type"] == WorkflowType.DESIGN_FIRST.value:
                if stage == "design":
                    refs["design"].setdefault("attachment_ids_before", [
                        a["id"] for a in self.list_attachments(task["id"])
                    ])
            claim_id = refs[stage]["claim_id"]
            history = list(task["stage_history"])
            policy = task_stage(task)
            attempt = {"stage": stage, "attempt_id": claim_id, "worker_id": worker_id,
                       "executor": task["stage_executor"], "role": policy.role,
                       "model": task["model"], "effort": task["effort"],
                       "required_capabilities": policy.required_capabilities,
                       "stage_config": policy.model_dump(),
                       "started_at": now_iso(), "outcome": "running"}
            if self.settings.agent_registry_enabled:
                try:
                    attempt.update(self.db.agent_registry.attempt_audit_fields(
                        worker_id=worker_id,
                        executor=task["stage_executor"],
                        project_id=task.get("repo"),
                        required_permissions=policy.required_permissions,
                        session_permissions_max=policy.session_permissions_max,
                        required_capabilities=policy.required_capabilities,
                    ))
                except Exception:  # noqa: BLE001 - audit must not block a legacy claim
                    log.exception("Agent registry claim audit failed for task %s", task["id"])
            history.append(attempt)
            updated = self.db.update_task(
                task["id"],
                session_refs=refs,
                stage_history=history,
                agent_seen_at=None,
                last_agent_activity_at=None,
            )
            assignment = validated_assignments.get((task["id"], stage))
            if assignment and not self.db.auto_assignment.mark_claimed(
                task_id=task["id"],
                stage=stage,
                worker_id=worker_id,
                lease_token=assignment["claim_token"],
                attempt_id=claim_id,
                lease_expires_at=updated["lease_expires_at"],
            ):
                raise EngineError("automatic assignment lease expired before claim", code="state_conflict")
            self._transition_event(
                task["id"], f"worker:{worker_id}", EventType.CLAIMED,
                f"claimed by {worker_id} (stage={stage})", {"attempt_id": claim_id},
                before={**task, "status": TaskStatus.QUEUED.value, "locked_by_worker_id": None},
            )
            return updated

    @staticmethod
    def _auto_assignment_claim_allowed(
        task: dict[str, Any],
        assignment: dict[str, Any] | None,
        *,
        worker_id: str,
        worker: dict[str, Any] | None,
        executor: str,
        registry: dict[str, Any],
    ) -> bool:
        if not assignment or assignment["status"] != "assigned":
            return False
        if (assignment["worker_id"] != worker_id or assignment["executor"] != executor
                or not assignment["claim_token"]
                or not assignment["lease_expires_at"]
                or assignment["lease_expires_at"] <= now_iso()):
            return False
        if not worker or worker["node_kind"] == "push_mcp" or not worker["online"] or worker["draining"]:
            return False

        agent = next((item for item in registry["agents"]
                      if item["id"] == assignment["agent_id"]), None)
        instance = next((item for item in registry["instances"]
                         if item["id"] == assignment["agent_instance_id"]), None)
        project_id = task.get("repo") or "_none"
        grant = next((item for item in registry["grants"] if (
            item["project_id"] == project_id
            and item["agent_id"] == assignment["agent_id"]
            and item["workspace_id"] == (agent or {}).get("workspace_id")
            and item["enabled"]
        )), None)
        if (agent is None or instance is None or grant is None
                or agent["status"] != "active" or instance["status"] != "active"
                or instance["agent_id"] != agent["id"]
                or instance["worker_id"] != worker_id
                or instance["executor"] not in {executor, "*"}):
            return False

        stage = task_stage(task)
        if stage.pinned_agent_id and stage.pinned_agent_id != agent["id"]:
            return False
        required_permissions = set(stage.required_permissions)
        if not required_permissions <= set(agent["permissions"]):
            return False
        if not required_permissions <= set(grant["permissions"]):
            return False
        if not required_permissions <= set(stage.session_permissions_max):
            return False
        if required_permissions & HUMAN_ONLY_PERMISSION_ATOMS and agent["agent_type"] != "human":
            return False
        required_capabilities = set(stage.required_capabilities)
        if executor != "human":
            required_capabilities.add(executor)
        return (
            required_capabilities <= set(agent["capabilities"])
            and required_capabilities <= set(worker["capabilities"])
        )

    @staticmethod
    def _task_state_snapshot(task: dict[str, Any]) -> dict[str, Any]:
        stage = task["current_stage"]
        stage_ref = task["session_refs"].get(stage, {})
        if not isinstance(stage_ref, dict):
            stage_ref = {}
        return {
            "id": task["id"],
            "status": task["status"],
            "current_stage": stage,
            "stage_executor": task["stage_executor"],
            "locked_by_worker_id": task["locked_by_worker_id"],
            "last_progress_at": task.get("last_progress_at"),
            "last_progress_message": task.get("last_progress_message"),
            "claim_id": stage_ref.get("claim_id"),
            "agent_seen_at": task.get("agent_seen_at"),
            "last_agent_activity_at": task.get("last_agent_activity_at"),
            "updated_at": task["updated_at"],
        }

    def worker_task_state(self, task_id: str) -> dict[str, Any]:
        return self._task_state_snapshot(self._get(task_id))

    def _is_settled_for_worker(self, task: dict[str, Any], worker_id: str) -> bool:
        status = task["status"]
        if status in {
            TaskStatus.IN_REVIEW.value,
            TaskStatus.BLOCKED.value,
            TaskStatus.DONE.value,
        }:
            return True
        if status in {TaskStatus.QUEUED.value, TaskStatus.RUNNING.value}:
            cur_stage = task["current_stage"]
            cur_ref = task["session_refs"].get(cur_stage, {})
            if isinstance(cur_ref, dict) and cur_ref.get("worker_id") == worker_id:
                cur_claim = cur_ref.get("claim_id")
                if not cur_claim or not self.db.has_attempt_event(
                    task["id"], EventType.STAGE_COMPLETED.value, cur_claim
                ):
                    return False
            for stage_name, ref in task["session_refs"].items():
                if stage_name == cur_stage or not isinstance(ref, dict):
                    continue
                claim_id = ref.get("claim_id")
                if (
                    ref.get("worker_id") == worker_id
                    and claim_id
                    and self.db.has_attempt_event(
                        task["id"], EventType.STAGE_COMPLETED.value, claim_id
                    )
                ):
                    return True
        return False

    def heartbeat(self, req) -> dict[str, Any]:
        if any(w["id"] == req.worker_id and w["node_kind"] == "push_mcp"
               for w in self.db.list_workers()):
            raise EngineError("push nodes do not use worker heartbeats")
        self.db.heartbeat(
            req.worker_id,
            req.name,
            req.capabilities,
            req.max_concurrency,
            req.running_task_ids,
            req.metadata,
            self.settings.lease_seconds,
            version=req.version.model_dump() if req.version is not None else None,
            executor_concurrency=req.executor_concurrency,
            running_by_executor=req.running_by_executor,
            draining=req.draining,
            drain_started_at=req.drain_started_at,
            drain_timed_out=req.drain_timed_out,
            drain_timeout_sec=req.drain_timeout_sec,
        )
        cancel: list[str] = []
        settled: list[str] = []
        task_states: dict[str, dict[str, Any]] = {}
        for tid in req.running_task_ids:
            t = self.db.get_task(tid)
            if t is None:
                cancel.append(tid)
                continue
            task_states[tid] = self._task_state_snapshot(t)
            if (
                t["status"] == TaskStatus.RUNNING.value
                and t["locked_by_worker_id"] == req.worker_id
            ):
                continue
            if self._is_settled_for_worker(t, req.worker_id):
                settled.append(tid)
            else:
                cancel.append(tid)
        return {
            "ok": True,
            "abort_task_ids": cancel,
            "settled_task_ids": settled,
            "task_states": task_states,
        }

    def reconcile_worker_liveness(self) -> int:
        return self.db.reconcile_worker_liveness(self.settings.lease_seconds)

    def reclaim_expired_leases(self) -> int:
        n = 0
        for task in self.db.expired_running_tasks():
            with self.db.transaction():
                fresh = self._get(task["id"])
                if fresh["status"] != TaskStatus.RUNNING.value:
                    continue
                if not fresh["lease_expires_at"] or fresh["lease_expires_at"] >= now_iso():
                    continue  # Activity may have renewed the lease since the scan.
                self.dot.settle(fresh["id"], "timed_out")
                n += 1
                retries = fresh["retry_count"] + 1
                self.db.add_event(
                    fresh["id"], "system", EventType.LEASE_EXPIRED,
                    f"lease expired (worker {fresh['locked_by_worker_id']}), retry {retries}",
                )
                self._retry_or_fail(fresh, retries, "lease expired")
        return n

    def _retry_or_fail(
        self, task: dict[str, Any], retries: int, reason: str, *,
        retry_content: str | None = None, retry_payload: dict[str, Any] | None = None,
    ) -> None:
        self._finish_attempt(task, "failed", reason)
        if retries <= task["max_retries"]:
            self._release(
                task,
                status=TaskStatus.QUEUED.value,
                retry_count=retries,
                result_summary=None,
            )
            self._transition_event(task["id"], "system", EventType.RETRY,
                                   retry_content or reason, retry_payload, before=task)
        else:
            if retry_content:
                self.db.add_event(task["id"], "system", EventType.RETRY, retry_content, retry_payload)
            self._release(
                task,
                status=TaskStatus.FAILED.value,
                retry_count=retries,
                finished_at=now_iso(),
                needs_human=True,
                result_summary=(task["result_summary"] or "") or f"failed: {reason}",
            )
            self._transition_event(task["id"], "system", EventType.FAILED, reason, before=task)
            self._notify(task["id"], "failed")

    # --------------------------------------------------- agent-side updates

    def register_dot_node(self) -> None:
        """Register the configured adviser, without fabricating a heartbeat."""
        worker, principal = self.settings.dot_worker_id, self.settings.dot_principal_id
        with self.db.transaction() as c:
            existing = self.dot.rows("SELECT * FROM workers WHERE id=?", (worker,))
            if existing and (existing[0]["node_kind"] != "push_mcp"
                             or json.loads(existing[0]["metadata_json"]).get("principal_id") != principal):
                raise EngineError("Dot worker ID is already registered to another node")
            c.execute("INSERT INTO workers(id,name,capabilities_json,node_kind,capability_profile,metadata_json) "
                      "VALUES(?, 'Dot', '[\"dot\",\"adviser\",\"readonly\"]', 'push_mcp', 'readonly', ?) "
                      "ON CONFLICT(id) DO NOTHING", (worker, json.dumps({"principal_id": principal, "role": "adviser"})))
            self.db._sync_running_count(worker)
            self.dot.refresh_liveness(worker)

    def grant_dot_project(self, project_key: str, enabled: bool = True) -> None:
        if not project_key or project_key != project_key.strip():
            raise EngineError("a nonempty project key is required; use _none for non-repo tasks")
        self.dot.grant(self.settings.dot_principal_id, project_key, enabled)

    def prepare_dot_poll(self) -> None:
        """Renew authorized assignment subscriptions before recovering Dot work."""
        principal, worker = self.settings.dot_principal_id, self.settings.dot_worker_id
        with self.db.transaction():
            self.dot.expire_subscriptions()
            expires = iso(now_dt() + timedelta(seconds=self.settings.dot_subscription_seconds))
            for project in self.dot.projects(principal):
                for name in ("task.assigned", "task.resumed"):
                    self.dot.renew_for_poll(principal, worker, project, name, expires)
            self.prepare_dot_dispatches()

    @staticmethod
    def _dot_capable(task: dict) -> bool:
        if set(task_stage(task).required_permissions) & HUMAN_ONLY_PERMISSION_ATOMS:
            return False
        return effective_capabilities(
            task["required_capabilities"], task["stage_executor"],
            workflow_type=task["workflow_type"], current_stage=task["current_stage"],
            plan=task["plan"], stage_routes=task["stage_routes"],
        ) <= {"dot", "adviser", "readonly"}

    def dot_graph_wake_ready(self, task: dict, dispatch: dict) -> bool:
        """Check the assigned Node and its current authorization without claiming it."""
        if (task["id"] != dispatch["task_id"] or task["status"] not in {"queued", "running"}
                or dispatch["status"] not in {"assigned", "wake_accepted"} or dispatch["attempt_id"]
                or dispatch["worker_id"] != self.settings.dot_worker_id
                or dispatch["principal_id"] != self.settings.dot_principal_id):
            return False
        with self.db.transaction() as c:
            # The scheduler can also derive readiness for pending Nodes. A wake
            # must still refer to the actual ready, unclaimed Node we assigned.
            runtime = c.execute(
                "SELECT r.root_requirement_id FROM requirement_graph_runtime r "
                "JOIN nodes n ON n.task_id=r.task_id WHERE r.task_id=? AND n.node_id=? "
                "AND n.status='ready' AND NOT EXISTS (SELECT 1 FROM attempt_history a "
                "WHERE a.node_id=n.node_id AND a.outcome='running')",
                (task["id"], dispatch["node_id"]),
            ).fetchone()
            if not runtime:
                return False
            ready = self._graph_ready_nodes_locked(c, task["id"], runtime["root_requirement_id"])
            return any(
                node["node_id"] == dispatch["node_id"]
                and self._graph_node_routing(task, node)["executor"] == "dot"
                and self._graph_identity_candidate(
                    task, node, dispatch["worker_id"], "dot", now=now_iso(), allow_push_node=True,
                ) is not None
                for node in ready
            )

    def _recover_skipped_dot_graph_wake_locked(self, c, dispatch) -> None:
        # The old queued-only check skipped running graphs before the callback.
        # Keep the original dispatch, webhook ID and retry budget across restarts.
        row = c.execute(
            "SELECT o.id,s.project_key FROM dot_event_outbox o JOIN dot_subscriptions s ON s.id=o.subscription_id "
            "WHERE o.dedup_key=? AND o.dispatch_id=? AND o.task_id=? AND s.id=? "
            "AND o.status='skipped' AND o.last_error='subscription_or_event_stale' "
            "AND o.event_name='task.assigned' AND s.event_name=o.event_name "
            "AND s.status='active' AND s.expires_at>? AND s.principal_id=? AND s.worker_id=?",
            (f"task.assigned:{dispatch['dispatch_id']}:{dispatch['subscription_id']}",
             dispatch["dispatch_id"], dispatch["task_id"], dispatch["subscription_id"],
             now_iso(), dispatch["principal_id"], dispatch["worker_id"]),
        ).fetchone()
        if not row:
            return
        task = self._get(dispatch["task_id"])
        if (row["project_key"] == (task["repo"] or "_none")
                and row["project_key"] in self.dot.projects(dispatch["principal_id"])
                and self.dot_graph_wake_ready(task, dispatch)):
            c.execute(
                "UPDATE dot_event_outbox SET status='pending',last_error=NULL,finished_at=NULL "
                "WHERE id=? AND status='skipped'", (row["id"],),
            )

    def prepare_dot_dispatches(self) -> int:
        """Assign one eligible readonly stage or Node, leaving the claim to Dot fetch."""
        if not self.settings.dot_enabled:
            return 0
        worker, principal = self.settings.dot_worker_id, self.settings.dot_principal_id
        with self.db.transaction() as c:
            self.dot.expire_subscriptions()
            busy = c.execute("SELECT * FROM dot_dispatches WHERE worker_id=? "
                             "AND status IN ('assigned','wake_accepted','claimed')", (worker,)).fetchone()
            if busy:
                if busy["node_id"] and busy["status"] == "assigned":
                    self._recover_skipped_dot_graph_wake_locked(c, busy)
                return 0
            for row in c.execute("SELECT id FROM tasks WHERE status='queued' AND stage_executor='dot' "
                                 "ORDER BY CASE priority WHEN 'P0' THEN 0 WHEN 'P1' THEN 1 ELSE 2 END,created_at,id").fetchall():
                task = self._get(row["id"])
                project = task["repo"] or "_none"
                try:
                    self._preflight_dispatch(task, dispatch=True)
                except EngineError:
                    continue
                if (task["permission_mode"] != "readonly" or not self._claimable_stage(task)
                        or project not in self.dot.projects(principal)
                        or not self._dot_capable(task)
                        or any(self._get(dep)["status"] != "done" for dep in task["depends_on"])):
                    continue
                preferred = task["preferred_worker_id"]
                if preferred and preferred != worker and any(
                    w["id"] == preferred and w["online"] for w in self.db.list_workers()
                ):
                    continue
                name = "task.resumed" if any(h["stage"] == task["current_stage"] for h in task["stage_history"]) else "task.assigned"
                subs = self.dot.rows("SELECT * FROM dot_subscriptions WHERE principal_id=? AND worker_id=? "
                                     "AND project_key=? AND event_name=? AND status='active' AND expires_at>?",
                                     (principal, worker, project, name, now_iso()))
                # A resumed push assignment is still a fresh dispatch. Preserve
                # that distinction for clients subscribed to task.resumed, but
                # deliver it as task.assigned when the client only has the
                # original assignment subscription. This keeps existing Dot
                # installations wakeable without creating a second dispatch or
                # subscribing them to extra event types.
                if not subs and name == "task.resumed":
                    name = "task.assigned"
                    subs = self.dot.rows("SELECT * FROM dot_subscriptions WHERE principal_id=? AND worker_id=? "
                                         "AND project_key=? AND event_name=? AND status='active' AND expires_at>?",
                                         (principal, worker, project, name, now_iso()))
                subs.sort(key=lambda sub: (sub.get("delivery_mode") != "webhook", sub["created_at"]))
                if not subs:
                    continue
                webhook_subs = [sub for sub in subs if sub.get("delivery_mode") == "webhook"]
                delivery_subs = webhook_subs or subs
                dispatch_id, ts = uuid4().hex, now_iso()
                sub = delivery_subs[0]
                c.execute("INSERT INTO dot_dispatches(dispatch_id,task_id,stage,worker_id,principal_id,"
                          "subscription_id,assigned_at,updated_at) VALUES(?,?,?,?,?,?,?,?)",
                          (dispatch_id, task["id"], task["current_stage"], worker, principal, sub["id"], ts, ts))
                for sub in delivery_subs:
                    self.dot.enqueue(sub, task["id"], name,
                                     {"project_key": project, "task_id": task["id"],
                                      "stage": task["current_stage"], "dispatch_id": dispatch_id},
                                     f"{name}:{dispatch_id}:{sub['id']}", dispatch_id)
                self.db.add_event(task["id"], "system:dot", "dot_assigned", "assigned to Dot; awaiting fetch",
                                  {"dispatch_id": dispatch_id, "worker_id": worker})
                return 1

            # A custom Requirement graph may explicitly route a readonly agent
            # Node to Dot. Keep the existing subscription and assignment fence,
            # then let the authenticated Dot fetch path claim the Node. Legacy
            # research tasks remain on their unchanged dispatch route above.
            graph_rows = c.execute(
                "SELECT task.id FROM tasks AS task "
                "JOIN requirement_graph_runtime AS runtime ON runtime.task_id=task.id "
                "WHERE task.status IN ('queued','running') "
                "ORDER BY CASE task.priority WHEN 'P0' THEN 0 WHEN 'P1' THEN 1 ELSE 2 END,"
                "task.created_at,task.id"
            ).fetchall()
            for row in graph_rows:
                task = self._get(row["id"])
                project = task["repo"] or "_none"
                runtime = c.execute(
                    "SELECT root_requirement_id FROM requirement_graph_runtime WHERE task_id=?",
                    (task["id"],),
                ).fetchone()
                if runtime is None:
                    continue
                ready_nodes = self._graph_ready_nodes_locked(
                    c, task["id"], runtime["root_requirement_id"],
                )
                for node in ready_nodes:
                    routing = self._graph_node_routing(task, node)
                    if (node["kind"] != "agent" or node["execution_mode"] != "auto"
                            or node["permission_mode"] != "readonly"
                            or routing["executor"] != "dot"):
                        continue
                    try:
                        self._preflight_dispatch(task, [GraphNode.model_validate(node)], dispatch=True)
                    except EngineError:
                        continue
                    candidate = self._graph_candidate_for_worker_locked(
                        c, task, node, worker, "dot", now=now_iso(), allow_push_node=True,
                    )
                    if candidate is None or project not in self.dot.projects(principal):
                        continue
                    subs = self.dot.rows(
                        "SELECT * FROM dot_subscriptions WHERE principal_id=? AND worker_id=? "
                        "AND project_key=? AND event_name='task.assigned' "
                        "AND status='active' AND expires_at>?",
                        (principal, worker, project, now_iso()),
                    )
                    subs.sort(key=lambda sub: (sub.get("delivery_mode") != "webhook", sub["created_at"]))
                    if not subs:
                        continue
                    webhook_subs = [sub for sub in subs if sub.get("delivery_mode") == "webhook"]
                    delivery_subs = webhook_subs or subs
                    dispatch_id, ts = uuid4().hex, now_iso()
                    sub = delivery_subs[0]
                    c.execute(
                        "INSERT INTO dot_dispatches(dispatch_id,task_id,stage,worker_id,principal_id,"
                        "subscription_id,assigned_at,updated_at,node_id) VALUES(?,?,?,?,?,?,?,?,?)",
                        (dispatch_id, task["id"], task["current_stage"], worker, principal,
                         sub["id"], ts, ts, node["node_id"]),
                    )
                    for sub in delivery_subs:
                        self.dot.enqueue(
                            sub, task["id"], "task.assigned",
                            {"project_key": project, "task_id": task["id"],
                             "stage": task["current_stage"], "node_id": node["node_id"],
                             "dispatch_id": dispatch_id},
                            f"task.assigned:{dispatch_id}:{sub['id']}", dispatch_id,
                        )
                    self.db.add_event(
                        task["id"], "system:dot", "dot_assigned",
                        "assigned Requirement graph Node to Dot; awaiting fetch",
                        {"dispatch_id": dispatch_id, "node_id": node["node_id"],
                         "worker_id": worker},
                    )
                    return 1
        return 0

    def _dot_binding(self, task_id: str, dispatch_id: str, principal: str) -> tuple[dict, dict]:
        task = self.db.get_task(task_id)
        dispatch = self.dot.dispatch(dispatch_id)
        if (not task or not dispatch or dispatch["task_id"] != task_id
                or dispatch["principal_id"] != principal
                or dispatch["worker_id"] != self.settings.dot_worker_id
                or (task["repo"] or "_none") not in self.dot.projects(principal)):
            raise EngineError("not_found")
        if self.dot.latest_dispatch(task_id)["dispatch_id"] != dispatch_id:
            raise EngineError("stale_dispatch")
        return task, dispatch

    def touch_activity_lease(self, task_id: str, dispatch_id: str, principal: str) -> dict:
        with self.db.transaction():
            task, dispatch = self._dot_binding(task_id, dispatch_id, principal)
            if dispatch.get("node_id"):
                if (dispatch["status"] != "claimed" or not dispatch.get("attempt_id")
                        or not dispatch.get("fence")):
                    raise EngineError("stale_dispatch")
                renewed = self.renew_requirement_graph_lease(
                    task_id, dispatch["node_id"], dispatch["attempt_id"], dispatch["fence"],
                    self.settings.dot_worker_id, allow_push_node=True,
                )
                if not renewed.get("ok"):
                    raise EngineError("stale_dispatch")
                return self.db.get_task(task_id)
            ref = task["session_refs"].get(task["current_stage"], {})
            if (task["status"] != "running" or task["current_stage"] != dispatch["stage"]
                    or task["stage_executor"] != "dot" or task["permission_mode"] != "readonly"
                    or task["locked_by_worker_id"] != dispatch["worker_id"]
                    or ref.get("claim_id") != dispatch_id or dispatch["status"] != "claimed"):
                raise EngineError("stale_dispatch")
            now = now_dt()
            deadline = datetime.fromisoformat(dispatch["claimed_at"]) + timedelta(
                seconds=min(task["timeout_sec"], self.settings.dot_max_runtime_seconds))
            if deadline <= now or not task["lease_expires_at"] or task["lease_expires_at"] <= iso(now):
                raise EngineError("stale_dispatch")
            return self.db.update_task(task_id, lease_expires_at=iso(min(
                deadline, now + timedelta(seconds=self.settings.dot_idle_lease_seconds))),
                agent_seen_at=task["agent_seen_at"] or iso(now), last_agent_activity_at=iso(now))

    def claim_for_push_node(self, task_id: str, dispatch_id: str, principal: str) -> dict:
        with self.db.transaction() as c:
            task, dispatch = self._dot_binding(task_id, dispatch_id, principal)
            replay = dispatch["status"] == "claimed"
            if dispatch.get("node_id"):
                if replay:
                    if not dispatch.get("attempt_id") or not dispatch.get("fence"):
                        raise EngineError("stale_dispatch")
                    self.touch_activity_lease(task_id, dispatch_id, principal)
                else:
                    if (dispatch["status"] not in {"assigned", "wake_accepted"}
                            or task["status"] not in {"queued", "running"}):
                        raise EngineError("stale_dispatch")
                    claim = self.claim_requirement_graph_node(
                        task_id, dispatch["node_id"], self.settings.dot_worker_id,
                        executor="dot", allow_push_node=True,
                    )
                    ts = now_iso()
                    c.execute(
                        "UPDATE dot_dispatches SET status='claimed',claimed_at=?,updated_at=?,"
                        "attempt_id=?,fence=? WHERE dispatch_id=? AND status IN ('assigned','wake_accepted')",
                        (ts, ts, claim["attempt_id"], claim["fence"], dispatch_id),
                    )
                    c.execute(
                        "UPDATE dot_event_outbox SET status='consumed' WHERE dispatch_id=? AND status='pending'",
                        (dispatch_id,),
                    )
                    self.db._sync_running_count(dispatch["worker_id"])
                    self._transition_event(
                        task_id, f"dot:{principal}", EventType.CLAIMED,
                        "Dot fetched assigned Requirement graph Node",
                        {"attempt_id": claim["attempt_id"], "node_id": dispatch["node_id"]},
                        before=task,
                    )
                    dispatch = self.dot.dispatch(dispatch_id)
                graph_view = self.get_my_requirement_graph_node(
                    task_id, dispatch["node_id"], dispatch.get("attempt_id"),
                    dispatch.get("fence"), self.settings.dot_worker_id,
                    actor=f"executor:{principal}", allow_push_node=True,
                )
                graph_node = graph_view["node"]
                graph_contract = {
                    "task_id": task_id,
                    "root_requirement_id": graph_view["root_requirement_id"],
                    "root_revision": graph_view["root_revision"],
                    "requirement": graph_view["requirement"],
                    "node": graph_node,
                    "rework_feedback": graph_node.get("rework_feedback"),
                    "input_digest": graph_view["attempt"]["input_digest"],
                    "upstream_artifacts": graph_view["upstream_artifacts"],
                    "upstream_approval_conditions": graph_view["upstream_approval_conditions"],
                }
                return {
                    "id": task_id,
                    "task_id": task_id,
                    "dispatch_id": dispatch_id,
                    "graph_node_id": dispatch["node_id"],
                    "graph_attempt_id": dispatch.get("attempt_id"),
                    "graph_fence": dispatch.get("fence"),
                    "stage": graph_node["node_key"],
                    "permission_mode": graph_node["permission_mode"],
                    "node": graph_node,
                    "rework_feedback": graph_node.get("rework_feedback"),
                    "input_digest": graph_view["attempt"]["input_digest"],
                    "upstream_artifacts": graph_view["upstream_artifacts"],
                    "upstream_approval_conditions": graph_view["upstream_approval_conditions"],
                    "graph_contract": graph_contract,
                    "execution_rules": [
                        "Act as a readonly adviser. Submit only your own graph Node report.",
                        "On stale_dispatch stop; never infer another assignment.",
                    ],
                    "idempotent_replay": replay,
                    "already_claimed_at": dispatch.get("claimed_at"),
                }
            if replay:
                self.touch_activity_lease(task_id, dispatch_id, principal)
            else:
                self._preflight_dispatch(task, dispatch=True)
                sub = self.dot.subscription(dispatch["subscription_id"])
                if (dispatch["status"] not in {"assigned", "wake_accepted"}
                        or task["status"] != "queued" or task["current_stage"] != dispatch["stage"]
                        or task["stage_executor"] != "dot" or task["permission_mode"] != "readonly"
                        or not self._claimable_stage(task) or sub["status"] != "active" or sub["expires_at"] <= now_iso()
                        or any(self._get(dep)["status"] != "done" for dep in task["depends_on"])
                        or not self._dot_capable(task)):
                    raise EngineError("stale_dispatch")
                ts = now_iso()
                refs = self._merge_session_ref(task, task["current_stage"], {
                    "claim_id": dispatch_id, "worker_id": dispatch["worker_id"], "executor": "dot",
                    "principal_id": principal, "subscription_id": sub["id"], "profile": "readonly",
                    "attachment_ids_before": [a["id"] for a in self.list_attachments(task_id)],
                })
                history = [*task["stage_history"], {
                    "stage": task["current_stage"], "attempt_id": dispatch_id,
                    "worker_id": dispatch["worker_id"], "executor": "dot", "role": "adviser",
                    "stage_config": task_stage(task).model_dump(), "started_at": ts, "outcome": "running",
                }]
                if self.settings.agent_registry_enabled:
                    policy = task_stage(task)
                    history[-1].update(self.db.agent_registry.attempt_audit_fields(
                        worker_id=dispatch["worker_id"],
                        executor="dot",
                        project_id=task.get("repo"),
                        required_permissions=policy.required_permissions,
                        session_permissions_max=policy.session_permissions_max,
                        required_capabilities=policy.required_capabilities,
                    ))
                self.db.update_task(task_id, status="running", locked_by_worker_id=dispatch["worker_id"],
                                    started_at=task["started_at"] or ts, session_refs=refs, stage_history=history,
                                    lease_expires_at=iso(now_dt() + timedelta(seconds=min(
                                        self.settings.dot_idle_lease_seconds, self.settings.dot_max_runtime_seconds, task["timeout_sec"]))),
                                    agent_seen_at=ts, last_agent_activity_at=ts)
                c.execute("UPDATE dot_dispatches SET status='claimed',claimed_at=?,updated_at=? WHERE dispatch_id=?",
                          (ts, ts, dispatch_id))
                c.execute("UPDATE dot_event_outbox SET status='consumed' WHERE dispatch_id=? AND status='pending'", (dispatch_id,))
                self.db._sync_running_count(dispatch["worker_id"])
                self._transition_event(task_id, f"dot:{principal}", EventType.CLAIMED,
                                       "Dot fetched assigned task", {"attempt_id": dispatch_id}, before=task)
            context = self.my_task_context(task_id)
            # Dot has no checkout or local artifact directory. Rehydrate the
            # task and its history; never advertise workspace write instructions.
            context.pop("branch", None)
            context["execution_rules"] = ["Act as a readonly adviser. Submit only your own report.",
                                          "On stale_dispatch stop; never infer another assignment."]
            return {**context, "dispatch_id": dispatch_id, "idempotent_replay": replay,
                    "already_claimed_at": self.dot.dispatch(dispatch_id)["claimed_at"]}

    def submit_dot_result(self, task_id: str, dispatch_id: str, principal: str, summary: str,
                          verdict: str | None = None) -> dict:
        with self.db.transaction():
            task, dispatch = self._dot_binding(task_id, dispatch_id, principal)
            if dispatch.get("node_id"):
                if dispatch["status"] == "submitted":
                    return {"ok": True, "idempotent_replay": True,
                            "status": task["status"]}
                if (dispatch["status"] != "claimed" or not dispatch.get("attempt_id")
                        or not dispatch.get("fence")):
                    raise EngineError("stale_dispatch")
                result = self.finish_requirement_graph_node(
                    task_id, dispatch["node_id"], dispatch["attempt_id"], dispatch["fence"],
                    self.settings.dot_worker_id, summary, verdict=verdict,
                    allow_push_node=True,
                )
                self.dot.settle(task_id, "submitted")
                self.db._sync_running_count(dispatch["worker_id"])
                return {"ok": bool(result.get("ok")), "idempotent_replay": False,
                        "status": result.get("task_status"),
                        "node_status": result.get("node_status")}
            if dispatch["status"] == "submitted":
                ref = task["session_refs"].get(dispatch["stage"], {})
                if (ref.get("claim_id") != dispatch_id
                        or (task["current_stage"] == dispatch["stage"]
                            and task["status"] in {"queued", "running", "blocked"})):
                    raise EngineError("stale_dispatch")
                return {"ok": True, "idempotent_replay": True}
            self.touch_activity_lease(task_id, dispatch_id, principal)
            self.dot.settle(task_id, "submitted")
            task = self.submit_stage_result(task_id, summary, verdict=verdict,
                                            actor=f"dot:{principal}", attempt_id=dispatch_id)
            return {"ok": True, "idempotent_replay": False, "status": task["status"],
                    "review_entry_id": task["review_entry_id"]}

    def clarify_from_dot(self, task_id: str, dispatch_id: str, principal: str, question: str) -> dict:
        with self.db.transaction():
            task, dispatch = self._dot_binding(task_id, dispatch_id, principal)
            if dispatch.get("node_id"):
                if (dispatch["status"] != "claimed" or not dispatch.get("attempt_id")
                        or not dispatch.get("fence")):
                    raise EngineError("stale_dispatch")
                self.request_requirement_graph_clarification(
                    task_id, dispatch["node_id"], dispatch["attempt_id"], dispatch["fence"],
                    question, actor=f"dot:{principal}", allow_push_node=True,
                )
                self.dot.settle(task_id, "blocked")
                return {"ok": True, "idempotent_replay": False}
            if dispatch["status"] == "blocked":
                if task["status"] != "blocked":
                    raise EngineError("stale_dispatch")
                return {"ok": True, "idempotent_replay": True}
            self.touch_activity_lease(task_id, dispatch_id, principal)
            self.request_clarification(task_id, question, actor=f"dot:{principal}", attempt_id=dispatch_id)
            return {"ok": True, "idempotent_replay": False}

    def report_progress(
        self, task_id: str, content: str, actor: str = "executor",
        payload: dict[str, Any] | None = None,
        *, attempt_id: str | None = None,
    ) -> str | None:
        with self.db.transaction():
            task = self._get(task_id)
            self._require_legacy_execution(task_id)
            if task["status"] != TaskStatus.RUNNING.value:
                return None
            stage = task["current_stage"]
            stage_ref = task["session_refs"].get(stage, {})
            expected = stage_ref.get("claim_id") if isinstance(stage_ref, dict) else None
            if attempt_id is not None and expected and attempt_id != expected:
                raise EngineError(
                    f"stale attempt_id {attempt_id!r} for task {task_id}"
                )
            clean = _normalize_progress(content, 500)
            if not clean:
                return None
            ts = now_iso()
            self.db.add_event(
                task_id, actor, EventType.PROGRESS, clean, payload, created_at=ts
            )
            updates: dict[str, Any] = {
                "last_progress_at": ts,
                "last_progress_message": _normalize_progress(clean, 240),
            }
            if not actor.startswith("worker:"):
                updates["agent_seen_at"] = task.get("agent_seen_at") or ts
                updates["last_agent_activity_at"] = ts
            self.db.update_task(task_id, **updates)
            return ts

    def report_requirement_graph_progress(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        worker_id: str,
        content: str,
        *,
        actor: str = "executor",
        allow_push_node: bool = False,
    ) -> str | None:
        """Record progress for a fenced graph attempt, including Dot push Nodes."""
        with self.db.transaction() as conn:
            task, _runtime = self._require_graph_runtime(conn, task_id)
            node, attempt, _requirement = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now_iso(),
            )
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now_iso(),
                allow_push_node=allow_push_node,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                raise EngineError(
                    "agent authorization for this Node attempt was revoked",
                    code="authorization_revoked",
                )
            clean = _normalize_progress(content, 500)
            if not clean:
                return None
            ts = now_iso()
            self.db.add_event(
                task_id, actor, EventType.PROGRESS, clean,
                {"execution_owner": "requirement_graph", "node_id": node_id,
                 "attempt_id": attempt_id, "fence": fence},
                created_at=ts,
            )
            self.db.update_task(
                task_id,
                last_progress_at=ts,
                last_progress_message=_normalize_progress(clean, 240),
                agent_seen_at=task.get("agent_seen_at") or ts,
                last_agent_activity_at=ts,
            )
            return ts

    def report_progress_from_worker(
        self, task_id: str, req: WorkerProgressRequest
    ) -> dict[str, Any]:
        with self.db.transaction():
            task = self._get(task_id)
            if task["status"] != TaskStatus.RUNNING.value:
                return {"ok": False, "ignored": True, "status": task["status"]}
            if task["locked_by_worker_id"] != req.worker_id:
                raise EngineError(
                    f"task {task_id} is locked by {task['locked_by_worker_id']}"
                )
            clean = _normalize_progress(req.message, 300)
            if not clean:
                return {"ok": False, "ignored": True, "status": task["status"]}
            payload: dict[str, Any] = {
                "stage": req.stage or task["current_stage"],
            }
            if req.event_kind:
                payload["kind"] = req.event_kind
            if req.metadata:
                payload.update(req.metadata)
            ts = self.report_progress(
                task_id, clean, actor=f"worker:{req.worker_id}", payload=payload
            )
            return {"ok": True, "last_progress_at": ts}

    def request_requirement_graph_clarification(
        self,
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: int,
        question: str,
        actor: str = "executor",
        *,
        allow_push_node: bool = False,
    ) -> dict[str, Any]:
        """Hold a fenced graph Node for a human answer and stop its live attempt."""
        if not question.strip():
            raise EngineError("question must contain non-whitespace characters",
                              code="invalid_arguments", field="question")
        now = now_iso()
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            if self.db.has_attempt_event(
                task_id, "requirement_graph_clarification_requested", attempt_id,
            ):
                return task
            attempt_row = conn.execute(
                "SELECT session_ref_json FROM attempt_history "
                "WHERE task_id=? AND node_id=? AND attempt_id=?",
                (task_id, node_id, attempt_id),
            ).fetchone()
            if attempt_row is None:
                raise EngineError("unknown graph Node attempt", code="not_found")
            worker_id = json.loads(attempt_row["session_ref_json"] or "{}").get("worker_id")
            if not worker_id:
                raise EngineError("graph attempt has no worker identity", code="state_conflict")
            node, attempt, _ = self._graph_fenced_attempt(
                conn, task_id, node_id, attempt_id, fence, worker_id, now=now,
            )
            identity = self._graph_identity_candidate(
                task, node, worker_id, attempt["executor"], now=now,
                allow_push_node=allow_push_node,
            )
            if not self._graph_attempt_identity_matches(identity, attempt):
                raise EngineError("agent authorization for this Node attempt was revoked",
                                  code="authorization_revoked")
            if actor != "executor":
                if actor.startswith("executor:"):
                    actor_name = actor.partition(":")[2]
                elif allow_push_node and actor.startswith("dot:"):
                    actor_name = "dot"
                else:
                    actor_name = actor
                agent = identity["agent"]
                if actor_name not in {agent.get("id"), agent.get("name")}:
                    raise EngineError("agent MCP identity does not own this Node attempt",
                                      code="forbidden")
            cursor = conn.execute(
                "UPDATE attempt_history SET outcome='blocked',finished_at=? "
                "WHERE attempt_id=? AND outcome='running'",
                (now, attempt_id),
            )
            if cursor.rowcount != 1:
                raise EngineError("graph attempt was already settled", code="stale_attempt")
            cursor = conn.execute(
                "UPDATE nodes SET status='in_review' WHERE task_id=? AND node_id=? AND status='running'",
                (task_id, node_id),
            )
            if cursor.rowcount != 1:
                raise EngineError("graph Node is no longer running", code="stale_attempt")
            self.db.update_task(task_id, blocking_question=question, needs_human=True)
            self.db.add_event(
                task_id, actor, "requirement_graph_clarification_requested", question,
                {"execution_owner": "requirement_graph", "node_id": node_id,
                 "attempt_id": attempt_id, "fence": fence, "worker_id": worker_id},
            )
            self._refresh_requirement_graph_locked(
                conn, task_id, runtime["root_requirement_id"],
            )
            self._rollup_requirement_graph_locked(conn, self._get(task_id), runtime["root_requirement_id"])
        return self._get(task_id)

    def request_clarification(
        self, task_id: str, question: str, actor: str = "executor",
        *, attempt_id: str | None = None, node_id: str | None = None,
        fence: int | None = None,
    ) -> dict[str, Any]:
        if self._is_requirement_graph_active(task_id):
            if not attempt_id or not node_id or fence is None:
                raise EngineError(
                    "This task is Requirement graph-owned. Pass the current node_id, attempt_id, and fence to request_clarification. "
                    "If the attempt is stale, retry get_my_requirement_graph_node with the same task_id, node_id, attempt_id, and fence while omitting worker_id.",
                    code="state_conflict",
                )
            return self.request_requirement_graph_clarification(
                task_id, node_id, attempt_id, fence, question, actor,
            )
        if node_id is not None or fence is not None:
            raise EngineError("node_id and fence are only valid for Requirement graph tasks",
                              code="invalid_arguments")
        with self.db.transaction():
            task = self._get(task_id)
            stage = task["current_stage"]
            stage_ref = task["session_refs"].get(stage, {})
            if (
                attempt_id is not None
                and task["status"] == TaskStatus.BLOCKED.value
                and self.db.has_attempt_event(
                    task_id, EventType.CLARIFICATION_REQUESTED.value, attempt_id
                )
            ):
                return task
            self._require_status(task, TaskStatus.RUNNING)
            expected = stage_ref.get("claim_id") if isinstance(stage_ref, dict) else None
            if attempt_id is not None and expected and attempt_id != expected:
                raise EngineError(
                    f"stale attempt_id {attempt_id!r} for task {task_id}"
                )
            self._finish_attempt(task, "blocked", question)
            self._release(
                task, status=TaskStatus.BLOCKED.value, blocking_question=question
            )
            payload: dict[str, Any] = {"stage": stage}
            if expected:
                payload["attempt_id"] = expected
            self._transition_event(
                task_id, actor, EventType.CLARIFICATION_REQUESTED, question, payload, before=task,
            )
            self._notify(task_id, "blocked")
        return self._get(task_id)

    def answer_clarification(
        self, task_id: str, answer: str, actor: str = "muse"
    ) -> dict[str, Any]:
        if not answer.strip():
            raise EngineError("answer must contain non-whitespace characters",
                              code="invalid_arguments", field="answer")
        if self._is_requirement_graph_active(task_id):
            return self._answer_requirement_graph_clarification(task_id, answer, actor)
        with self.db.transaction():
            task = self._get(task_id)
            self._require_status(task, TaskStatus.BLOCKED)
            home = task["session_refs"].get(task["current_stage"], {}).get("worker_id")
            self.db.update_task(
                task_id,
                status=TaskStatus.IN_REVIEW.value if task_stage(task).human_gate else TaskStatus.QUEUED.value,
                blocking_question=None,
                needs_human=False,
                preferred_worker_id=home or task["preferred_worker_id"],
            )
            self._transition_event(task_id, actor, EventType.CLARIFICATION_ANSWERED, answer, before=task)
        return self._get(task_id)

    def _answer_requirement_graph_clarification(
        self, task_id: str, answer: str, actor: str,
    ) -> dict[str, Any]:
        """Resume only graph Nodes held with a clarification or incomplete result."""
        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            if task["status"] != TaskStatus.IN_REVIEW.value or not task.get("blocking_question"):
                raise EngineError(
                    "Requirement graph has no pending clarification. Inspect the graph review state before answering.",
                    code="state_conflict",
                )
            held = conn.execute(
                "SELECT node.node_id,node.requirement_id,attempt.session_ref_json "
                "FROM nodes AS node JOIN attempt_history AS attempt "
                "ON attempt.attempt_id=(SELECT latest.attempt_id FROM attempt_history AS latest "
                "WHERE latest.node_id=node.node_id ORDER BY latest.ordinal DESC LIMIT 1) "
                "WHERE node.task_id=? AND node.status='in_review' AND attempt.outcome='blocked'",
                (task_id,),
            ).fetchall()
            if not held:
                raise EngineError(
                    "No graph Node is waiting for clarification. Use Requirement graph review actions for this state.",
                    code="state_conflict",
                )
            node_ids = [row["node_id"] for row in held]
            requirement_ids = {row["requirement_id"] for row in held}
            worker_ids = [
                json.loads(row["session_ref_json"] or "{}").get("worker_id") for row in held
            ]
            conn.executemany(
                "UPDATE nodes SET status='pending' WHERE task_id=? AND node_id=? AND status='in_review'",
                [(task_id, node_id) for node_id in node_ids],
            )
            for requirement_id in requirement_ids:
                conn.execute(
                    "UPDATE requirements SET status='running' WHERE requirement_id=? AND status='needs_review'",
                    (requirement_id,),
                )
            conn.execute(
                "UPDATE requirements SET status='running' WHERE requirement_id=? AND status='needs_review'",
                (runtime["root_requirement_id"],),
            )
            self.db.update_task(
                task_id, status=TaskStatus.QUEUED.value, blocking_question=None,
                needs_human=False, preferred_worker_id=next(
                    (worker_id for worker_id in worker_ids if worker_id), task.get("preferred_worker_id"),
                ),
            )
            self._refresh_requirement_graph_locked(
                conn, task_id, runtime["root_requirement_id"],
            )
            self._rollup_requirement_graph_locked(conn, self._get(task_id), runtime["root_requirement_id"])
            self._transition_event(
                task_id, actor, EventType.CLARIFICATION_ANSWERED, answer,
                {"execution_owner": "requirement_graph", "node_ids": node_ids}, before=task,
            )
        return self._get(task_id)

    def _merge_artifacts(
        self, existing: dict[str, Any], incoming: dict[str, Any]
    ) -> dict[str, Any]:
        merged = {**existing, **incoming}
        if "output_files" in existing or "output_files" in incoming:
            seen: list[str] = []
            for src in (existing.get("output_files"), incoming.get("output_files")):
                if isinstance(src, list):
                    for item in src:
                        if isinstance(item, str) and item and item not in seen:
                            seen.append(item)
            if seen:
                merged["output_files"] = seen
        return merged

    def submit_stage_result(
        self,
        task_id: str,
        summary: str,
        artifacts: dict[str, Any] | None = None,
        verdict: str | None = None,
        actor: str = "executor",
        attachments: list[AttachmentUpload] | None = None,
        *,
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        with self.db.transaction():
            task = self._get(task_id)
            if attempt_id is not None and self.db.has_attempt_event(
                task_id, EventType.STAGE_COMPLETED.value, attempt_id
            ):
                return task
            self._require_status(task, TaskStatus.RUNNING)
            stage = task["current_stage"]
            stage_ref = task["session_refs"].get(stage, {})
            current_claim_id = stage_ref.get("claim_id") if isinstance(stage_ref, dict) else None
            if attempt_id is not None and current_claim_id and attempt_id != current_claim_id:
                raise EngineError(
                    f"stale attempt_id {attempt_id!r} for task {task_id}"
                )
            if task_stage(task).requires_verdict and not verdict:
                raise EngineError(f"verdict is required when submitting the {stage} stage")
            if verdict and verdict not in {v.value for v in ReviewVerdict}:
                raise EngineError(f"invalid verdict {verdict!r}")
            if stage_ref.get("push_check_required") and stage_ref.get("pending_submission"):
                return task
            submitted_artifacts = dict(artifacts or {})
            if requires_published_task_branch(task):
                # Executors may describe a branch, but only the worker's
                # verified push checkpoint can mark it as published.
                submitted_artifacts.pop("pushed", None)
            with self.attachments.add_many(
                task_id, attachments or [], attempt_id=attempt_id or current_claim_id,
            ) as records:
                self._attachment_events(task_id, records, actor)
                if (task["workflow_type"] == WorkflowType.DESIGN_FIRST.value
                        and stage == "design"):
                    # Design output belongs to its stage, never to the published
                    # development checkout. Attachments still use the task store.
                    design = task["session_refs"].get("design", {})
                    self.db.update_task(
                        task_id, result_summary=summary,
                        session_refs=self._merge_session_ref(task, "design", {
                            "summary": summary,
                            "artifacts": self._merge_artifacts(
                                design.get("artifacts", {}), artifacts or {}
                            ),
                            "attachment_ids": self._design_attachment_ids(task),
                        }),
                    )
                else:
                    merged = self._merge_artifacts(task["artifacts"], submitted_artifacts)
                    self.db.update_task(task_id, result_summary=summary, artifacts=merged)
                event_payload: dict[str, Any] = {
                    "verdict": verdict,
                    "artifacts": artifacts or {},
                    "attachment_ids": [r["id"] for r in records],
                    "stage": stage,
                }
                if current_claim_id:
                    event_payload["attempt_id"] = current_claim_id
                pending_push = stage_ref.get("push_check_required", False)
                self._transition_event(
                    task_id, actor,
                    EventType.STAGE_SUBMITTED if pending_push else EventType.STAGE_COMPLETED,
                    f"[{stage}] {summary}", event_payload, before=task,
                )
                if pending_push:
                    self.db.update_task(task_id, session_refs=self._merge_session_ref(
                        self._get(task_id), stage, {"pending_submission": {
                            "attempt_id": current_claim_id, "actor": actor,
                            "verdict": verdict, "attachment_ids": [r["id"] for r in records],
                        }},
                    ))
                    # Keep the lease and running state until the worker has
                    # published and verified this attempt's actual local HEAD.
                    return self._get(task_id)
                self._finish_attempt(self._get(task_id), "rejected" if verdict == "changes_requested" else "completed", summary,
                                     verdict=verdict, artifacts=submitted_artifacts,
                                     attachment_ids=[r["id"] for r in records])
                self._advance(self._get(task_id), verdict, allow_missing_verdict=False)
        return self._get(task_id)

    def _advance(
        self, task: dict[str, Any], verdict: str | None, allow_missing_verdict: bool
    ) -> None:
        wf, stage = task["workflow_type"], task["current_stage"]
        self._assert_design_approval_current(task)
        policy = task_stage(task)
        if policy.requires_verdict:
            if verdict == ReviewVerdict.CHANGES_REQUESTED.value:
                return self._request_changes(task)
            if verdict is None and allow_missing_verdict:
                self._release(task, status=TaskStatus.IN_REVIEW.value, needs_human=True)
                self._transition_event(task["id"], "system", EventType.FINALIZED,
                                       "review finished without an explicit verdict; needs a human look", before=task)
                return self._notify(task["id"], "in_review")
        nxt = next_task_stage(task)
        if nxt is None:
            self._release(task, status=TaskStatus.IN_REVIEW.value)
            self._transition_event(task["id"], "system", EventType.STATUS_CHANGED,
                                   "final stage finished; awaiting acceptance", before=task)
            return self._notify(task["id"], "in_review")
        refs = dict(task["session_refs"])
        if nxt.human_gate:
            refs.pop(nxt.name, None)  # a new gate visit requires a new decision
        self._release(
            task,
            session_refs=refs,
            status=(TaskStatus.IN_REVIEW if nxt.human_gate else TaskStatus.QUEUED).value,
            current_stage=nxt.name,
            **self._stage_fields(task, nxt),
            preferred_worker_id=None,
        )
        self._transition_event(
            task["id"], "system", EventType.STAGE_ADVANCED,
            f"{stage} -> {nxt.name} ({nxt.default_executor})",
            before=task,
        )
        if nxt.human_gate:
            self._notify(task["id"], nxt.name)

    def _request_changes(self, task: dict[str, Any]) -> None:
        policy = task_stage(task)
        if policy.on_reject == "block_human":
            self._release(task, status=TaskStatus.BLOCKED.value, needs_human=True,
                          blocking_question="Pre-confirmation did not approve proceeding. Retry or reassign this stage after a human decision.")
            self._transition_event(task["id"], "system", EventType.STATUS_CHANGED,
                                   "stage rejection requires a human decision", before=task)
            return self._notify(task["id"], "blocked")
        if not policy.on_reject:
            self._release(task, status=TaskStatus.BLOCKED.value, needs_human=True,
                          blocking_question="Stage rejected. Retry or reassign after a human decision.")
            self._transition_event(task["id"], "system", EventType.STATUS_CHANGED,
                                   "stage rejection requires a human decision", before=task)
            return self._notify(task["id"], "blocked")
        if task["review_round"] >= task["max_review_rounds"]:
            self._release(
                task,
                status=TaskStatus.BLOCKED.value,
                needs_human=True,
                blocking_question=(
                    f"Review requested changes {task['review_round']} time(s), the "
                    "automatic limit. A human decision is needed."
                ),
            )
            self._transition_event(task["id"], "system", EventType.STATUS_CHANGED,
                                   "review rework limit reached", before=task)
            return self._notify(task["id"], "blocked")
        first = task_stage(task, policy.on_reject) if policy.on_reject else development_task_stage(task)
        dev_ref = task["session_refs"].get(first.name, {})
        self._release(
            task,
            status=TaskStatus.QUEUED.value,
            review_round=task["review_round"] + 1,
            current_stage=first.name,
            **self._stage_fields(task, first, executor=dev_ref.get("executor")),
            preferred_worker_id=dev_ref.get("worker_id"),
        )
        self._transition_event(
            task["id"], "system", EventType.REWORK_REQUESTED,
            f"review round {task['review_round'] + 1}: changes requested -> {first.name}",
            before=task,
        )

    def finalize_from_worker(
        self, task_id: str, req: WorkerFinalizeRequest
    ) -> dict[str, Any]:
        """Deterministic fallback after the executor process exits."""
        with self.db.transaction():
            task = self._get(task_id)
            if self._is_requirement_graph_active(task_id):
                self.db.add_event(
                    task_id, f"worker:{req.worker_id}", EventType.FINALIZED,
                    "ignored legacy finalizer for Requirement graph-owned task",
                    {"reason": "graph_owned", "attempt_id": req.stage_attempt_id},
                )
                return task
            stage = req.stage or task["current_stage"]
            design_first = task["workflow_type"] == WorkflowType.DESIGN_FIRST.value
            stage_ref = task["session_refs"].get(stage, {})
            expected = stage_ref.get("claim_id") if isinstance(stage_ref, dict) else None
            strict_attempt = (
                design_first
                or task.get("stage_executor") in {"cue", "dot"}
                or (isinstance(stage_ref, dict) and stage_ref.get("executor") in {"cue", "dot"})
                or stage in task.get("stage_routes", {})
                or stage_ref.get("push_check_required", False)
                or not req.allow_fallback_advance
            )
            stale_attempt = (
                (strict_attempt and (not req.stage_attempt_id or req.stage_attempt_id != expected))
                or (not strict_attempt and req.stage_attempt_id is not None and req.stage_attempt_id != expected)
            )
            if stale_attempt:
                # Stage-level rework or retry may already be running on another node.
                # A previous attempt cannot restore its session or finish it.
                self.db.add_event(
                    task_id, f"worker:{req.worker_id}", EventType.FINALIZED,
                    "ignored stale finalizer: stage attempt no longer matches",
                    {"stage": stage, "ignored": True},
                )
                return self._get(task_id)
            previous_attempt = next((
                attempt for attempt in reversed(task["stage_history"])
                if attempt["stage"] == stage and attempt["attempt_id"] == expected
            ), {})
            if (previous_attempt.get("outcome") == "failed"
                    and _is_turn_limit_failure(previous_attempt.get("summary"))):
                # A transport replay after requeue must not restore IDs from
                # the exhausted attempt before the next worker claims it.
                self.db.add_event(
                    task_id, f"worker:{req.worker_id}", EventType.FINALIZED,
                    "ignored finalizer for exhausted session: turn limit already recorded",
                    {"stage": stage, "attempt_id": expected, "ignored": True},
                )
                return task
            updates: dict[str, Any] = {}
            session_ref = dict(req.session_ref or {})
            if any(w["status"] == "cleaned" for w in self.db.worker_workspaces(task_id, req.worker_id)):
                for key in _REUSABLE_SESSION_KEYS:
                    session_ref.pop(key, None)
            for engine_owned in (
                "claim_id",
                "submitted_attempt_id",
                "blocked_attempt_id",
                "agent_seen_at",
                "last_agent_activity_at",
                "push_check_required",
                "pending_submission",
            ):
                session_ref.pop(engine_owned, None)
            if stage in {"dev", "develop"} and req.artifacts:
                # Keep the dev checkout identity with its session reference so
                # a failed review can be retried without rerunning dev.
                for key in ("branch_name", "commit_sha"):
                    if req.artifacts.get(key):
                        session_ref[key] = req.artifacts[key]
            if design_first and stage == "design":
                design = task["session_refs"].get("design", {})
                session_ref["artifacts"] = self._merge_artifacts(
                    design.get("artifacts", {}), req.artifacts or {}
                )
                session_ref.setdefault("summary", design.get("summary") or req.summary or "")
                session_ref["attachment_ids"] = self._design_attachment_ids(task)
            reported_artifacts = dict(req.artifacts or {})
            if requires_published_task_branch(task):
                # Do not trust a self-reported `pushed` flag from a readonly or
                # research result. The verified checkpoint below owns it.
                reported_artifacts.pop("pushed", None)
            if session_ref:
                updates["session_refs"] = self._merge_session_ref(
                    task, stage, {**session_ref, "worker_id": req.worker_id}
                )
            if reported_artifacts and not (design_first and stage == "design"):
                updates["artifacts"] = self._merge_artifacts(
                    task["artifacts"], reported_artifacts
                )
            if updates:
                task = self.db.update_task(task_id, **updates)
            # Worker publish often follows MCP submission; attach its artifacts
            # to that same historical attempt without altering the stage result.
            history = list(task["stage_history"])
            for i in range(len(history) - 1, -1, -1):
                if history[i]["stage"] == stage and history[i]["attempt_id"] == expected:
                    history[i] = {**history[i], "session_ref": session_ref,
                              "artifacts": self._merge_artifacts(history[i].get("artifacts", {}), reported_artifacts)}
                    task = self.db.update_task(task_id, stage_history=history)
                    break

            if (task["status"] != TaskStatus.RUNNING.value
                    or stage != task["current_stage"]):
                # The agent already moved the task via MCP; never overwrite it.
                self.db.add_event(
                    task_id, f"worker:{req.worker_id}", EventType.FINALIZED,
                    f"exit_code={req.exit_code}; state already '{task['status']}'",
                )
                self.db._sync_running_count(req.worker_id)
                # Legacy workers can publish the branch after MCP has already
                # advanced the stage. Keep their task PR reference discoverable.
                self._ensure_review_pr(task_id)
                self._ensure_review_merge_job(task_id)
                return self._get(task_id)
            if task["locked_by_worker_id"] != req.worker_id:
                raise EngineError(
                    f"task {task_id} is locked by {task['locked_by_worker_id']}"
                )

            checkpoint = req.push_checkpoint
            pending = stage_ref.get("pending_submission")
            check_required = stage_ref.get("push_check_required", False)
            if check_required and (req.exit_code == 0 or pending or checkpoint is not None):
                branch = f"agent/{task_id}"
                if (checkpoint is None or not checkpoint.verified
                        or checkpoint.branch_name != branch
                        or not req.artifacts
                        or req.artifacts.get("commit_sha") != checkpoint.local_sha):
                    reason = (
                        f"finalize_push_failed: branch={branch}; "
                        f"local_sha={checkpoint.local_sha if checkpoint else None}; "
                        f"remote_sha={checkpoint.remote_sha if checkpoint else None}; "
                        f"{checkpoint.error if checkpoint and checkpoint.error else 'missing or invalid push checkpoint'}"
                    )
                    self._finish_attempt(task, "blocked", task.get("result_summary") or req.summary or reason,
                                         artifacts=task["artifacts"])
                    self._release(task, status=TaskStatus.BLOCKED.value, needs_human=True,
                                  blocking_question=reason)
                    self._transition_event(
                        task_id, f"worker:{req.worker_id}", EventType.FINALIZE_PUSH_FAILED,
                        reason, {"stage": stage, "attempt_id": expected,
                                 "branch_name": branch,
                                 "local_sha": checkpoint.local_sha if checkpoint else None,
                                 "remote_sha": checkpoint.remote_sha if checkpoint else None}, before=task,
                    )
                    self._notify(task_id, "blocked")
                    return self._get(task_id)
                verified_artifacts = self._merge_artifacts(task["artifacts"], req.artifacts or {})
                verified_artifacts["pushed"] = True
                task = self.db.update_task(task_id, artifacts=verified_artifacts)
            if check_required and pending:
                # A complete MCP report remains authoritative even when the
                # executor exits nonzero after submitting it.
                verdict = pending.get("verdict")
                self.db.update_task(task_id, session_refs=self._merge_session_ref(
                    task, stage, {"pending_submission": None},
                ))
                self.db.add_event(
                    task_id, pending["actor"], EventType.STAGE_COMPLETED,
                    f"[{stage}] {task['result_summary']}",
                    {"stage": stage, "attempt_id": expected, "verdict": verdict,
                     "artifacts": task["artifacts"], "attachment_ids": pending["attachment_ids"]},
                )
                self._finish_attempt(self._get(task_id), "rejected" if verdict == "changes_requested" else "completed",
                                     task["result_summary"], verdict=verdict, artifacts=task["artifacts"],
                                     attachment_ids=pending["attachment_ids"])
                self.db.add_event(
                    task_id, f"worker:{req.worker_id}", EventType.FINALIZED,
                    f"exit_code={req.exit_code}; remote HEAD verified; releasing submitted stage result",
                    {"stage": stage, "attempt_id": expected},
                )
                self._advance(self._get(task_id), verdict, allow_missing_verdict=False)
                return self._get(task_id)

            self.db.add_event(
                task_id, f"worker:{req.worker_id}", EventType.FINALIZED,
                f"exit_code={req.exit_code}; agent did not report a final state",
                {"summary": req.summary, "allow_fallback_advance": req.allow_fallback_advance},
            )
            if (
                req.exit_code == 0
                and task["workflow_type"] == WorkflowType.DEV_REVIEW.value
                and stage == "dev"
                and (following_stage := next_task_stage(task)) is not None
                and following_stage.name == "review"
            ):
                reason = (
                    "dev exited with code 0 without submitting an explicit AgentTodo stage result; "
                    "retry or reassign dev before starting review"
                )
                summary = req.summary or reason
                self._finish_attempt(task, "blocked", summary, artifacts=req.artifacts)
                task = self.db.update_task(task_id, result_summary=summary)
                self._release(
                    task,
                    status=TaskStatus.BLOCKED.value,
                    needs_human=True,
                    blocking_question=reason,
                )
                self._transition_event(
                    task_id,
                    f"worker:{req.worker_id}",
                    EventType.STATUS_CHANGED,
                    reason,
                    {"stage": stage, "attempt_id": expected, "reason": "missing_stage_result"},
                    before=task,
                )
                self._notify(task_id, "blocked")
                return self._get(task_id)

            fallback_allowed = (
                req.allow_fallback_advance
                and task.get("stage_executor") not in {"cue", "dot"}
                and task_stage(task).allow_fallback_advance
            )
            if req.exit_code == 0 and fallback_allowed:
                self._finish_attempt(task, "completed", req.summary, artifacts=req.artifacts)
                if req.summary:
                    self.db.update_task(task_id, result_summary=req.summary)
                self._advance(self._get(task_id), None, allow_missing_verdict=True)
            else:
                retries = task["retry_count"] + 1
                if req.exit_code == 0 and not fallback_allowed:
                    reason = "fallback advance disabled: external executor did not submit via MCP"
                    self._finish_attempt(task, "failed", req.summary or reason, artifacts=req.artifacts)
                    self.db.update_task(task_id, result_summary=req.summary or reason)
                    self._retry_or_fail(
                        self._get(task_id), retries, reason,
                        retry_content=f"fallback advance blocked (exit_code=0); attempt {retries}",
                    )
                else:
                    self._finish_attempt(task, "failed", req.summary or f"exit code {req.exit_code}", artifacts=req.artifacts)
                    if req.summary:
                        self.db.update_task(task_id, result_summary=req.summary)
                    retry_message = f"non-zero exit ({req.exit_code}); attempt {retries}"
                    retry_payload: dict[str, Any] | None = None
                    if _is_turn_limit_failure(req.summary):
                        cleared_keys = self._clear_reusable_session_keys(
                            self._get(task_id), stage
                        )
                        cleared_label = ", ".join(cleared_keys) if cleared_keys else "none"
                        retry_message += (
                            "; session turn limit detected; cleared reusable session "
                            f"keys: {cleared_label}; next retry will start a new thread"
                        )
                        retry_payload = {
                            "stage": stage,
                            "reason": "session_turn_limit_exceeded",
                            "cleared_session_keys": cleared_keys,
                            "retry_starts_new_thread": True,
                        }
                    self._retry_or_fail(
                        self._get(task_id), retries, f"exit code {req.exit_code}",
                        retry_content=retry_message, retry_payload=retry_payload,
                    )
        return self._get(task_id)

    # ---------------------------------------------------- orchestrator ops

    def _require_design_gate(self, task: dict[str, Any]) -> None:
        if (task["workflow_type"] != WorkflowType.DESIGN_FIRST.value
                or task["current_stage"] != "design_review"):
            raise EngineError("design decision requires a design_first task at design_review")
        self._require_status(task, TaskStatus.IN_REVIEW)

    def approve_gate(self, task_id: str, note: str = "", actor: str = "admin") -> dict[str, Any]:
        """Record human acceptance, then advance to the next stage/final review."""
        with self.db.transaction():
            self._require_authenticated_human_actor(actor)
            task = self._get(task_id)
            if task["workflow_type"] == "design_first" and task["current_stage"] == "design_review":
                return self.approve_design(task_id, actor)
            self._require_status(task, TaskStatus.IN_REVIEW)
            if not pending_human_gate(task):
                raise EngineError("task is not waiting at a human gate")
            self._record_gate_decision(task, note, True, actor)
            refs = self._merge_session_ref(task, task["current_stage"], {
                "approved_at": now_iso(), "approved_by": actor, "summary": note,
            })
            before = task
            task = self.db.update_task(task_id, session_refs=refs, result_summary=note, needs_human=False)
            self._transition_event(task_id, actor, EventType.GATE_APPROVED, note or "human gate approved",
                                   {"stage": task["current_stage"], "verdict": "approved"}, before=before)
            self._advance(task, "approved", allow_missing_verdict=False)
        return self._get(task_id)

    def reject_gate(self, task_id: str, feedback: str, actor: str = "admin") -> dict[str, Any]:
        with self.db.transaction():
            self._require_authenticated_human_actor(actor)
            task = self._get(task_id)
            if task["workflow_type"] == "design_first" and task["current_stage"] == "design_review":
                return self.request_design_rework(task_id, feedback, actor)
            self._require_status(task, TaskStatus.IN_REVIEW)
            if not pending_human_gate(task):
                raise EngineError("task is not waiting at a human gate")
            if not feedback.strip():
                raise EngineError("gate rejection feedback is required")
            self._record_gate_decision(task, feedback, False, actor)
            self.db.update_task(task_id, result_summary=feedback)
            self.db.add_event(task_id, actor, EventType.GATE_REJECTED, feedback,
                              {"stage": task["current_stage"], "verdict": "changes_requested"})
            self._request_changes(self._get(task_id))
        return self._get(task_id)

    def approve_design(self, task_id: str, actor: str = "admin") -> dict[str, Any]:
        """Human approval is the only transition from design_review to develop."""
        with self.db.transaction():
            self._require_authenticated_human_actor(actor)
            task = self._get(task_id)
            self._require_design_gate(task)
            self._record_gate_decision(task, "design approved", True, actor)
            manifest = self._design_manifest(task)
            develop = task_stage(task, "develop")
            refs = self._merge_session_ref(task, "design_review", {
                "approved_at": now_iso(), "approved_by": actor,
                "design": task["session_refs"].get("design", {}),
                "approved_manifest_sha256": manifest["sha256"],
                "approved_manifest": manifest["manifest"],
                "human_principal_agent_id": "human-ning",
                "human_principal_source": "authenticated_dashboard_session",
            })
            self._release(
                task, status=TaskStatus.QUEUED.value, current_stage=develop.name,
                **self._stage_fields(task, develop),
                session_refs=refs, preferred_worker_id=None, retry_count=0,
                needs_human=False, blocking_question=None, finished_at=None,
                last_progress_at=None, last_progress_message=None,
            )
            self._transition_event(task_id, actor, EventType.DESIGN_APPROVED,
                              "design_review -> develop: design approved",
                              {"stage": "develop", "approval": refs["design_review"]}, before=task)
        return self._get(task_id)

    def _design_manifest(self, task: dict[str, Any]) -> dict[str, Any]:
        """Build a stable approval snapshot from persisted design outputs."""
        import hashlib
        import json

        design = task.get("session_refs", {}).get("design", {}) or {}
        attachments = []
        for attachment_id in sorted(set(self._design_attachment_ids(task))):
            row = self.db.get_attachment(task["id"], attachment_id)
            if row:
                attachments.append({
                    "id": row["id"], "name": row["name"],
                    "size_bytes": row["size_bytes"], "sha256": row.get("sha256"),
                })
        manifest = {
            "stage_attempt_id": design.get("claim_id"),
            "summary_sha256": hashlib.sha256(
                (design.get("summary") or "").encode("utf-8")
            ).hexdigest(),
            "artifacts": design.get("artifacts") or {},
            "attachments": attachments,
        }
        canonical = json.dumps(manifest, ensure_ascii=False, sort_keys=True,
                               separators=(",", ":"), default=str).encode("utf-8")
        return {"manifest": manifest, "sha256": hashlib.sha256(canonical).hexdigest()}

    def _assert_design_approval_current(self, task: dict[str, Any]) -> None:
        if task.get("workflow_type") != WorkflowType.DESIGN_FIRST.value:
            return
        approval = task.get("session_refs", {}).get("design_review", {}) or {}
        approved_digest = approval.get("approved_manifest_sha256")
        if approved_digest and self._design_manifest(task)["sha256"] != approved_digest:
            raise EngineError(
                "approved design manifest changed; return to design_review for a new human approval"
            )

    def request_design_rework(self, task_id: str, feedback: str, actor: str = "admin") -> dict[str, Any]:
        """Restart only design with feedback and a fresh executor session."""
        with self.db.transaction():
            task = self._get(task_id)
            self._require_design_gate(task)
            if not feedback.strip():
                raise EngineError("design rework feedback is required")
            self._record_gate_decision(task, feedback, False, actor)
            design = task_stage(task, "design")
            refs = dict(task["session_refs"])
            previous = refs.pop("design", {})
            refs.pop("design_review", None)
            self._release(
                task, status=TaskStatus.QUEUED.value, current_stage=design.name,
                **self._stage_fields(task, design),
                session_refs=refs, preferred_worker_id=previous.get("worker_id"),
                retry_count=0, needs_human=False, blocking_question=None,
                finished_at=None, result_summary=None,
                last_progress_at=None, last_progress_message=None,
            )
            self._transition_event(task_id, actor, EventType.DESIGN_REWORK_REQUESTED, feedback,
                              {"stage": "design", "previous_design": previous, "design_session_reset": True}, before=task)
        return self._get(task_id)

    def complete_task(self, task_id: str, note: str = "", actor: str = "muse") -> dict[str, Any]:
        if self._is_requirement_graph_active(task_id):
            return self.accept_requirement_graph(task_id, note, actor=actor)
        # Refresh in its own committed transaction, even when the gate below rejects.
        task = self._get(task_id)
        self._require_status(task, TaskStatus.IN_REVIEW)
        if (not pending_human_gate(task)
                and (task_pr_branch(task) or task["pr_state"] != PRState.NONE.value
                     or task["pr_number"] is not None)):
            self.sync_pr_state(task_id)
        with self.db.transaction():
            task = self._get(task_id)
            self._require_status(task, TaskStatus.IN_REVIEW)
            if task["current_stage"] == "design_review":
                raise EngineError("design approval is required; use approve_design instead of complete_task")
            if pending_human_gate(task):
                raise EngineError("human acceptance is required; use approve_gate before complete_task")
            branch = task_pr_branch(task)
            if branch and task["pr_state"] not in {
                PRState.MERGED.value, PRState.NOT_REQUIRED.value,
            }:
                guidance = (
                    "Reopen and merge the PR, or attach a merged replacement with set_task_pr; "
                    "request_rework or cancel_task are also available."
                    if task["pr_state"] == PRState.CLOSED.value else
                    "Merge the PR, then retry complete_task to sync GitHub; "
                    "without GITHUB_TOKEN use set_task_pr to record the merged PR."
                )
                raise EngineError(
                    f"task {task_id} requires pr_state=merged; PR is {task['pr_state']}. "
                    f"Task remains in_review. {guidance}",
                    code="pr_not_merged", context={"pr_state": task["pr_state"]},
                )
            if branch:
                self._ensure_no_active_merge(task)
            self.db.update_task(
                task_id, status=TaskStatus.DONE.value, finished_at=now_iso(),
                needs_human=False,
            )
            self._transition_event(task_id, actor, EventType.COMPLETED, note or "accepted", before=task)
        return self._get(task_id)

    @staticmethod
    def _delegated_acceptance_timestamp(value: str | datetime) -> str:
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(
                str(value).replace("Z", "+00:00")
            )
        except (TypeError, ValueError) as exc:
            raise EngineError(
                "authorization_at must be an ISO-8601 timestamp with timezone",
                code="invalid_arguments", field="authorization_at",
            ) from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise EngineError(
                "authorization_at must include a timezone",
                code="invalid_arguments", field="authorization_at",
            )
        normalized = parsed.astimezone(timezone.utc)
        if normalized > datetime.now(timezone.utc):
            raise EngineError(
                "authorization_at cannot be in the future",
                code="invalid_arguments", field="authorization_at",
            )
        return normalized.isoformat(timespec="microseconds").replace("+00:00", "Z")

    @staticmethod
    def _delegated_acceptance_source_id(
        *, authorized_by: str, authorization_quote: str, authorization_at: str,
    ) -> str:
        normalized_by = authorized_by.strip().casefold()
        encoded = json.dumps(
            ["delegated-acceptance-authorization-v1", normalized_by,
             authorization_quote, authorization_at],
            ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def _delegated_acceptance_action_id(
        *, authorization_source_id: str, task_id: str, decision: str,
        expected_context_digest: str, reject_target: str | None,
    ) -> str:
        encoded = json.dumps(
            ["delegated-acceptance-action-v1", authorization_source_id, task_id,
             decision, expected_context_digest, reject_target],
            ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def _delegated_acceptance_audit(
        *, authorized_by: str, authorization_quote: str, authorization_at: str,
        authorization_source_id: str, verification_summary: str, decision: str,
        action_id: str, expected_context_digest: str, reject_target: str | None,
        graph_delivery_proofs: list[dict[str, Any]],
        legacy_delivery_proof: dict[str, Any] | None,
        side_effect_authorized: bool,
    ) -> dict[str, Any]:
        return {
            "delegated": True,
            "operator": "muse",
            "authorized_by": authorized_by,
            "authorization_quote": authorization_quote,
            "authorization_at": authorization_at,
            "authorization_source_id": authorization_source_id,
            "authorization_source_id_is_derived_stable_identifier": True,
            "authorization_source_id_description": (
                "Stable SHA-256 derived from normalized authorization fields. "
                "It has no canonical chat-message linkage."
            ),
            "authorization_source_id_is_canonical_message_id": False,
            "authorization_source_id_proves_authenticity": False,
            "authorization_authenticity_trust_boundary": (
                "The authenticated Muse channel self-reports authorization; "
                "the Hub does not independently verify chat content."
            ),
            "replay_protection_scope": (
                "Identical action IDs are single-use and stale visit digests fail closed. "
                "One standing authorization may produce distinct actions for different tasks "
                "or visits. A new request built from a reused old quote remains within the "
                "authenticated Muse-channel trust boundary."
            ),
            "verification_summary": verification_summary,
            "decision": decision,
            "action_id": action_id,
            "expected_context_digest": expected_context_digest,
            "reject_target": reject_target,
            "graph_delivery_proofs": graph_delivery_proofs,
            "legacy_delivery_proof": legacy_delivery_proof,
            "side_effect_authorized": side_effect_authorized,
        }

    @staticmethod
    def _require_delegated_graph_root_acceptance_locked(conn, task, runtime):
        if task.get("parent_id"):
            raise EngineError(
                "delegated root acceptance only applies to root tasks",
                code="forbidden",
            )
        root = conn.execute(
            "SELECT status,depth FROM requirements WHERE requirement_id=?",
            (runtime["root_requirement_id"],),
        ).fetchone()
        if root is None or root["depth"] != 0:
            raise EngineError(
                "delegated root acceptance only applies to a graph root",
                code="forbidden",
            )
        if task["status"] != TaskStatus.IN_REVIEW.value or not task.get("needs_human"):
            raise EngineError(
                "task is not awaiting delegated root acceptance",
                code="state_conflict",
            )
        if root["status"] != "awaiting_acceptance":
            raise EngineError(
                "Requirement graph is not awaiting final acceptance",
                code="state_conflict",
            )
        return root

    def _current_graph_code_deliveries_locked(self, conn, task: dict[str, Any]) -> list[dict[str, Any]]:
        """Return only publications from each writer's current successful attempt."""
        graph = self._load_requirement_graph(conn, task["id"])
        root_requirement_id = next(
            item.requirement_id for item in graph.requirements if item.depth == 0
        )
        latest_by_node: dict[str, GraphAttemptHistory] = {}
        for attempt in graph.attempt_history:
            current = latest_by_node.get(attempt.node_id)
            if current is None or attempt.ordinal > current.ordinal:
                latest_by_node[attempt.node_id] = attempt
        deliveries: list[dict[str, Any]] = []
        for node in graph.nodes:
            if (node.requirement_id != root_requirement_id
                    or node.kind != "agent" or not node.publishes_code):
                continue
            if node.status == "skipped":
                continue
            attempt = latest_by_node.get(node.node_id)
            if attempt is None or node.status != "succeeded" or attempt.outcome != "completed":
                if node.require_code_delivery:
                    raise EngineError(
                        f"current code delivery is missing for graph writer {node.node_key}",
                        code="missing_code_input",
                    )
                continue
            execution = attempt.session_ref.get("execution_session_ref")
            has_publication = isinstance(execution, dict) and any(
                key in execution for key in ("published_branch", "commit_sha")
            )
            if not has_publication:
                raise EngineError(
                    f"current publication proof is missing for graph writer {node.node_key}",
                    code="missing_code_input",
                )
            try:
                delivery = GraphCodeDelivery.from_attempt(
                    task["id"], task.get("repo"), node.node_id, attempt.attempt_id,
                    attempt.ordinal, attempt.session_ref,
                )
            except (TypeError, ValueError) as exc:
                raise EngineError(
                    f"current publication proof is invalid for graph writer {node.node_key}",
                    code="missing_code_input",
                ) from exc
            if node.require_code_delivery and not conn.execute(
                "SELECT 1 FROM deliverables WHERE task_id=? AND node_id=? "
                "AND code_attempt_id=? AND status='satisfied' LIMIT 1",
                (task["id"], node.node_id, attempt.attempt_id),
            ).fetchone():
                raise EngineError(
                    f"registered code delivery is missing for graph writer {node.node_key}",
                    code="missing_code_input",
                )
            deliveries.append(delivery.model_dump(mode="json"))
        return sorted(deliveries, key=lambda item: (item["node_id"], item["attempt_id"]))

    def _delegated_acceptance_context_locked(
        self, conn, task: dict[str, Any],
    ) -> tuple[str, list[dict[str, Any]], bool]:
        if task.get("parent_id"):
            raise EngineError(
                "delegated root acceptance only applies to root tasks",
                code="forbidden",
            )
        has_graph = conn.execute(
            "SELECT 1 FROM requirement_graph_runtime WHERE task_id=?", (task["id"],),
        ).fetchone() is not None
        if has_graph:
            _, runtime = self._require_graph_runtime(conn, task["id"])
            self._require_delegated_graph_root_acceptance_locked(conn, task, runtime)
            graph = self._load_requirement_graph(conn, task["id"])
            deliveries = self._current_graph_code_deliveries_locked(conn, task)
            graph_snapshot: dict[str, Any] | None = graph.model_dump(mode="json")
        else:
            if conn.execute(
                "SELECT 1 FROM requirements WHERE task_id=? LIMIT 1", (task["id"],),
            ).fetchone():
                raise EngineError(
                    "task has a Requirement graph that is not active",
                    code="graph_not_active",
                )
            if task["status"] != TaskStatus.IN_REVIEW.value:
                raise EngineError(
                    "task is not in its final root acceptance review state",
                    code="state_conflict",
                )
            if task["current_stage"] == "design_review" or pending_human_gate(task):
                raise EngineError(
                    "delegated root acceptance cannot bypass an intermediate human gate",
                    code="forbidden",
                )
            deliveries = []
            graph_snapshot = None

        task_snapshot = {
            key: task.get(key) for key in (
                "id", "parent_id", "depth", "title", "description", "acceptance_criteria",
                "workflow_type", "status", "status_revision", "current_stage", "needs_human",
                "repo", "base_branch", "integration_branch",
                "review_entry_id", "result_summary", "session_refs", "artifacts", "plan",
                "stage_routes", "stage_history", "pr_number", "pr_url", "pr_state", "pr_base",
                "merge_job_id", "merge_status", "merge_commit_sha",
            )
        }
        task_snapshot["resolved_target_base"] = target_base(task)
        task_snapshot["attachments"] = [
            dict(row) for row in conn.execute(
                "SELECT id,name,media_type,size_bytes,sha256,created_at FROM task_attachments "
                "WHERE task_id=? ORDER BY created_at,id",
                (task["id"],),
            ).fetchall()
        ]
        payload = {
            "version": "delegated-acceptance-context-v1",
            "task": task_snapshot,
            "requirement_graph": graph_snapshot,
            "current_graph_code_deliveries": deliveries,
        }
        encoded = json.dumps(
            payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True,
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest(), deliveries, has_graph

    def get_delegated_acceptance_context(self, task_ids: list[str]) -> dict[str, Any]:
        """Expose current review digests without synchronizing or creating PRs."""
        if not isinstance(task_ids, list) or not task_ids:
            raise EngineError("task_ids must contain at least one task", code="invalid_arguments")
        results: list[dict[str, Any]] = []
        for raw_task_id in task_ids:
            task_id = raw_task_id.strip() if isinstance(raw_task_id, str) else ""
            if not task_id:
                results.append({
                    "task_id": raw_task_id, "ok": False,
                    "error": {"code": "invalid_arguments", "message": "task_id must be nonblank"},
                })
                continue
            try:
                with self.db.transaction() as conn:
                    task = self._get(task_id)
                    digest, deliveries, has_graph = self._delegated_acceptance_context_locked(conn, task)
                    results.append({
                        "task_id": task_id, "ok": True,
                        "expected_context_digest": digest,
                        "graph_code_deliveries": deliveries,
                        "pr_state": task["pr_state"], "pr_number": task["pr_number"],
                        "root_kind": "requirement_graph" if has_graph else "legacy",
                    })
            except (EngineError, ValueError) as exc:
                code = exc.code if isinstance(exc, EngineError) else "state_conflict"
                results.append({
                    "task_id": task_id, "ok": False,
                    "error": {"code": code, "message": str(exc)},
                })
        return {"results": results, "failed": [item for item in results if not item["ok"]]}

    @staticmethod
    def _delegated_evidence_is_fresh(evidence: dict[str, Any]) -> bool:
        value = evidence.get("verified_at")
        if not isinstance(value, str):
            return False
        try:
            verified_at = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return False
        if verified_at.tzinfo is None or verified_at.utcoffset() is None:
            return False
        age = datetime.now(timezone.utc) - verified_at.astimezone(timezone.utc)
        return timedelta(0) <= age <= timedelta(seconds=30)

    @staticmethod
    def _legacy_unbound_delivery_metadata_conflict(task: dict[str, Any]) -> bool:
        """Reject stale publication markers when no current delivery can be bound."""
        artifacts = task.get("artifacts") or {}
        explicit_pr_state = task.get("pr_state") in {
            PRState.PENDING.value, PRState.OPEN.value,
            PRState.MERGED.value, PRState.CLOSED.value,
        }
        explicit_pr_reference = (
            (type(task.get("pr_number")) is int and task["pr_number"] > 0)
            or (isinstance(task.get("pr_url"), str) and bool(task["pr_url"].strip()))
        )
        return explicit_pr_state or explicit_pr_reference or artifacts.get("pushed") is True

    def _current_legacy_delivery_identity(self, task: dict[str, Any]) -> dict[str, Any] | None:
        """Return the current worker-published legacy code delivery, if one exists."""
        if not task.get("repo"):
            if self._legacy_unbound_delivery_metadata_conflict(task):
                raise EngineError(
                    "legacy PR or publication metadata is not bound to a current delivery",
                    code="pr_not_merged",
                )
            return None

        plan = task.get("plan") or {}
        write_stages = {
            stage["name"] for stage in plan.get("stages", [])
            if task_stage(task, stage["name"]).default_permission == "workspace-write"
        }
        has_code_writer = has_write_stage(task)
        branch = task_pr_branch(task)
        if not branch:
            if has_code_writer:
                raise EngineError(
                    "code-writing task has no verified published branch for the current review",
                    code="pr_not_merged",
                )
            if self._legacy_unbound_delivery_metadata_conflict(task):
                raise EngineError(
                    "legacy PR or publication metadata is not bound to a current delivery",
                    code="pr_not_merged",
                )
            return None
        if has_code_writer and not write_stages:
            raise EngineError(
                "code-writing task has no identifiable current writer stage",
                code="pr_not_merged",
            )
        if branch != f"agent/{task['id']}" or task["artifacts"].get("pushed") is not True:
            raise EngineError(
                "legacy published branch is not the verified task-owned branch",
                code="pr_not_merged",
            )

        commit_sha = task["artifacts"].get("commit_sha")
        if (not isinstance(commit_sha, str) or len(commit_sha) not in {40, 64}
                or any(char not in "0123456789abcdef" for char in commit_sha)):
            raise EngineError(
                "legacy published branch has no verified current commit SHA",
                code="pr_not_merged",
            )

        history = task.get("stage_history") or []
        if write_stages:
            latest_writer = next(
                (entry for entry in reversed(history) if entry.get("stage") in write_stages),
                None,
            )
            if latest_writer is None or latest_writer.get("outcome") != "completed":
                raise EngineError(
                    "current code-writing stage has no completed publication attempt",
                    code="pr_not_merged",
                )
            writer_artifacts = latest_writer.get("artifacts") or {}
            if (writer_artifacts.get("branch_name") != branch
                    or writer_artifacts.get("commit_sha") != commit_sha):
                raise EngineError(
                    "published code does not match the latest code-writing attempt",
                    code="pr_not_merged",
                )
        else:
            latest_publisher = next((
                entry for entry in reversed(history)
                if entry.get("outcome") == "completed"
                and (entry.get("artifacts") or {}).get("branch_name") == branch
                and (entry.get("artifacts") or {}).get("commit_sha") == commit_sha
            ), None)
            if latest_publisher is None:
                raise EngineError(
                    "published read-only branch is not tied to a completed task attempt",
                    code="pr_not_merged",
                )
            latest_writer = latest_publisher

        return {
            "repo": task["repo"],
            "branch_name": branch,
            "commit_sha": commit_sha,
            "base_branch": target_base(task),
            "writer_stage": latest_writer.get("stage"),
            "writer_attempt_id": latest_writer.get("attempt_id"),
            "review_entry_id": task.get("review_entry_id"),
        }

    def _current_legacy_merge_job(self, task: dict[str, Any], delivery: dict[str, Any]) -> dict[str, Any] | None:
        job_id = task.get("merge_job_id")
        if not isinstance(job_id, int):
            return None
        job = self.db.get_merge_job(job_id)
        if (not job or job.get("status") != "succeeded"
                or task.get("merge_status") != "succeeded"
                or not task.get("merge_commit_sha")
                or job.get("merge_commit_sha") != task.get("merge_commit_sha")
                or job.get("task_id") != task["id"]
                or job.get("review_entry_id") != task.get("review_entry_id")
                or job.get("repo") != delivery["repo"]
                or job.get("source_branch") != delivery["branch_name"]
                or job.get("target_branch") != delivery["base_branch"]
                or job.get("source_sha") != delivery["commit_sha"]):
            return None
        return job

    def _verify_legacy_delivery_pr_evidence(self, task: dict[str, Any]) -> dict[str, Any]:
        """Verify current legacy publication evidence without trusting cached PR state."""
        delivery = self._current_legacy_delivery_identity(task)
        verified_at = now_iso()
        if delivery is None:
            return {"proof": "no_code_delivery", "repo": task.get("repo"), "verified_at": verified_at}

        job = self._current_legacy_merge_job(task, delivery)
        if job is not None:
            return {
                **delivery, "proof": "verified_merge_job", "merge_job_id": job["id"],
                "source_sha": job["source_sha"], "merge_commit_sha": job["merge_commit_sha"],
                "verified_at": verified_at,
            }

        try:
            repo = self.github.repository(delivery["repo"])
        except GitHubError as exc:
            raise EngineError(
                f"could not verify current legacy PR or no-diff status: {exc}",
                code="pr_not_merged",
            ) from None
        number = task.get("pr_number")
        if type(number) is int and number > 0:
            try:
                pr = self.github.get(repo, number, delivery["branch_name"], delivery["base_branch"])
            except GitHubError:
                pr = None
            if (pr is not None and pr.state == PRState.MERGED
                    and pr.head_sha == delivery["commit_sha"]):
                return {
                    **delivery, "proof": "merged_pr", "pr_number": pr.number,
                    "pr_state": pr.state.value, "pr_base": pr.base,
                    "pr_head_sha": pr.head_sha, "verified_at": now_iso(),
                }

        try:
            comparison = self.github.compare_branches(
                repo, delivery["base_branch"], delivery["branch_name"],
            )
        except GitHubError as exc:
            raise EngineError(
                f"could not verify current legacy PR or no-diff status: {exc}",
                code="pr_not_merged",
            ) from None
        if comparison.head_sha != delivery["commit_sha"]:
            raise EngineError(
                "remote legacy branch no longer points to the current delivered commit",
                code="pr_not_merged",
                context={"expected_commit_sha": delivery["commit_sha"],
                         "remote_head_sha": comparison.head_sha},
            )
        if comparison.has_diff:
            raise EngineError(
                "current legacy code delivery requires a merged PR at its delivered commit",
                code="pr_not_merged",
                context={"commit_sha": delivery["commit_sha"]},
            )
        return {
            **delivery, "proof": "verified_no_diff", "base_sha": comparison.base_sha,
            "head_sha": comparison.head_sha, "verified_at": now_iso(),
        }

    def _require_legacy_delivery_evidence_locked(
        self, task: dict[str, Any], evidence: dict[str, Any],
    ) -> None:
        if not self._delegated_evidence_is_fresh(evidence):
            raise EngineError("legacy PR evidence expired before acceptance", code="pr_not_merged")
        current = self._current_legacy_delivery_identity(task)
        if evidence.get("proof") == "no_code_delivery":
            if current is not None or evidence.get("repo") != task.get("repo"):
                raise EngineError("legacy code delivery changed before acceptance", code="context_mismatch")
            return
        if current is None:
            raise EngineError("legacy code delivery disappeared before acceptance", code="context_mismatch")
        if any(evidence.get(field) != current.get(field) for field in (
            "repo", "branch_name", "commit_sha", "base_branch", "writer_stage",
            "writer_attempt_id", "review_entry_id",
        )):
            raise EngineError("legacy PR evidence is not bound to the current delivery", code="context_mismatch")
        proof = evidence.get("proof")
        if proof == "merged_pr":
            if (evidence.get("pr_state") != PRState.MERGED.value
                    or evidence.get("pr_head_sha") != current["commit_sha"]
                    or evidence.get("pr_base") != current["base_branch"]
                    or type(evidence.get("pr_number")) is not int):
                raise EngineError("legacy merged PR evidence is incomplete", code="pr_not_merged")
        elif proof == "verified_no_diff":
            if (evidence.get("head_sha") != current["commit_sha"]
                    or evidence.get("pr_number") is not None):
                raise EngineError("legacy no-diff evidence is incomplete", code="pr_not_merged")
        elif proof == "verified_merge_job":
            job = self._current_legacy_merge_job(task, current)
            if (job is None or evidence.get("merge_job_id") != job["id"]
                    or evidence.get("source_sha") != current["commit_sha"]
                    or evidence.get("merge_commit_sha") != job.get("merge_commit_sha")):
                raise EngineError("legacy merge job is not current for this delivery", code="pr_not_merged")
        else:
            raise EngineError("legacy code delivery has no accepted PR proof", code="pr_not_merged")

    def _require_delegated_pr_gate_locked(
        self, task: dict[str, Any], *, has_graph: bool,
        legacy_delivery_evidence: dict[str, Any] | None,
    ) -> None:
        self._ensure_no_active_merge(task)
        if has_graph:
            if (task_pr_branch(task) or task.get("pr_number") or task.get("pr_url")
                    or task["pr_state"] != PRState.NONE.value):
                raise EngineError(
                    "graph root PR metadata is not tied to a current graph writer delivery",
                    code="pr_not_merged",
                )
            return
        if legacy_delivery_evidence is None:
            raise EngineError("legacy current delivery evidence is missing", code="pr_not_merged")
        self._require_legacy_delivery_evidence_locked(task, legacy_delivery_evidence)

    def _verify_graph_delivery_pr_evidence(
        self, task: dict[str, Any], deliveries: list[dict[str, Any]],
        raw_delivery_prs: Any,
    ) -> list[dict[str, Any]]:
        if not isinstance(raw_delivery_prs, list):
            raise EngineError(
                "delivery_prs must be a list of current graph writer PR references",
                code="invalid_arguments", field="delivery_prs",
            )
        delivery_by_key = {
            (item["node_id"], item["attempt_id"]): item for item in deliveries
        }
        pr_by_key: dict[tuple[str, str], int] = {}
        for item in raw_delivery_prs:
            if not isinstance(item, dict):
                raise EngineError("each delivery_prs entry must be an object", code="invalid_arguments")
            node_id, attempt_id, number = item.get("node_id"), item.get("attempt_id"), item.get("pr_number")
            key = (node_id, attempt_id) if isinstance(node_id, str) and isinstance(attempt_id, str) else None
            if (key is None or key not in delivery_by_key or type(number) is not int or number <= 0
                    or key in pr_by_key):
                raise EngineError(
                    "delivery_prs must uniquely identify a current delivery by node_id, attempt_id, and positive pr_number",
                    code="invalid_arguments", field="delivery_prs",
                )
            pr_by_key[key] = number

        if deliveries and not task.get("repo"):
            raise EngineError("graph code delivery has no repository", code="pr_not_merged")
        evidence: list[dict[str, Any]] = []
        try:
            repo = self.github.repository(task["repo"]) if task.get("repo") else None
            base = target_base(task)
            for key, delivery in delivery_by_key.items():
                if key in pr_by_key:
                    pr = self.github.get(
                        repo, pr_by_key[key], delivery["branch_name"], base,
                    )
                    if pr.state != PRState.MERGED or pr.head_sha != delivery["commit_sha"]:
                        raise EngineError(
                            f"graph writer {delivery['node_id']} delivery PR is not merged at its current commit",
                            code="pr_not_merged",
                            context={"node_id": delivery["node_id"], "attempt_id": delivery["attempt_id"]},
                        )
                    evidence.append({
                        **delivery, "proof": "merged_pr", "pr_number": pr.number,
                        "pr_state": pr.state.value, "pr_base": pr.base,
                        "pr_head_sha": pr.head_sha, "base_branch": base,
                        "verified_at": now_iso(),
                    })
                else:
                    comparison = self.github.compare_branches(
                        repo, base, delivery["branch_name"],
                    )
                    if comparison.head_sha != delivery["commit_sha"]:
                        raise EngineError(
                            f"graph writer {delivery['node_id']} branch no longer points to its delivered commit",
                            code="state_conflict",
                            context={"node_id": delivery["node_id"], "attempt_id": delivery["attempt_id"]},
                        )
                    if comparison.has_diff:
                        raise EngineError(
                            f"graph writer {delivery['node_id']} delivery needs a merged PR",
                            code="pr_not_merged",
                            context={"node_id": delivery["node_id"], "attempt_id": delivery["attempt_id"]},
                        )
                    evidence.append({
                        **delivery, "proof": "verified_no_diff", "pr_number": None,
                        "base_branch": base, "base_sha": comparison.base_sha,
                        "head_sha": comparison.head_sha, "verified_at": now_iso(),
                    })
        except GitHubError as exc:
            raise EngineError(
                f"could not verify graph writer PR or no-diff status: {exc}",
                code="pr_not_merged",
            ) from None
        return evidence

    @staticmethod
    def _require_graph_delivery_evidence_locked(
        deliveries: list[dict[str, Any]], evidence: list[dict[str, Any]],
        *, expected_base: str,
    ) -> None:
        expected = {
            (item["node_id"], item["attempt_id"]): item for item in deliveries
        }
        supplied = {
            (item["node_id"], item["attempt_id"]): item for item in evidence
        }
        if set(expected) != set(supplied):
            raise EngineError(
                "graph writer PR evidence does not cover the current deliveries",
                code="state_conflict",
            )
        for key, delivery in expected.items():
            proof = supplied[key]
            if any(proof.get(field) != delivery.get(field) for field in (
                "node_id", "attempt_id", "fence", "branch_name", "commit_sha", "repo",
            )) or proof.get("proof") not in {"merged_pr", "verified_no_diff"}:
                raise EngineError(
                    "graph writer PR evidence is not bound to the current delivery",
                    code="state_conflict",
                )
            if (proof.get("base_branch") != expected_base
                    or not TaskEngine._delegated_evidence_is_fresh(proof)):
                raise EngineError(
                    "graph writer PR evidence has a stale or mismatched base",
                    code="pr_not_merged",
                )
            if proof["proof"] == "merged_pr" and (
                proof.get("pr_state") != PRState.MERGED.value
                or proof.get("pr_head_sha") != delivery["commit_sha"]
                or type(proof.get("pr_number")) is not int
            ):
                raise EngineError("graph writer PR proof is incomplete", code="pr_not_merged")
            if proof["proof"] == "verified_no_diff" and (
                proof.get("head_sha") != delivery["commit_sha"]
                or proof.get("pr_number") is not None
            ):
                raise EngineError("graph writer no-diff proof is incomplete", code="pr_not_merged")

    @staticmethod
    def _consume_delegated_acceptance_action_locked(
        conn, *, action_id: str, task_id: str, authorization_source_id: str,
        decision: str, expected_context_digest: str, reject_target: str | None,
    ) -> None:
        try:
            conn.execute(
                "INSERT INTO delegated_acceptance_actions(action_id,task_id,authorization_source_id,"
                "decision,expected_context_digest,reject_target,consumed_at) VALUES (?,?,?,?,?,?,?)",
                (action_id, task_id, authorization_source_id, decision,
                 expected_context_digest, reject_target, now_iso()),
            )
        except sqlite3.IntegrityError as exc:
            if conn.execute(
                "SELECT 1 FROM delegated_acceptance_actions WHERE action_id=?", (action_id,),
            ).fetchone():
                raise EngineError(
                    "delegated acceptance action was already consumed",
                    code="replayed_action", context={"action_id": action_id},
                ) from None
            raise

    @staticmethod
    def _normalize_delegated_reject_target(value: Any, *, has_graph: bool) -> tuple[str, str | None, bool]:
        if not isinstance(value, str) or not value.strip():
            raise EngineError(
                "reject requires an explicit root or graph target",
                code="invalid_arguments", field="reject_target",
            )
        target = value.strip()
        if not has_graph:
            if target != "root":
                raise EngineError(
                    "legacy rejection target must be 'root'",
                    code="invalid_arguments", field="reject_target",
                )
            return target, None, False
        scope, separator, node_id = target.partition(":")
        if not separator or not node_id.strip() or scope not in {"node", "side_effect"}:
            raise EngineError(
                "graph rejection target must be node:<node_id> or side_effect:<node_id>",
                code="invalid_arguments", field="reject_target",
            )
        return target, node_id.strip(), scope == "side_effect"

    def _apply_delegated_acceptance_item(
        self, item: dict[str, Any], *, authorization_source_id: str,
        authorized_by: str, authorization_quote: str, authorization_at: str,
    ) -> dict[str, Any]:
        if not isinstance(item, dict):
            raise EngineError("each item must be an object", code="invalid_arguments", field="items")
        task_id = item.get("task_id")
        if not isinstance(task_id, str) or not task_id.strip():
            raise EngineError("task_id is required for every item", code="invalid_arguments", field="task_id")
        task_id = task_id.strip()
        decision = item.get("decision")
        if not isinstance(decision, str) or decision not in {"accept", "reject"}:
            raise EngineError("decision must be accept or reject", code="invalid_arguments", field="decision")
        summary = item.get("verification_summary")
        if not isinstance(summary, str) or not summary.strip():
            raise EngineError(
                "verification_summary is required for every item",
                code="invalid_arguments", field="verification_summary",
            )
        expected_digest = item.get("expected_context_digest")
        if (not isinstance(expected_digest, str) or len(expected_digest) != 64
                or any(char not in "0123456789abcdef" for char in expected_digest)):
            raise EngineError(
                "expected_context_digest must be a lowercase SHA-256 hex digest",
                code="invalid_arguments", field="expected_context_digest",
            )

        task = self._get(task_id)
        has_graph_hint = self._is_requirement_graph_active(task_id)
        reject_target: str | None = None
        target_node_id: str | None = None
        side_effect_authorized = False
        if decision == "reject":
            reject_target, target_node_id, side_effect_authorized = self._normalize_delegated_reject_target(
                item.get("reject_target"), has_graph=has_graph_hint,
            )
        elif item.get("reject_target") is not None:
            raise EngineError(
                "accept decisions must use reject_target=null",
                code="invalid_arguments", field="reject_target",
            )
        requested_side_effect_authorization = item.get("side_effect_authorized", False)
        if type(requested_side_effect_authorization) is not bool:
            raise EngineError(
                "side_effect_authorized must be a boolean",
                code="invalid_arguments", field="side_effect_authorized",
            )
        if requested_side_effect_authorization and not side_effect_authorized:
            raise EngineError(
                "side_effect_authorized is only valid with a side_effect:<node_id> reject target",
                code="invalid_arguments", field="side_effect_authorized",
            )
        action_id = self._delegated_acceptance_action_id(
            authorization_source_id=authorization_source_id,
            task_id=task_id,
            decision=decision,
            expected_context_digest=expected_digest,
            reject_target=reject_target,
        )
        if self.db.query_one(
            "SELECT 1 FROM delegated_acceptance_actions WHERE action_id=?", (action_id,),
        ):
            raise EngineError(
                "delegated acceptance action was already consumed",
                code="replayed_action", context={"action_id": action_id},
            )

        with self.db.transaction() as conn:
            task = self._get(task_id)
            current_digest, deliveries, has_graph = self._delegated_acceptance_context_locked(conn, task)
        if current_digest != expected_digest:
            raise EngineError(
                "expected_context_digest does not match the current root review visit",
                code="context_mismatch",
                context={"current_context_digest": current_digest},
            )

        legacy_delivery_proof: dict[str, Any] | None = None
        delivery_proofs: list[dict[str, Any]] = []
        if not has_graph and item.get("delivery_prs") not in (None, []):
            raise EngineError(
                "delivery_prs is only valid for graph writer publications",
                code="invalid_arguments", field="delivery_prs",
            )
        if has_graph:
            delivery_proofs = self._verify_graph_delivery_pr_evidence(
                task, deliveries, item.get("delivery_prs", []),
            )
        else:
            legacy_delivery_proof = self._verify_legacy_delivery_pr_evidence(task)

        with self.db.transaction() as conn:
            task = self._get(task_id)
            current_digest, current_deliveries, current_is_graph = self._delegated_acceptance_context_locked(
                conn, task,
            )
            if current_digest != expected_digest:
                raise EngineError(
                    "root review context changed before delegated acceptance committed",
                    code="context_mismatch",
                    context={"current_context_digest": current_digest},
                )
            if current_is_graph != has_graph:
                raise EngineError("task kind changed during delegated acceptance", code="context_mismatch")
            self._require_delegated_pr_gate_locked(
                task, has_graph=has_graph,
                legacy_delivery_evidence=legacy_delivery_proof,
            )
            self._require_graph_delivery_evidence_locked(
                current_deliveries, delivery_proofs, expected_base=target_base(task),
            )
            if decision == "reject" and side_effect_authorized:
                if item.get("side_effect_authorized") is not True:
                    raise EngineError(
                        "side-effect graph rework requires side_effect_authorized=true for this item",
                        code="forbidden", field="side_effect_authorized",
                    )
            audit = self._delegated_acceptance_audit(
                authorized_by=authorized_by,
                authorization_quote=authorization_quote,
                authorization_at=authorization_at,
                authorization_source_id=authorization_source_id,
                verification_summary=summary,
                decision=decision,
                action_id=action_id,
                expected_context_digest=expected_digest,
                reject_target=reject_target,
                graph_delivery_proofs=delivery_proofs,
                legacy_delivery_proof=legacy_delivery_proof,
                side_effect_authorized=requested_side_effect_authorization,
            )
            self._consume_delegated_acceptance_action_locked(
                conn, action_id=action_id, task_id=task_id,
                authorization_source_id=authorization_source_id,
                decision=decision, expected_context_digest=expected_digest,
                reject_target=reject_target,
            )
            if has_graph:
                if decision == "reject":
                    result = self._request_requirement_graph_rework(
                        task_id, summary, actor="muse", node_id=target_node_id,
                        audit_payload=audit, delegated_root_acceptance=True,
                        delegated_side_effect_authorized=side_effect_authorized,
                    )
                else:
                    _, runtime = self._require_graph_runtime(conn, task_id)
                    self._require_delegated_graph_root_acceptance_locked(conn, task, runtime)
                    conn.execute(
                        "UPDATE requirements SET status='succeeded' WHERE requirement_id=?",
                        (runtime["root_requirement_id"],),
                    )
                    self.db.update_task(
                        task_id, status=TaskStatus.DONE.value, finished_at=now_iso(),
                        needs_human=False,
                    )
                    self.db.add_event(
                        task_id, "muse", EventType.COMPLETED, summary,
                        {**audit, "root_requirement_id": runtime["root_requirement_id"],
                         "execution_owner": "requirement_graph"},
                    )
                    self.cleanup.mark_terminal(task_id)
                    result = self._get(task_id)
            elif decision == "reject":
                result = self.request_rework(
                    task_id, summary, actor="muse", audit_payload=audit,
                )
            else:
                self._require_status(task, TaskStatus.IN_REVIEW)
                if task.get("parent_id") or pending_human_gate(task):
                    raise EngineError(
                        "delegated root acceptance cannot bypass an intermediate human gate",
                        code="forbidden",
                    )
                self.db.update_task(
                    task_id, status=TaskStatus.DONE.value, finished_at=now_iso(),
                    needs_human=False,
                )
                self._transition_event(
                    task_id, "muse", EventType.COMPLETED, summary, audit, before=task,
                )
                result = self._get(task_id)
        return {"task_id": task_id, "ok": True, "decision": decision,
                "action_id": action_id, "task": summarize(result)}

    def delegated_acceptance(
        self, items: list[dict[str, Any]], *, authorized_by: str,
        authorization_quote: str, authorization_at: str | datetime,
    ) -> dict[str, Any]:
        """Apply per-task delegated decisions, each bound to one immutable review visit."""
        if not isinstance(items, list) or not items:
            raise EngineError("items must contain at least one decision", code="invalid_arguments")
        if not isinstance(authorized_by, str) or authorized_by.strip().casefold() != "ning":
            raise EngineError(
                "authorized_by must identify the authorized owner Ning",
                code="invalid_arguments", field="authorized_by",
            )
        if not isinstance(authorization_quote, str) or not authorization_quote.strip():
            raise EngineError(
                "authorization_quote is required", code="invalid_arguments", field="authorization_quote",
            )
        normalized_by = authorized_by.strip().casefold()
        normalized_at = self._delegated_acceptance_timestamp(authorization_at)
        authorization_source_id = self._delegated_acceptance_source_id(
            authorized_by=normalized_by,
            authorization_quote=authorization_quote,
            authorization_at=normalized_at,
        )
        results: list[dict[str, Any]] = []
        for item in items:
            try:
                results.append(self._apply_delegated_acceptance_item(
                    item,
                    authorization_source_id=authorization_source_id,
                    authorized_by="Ning",
                    authorization_quote=authorization_quote,
                    authorization_at=normalized_at,
                ))
            except EngineError as exc:
                results.append({
                    "task_id": item.get("task_id") if isinstance(item, dict) else None,
                    "ok": False,
                    "decision": item.get("decision") if isinstance(item, dict) else None,
                    "error": {"code": exc.code, "message": str(exc), **exc.context},
                })
            except ValueError as exc:
                results.append({
                    "task_id": item.get("task_id") if isinstance(item, dict) else None,
                    "ok": False,
                    "decision": item.get("decision") if isinstance(item, dict) else None,
                    "error": {"code": "state_conflict", "message": str(exc)},
                })
        succeeded = [item["task_id"] for item in results if item["ok"]]
        failed = [item for item in results if not item["ok"]]
        return {
            "authorization_source_id": authorization_source_id,
            "authorization_source_id_is_canonical_message_id": False,
            "authorization_source_id_proves_authenticity": False,
            "results": results,
            "succeeded": succeeded,
            "failed": failed,
            "partial_failure": bool(succeeded and failed),
        }

    def _graph_started_downstream_nodes_locked(
        self, conn, task_id: str, nodes: list[dict[str, Any]],
    ) -> dict[str, list[str]]:
        """Return started descendants for every Node in the frozen DAG."""
        outgoing: dict[str, set[str]] = {node["node_id"]: set() for node in nodes}
        for node in nodes:
            for predecessor in node["depends_on"]:
                if predecessor in outgoing:
                    outgoing[predecessor].add(node["node_id"])

        child_rows = conn.execute(
            "SELECT child.parent_node_id,node.node_id "
            "FROM requirements AS child JOIN nodes AS node "
            "ON node.requirement_id=child.requirement_id "
            "WHERE child.task_id=? AND child.depth=1",
            (task_id,),
        ).fetchall()
        for row in child_rows:
            if row["parent_node_id"] in outgoing:
                outgoing[row["parent_node_id"]].add(row["node_id"])

        started_by_attempt = {
            row["node_id"] for row in conn.execute(
                "SELECT DISTINCT node_id FROM attempt_history WHERE task_id=?", (task_id,),
            ).fetchall()
        }
        status_by_id = {node["node_id"]: node["status"] for node in nodes}
        started_statuses = {
            "running", "waiting_children", "in_review", "needs_review", "blocked",
            "succeeded", "failed", "cancelled", "skipped",
        }
        result: dict[str, list[str]] = {}
        for node in nodes:
            seen: set[str] = set()
            pending = list(outgoing[node["node_id"]])
            while pending:
                descendant = pending.pop()
                if descendant in seen:
                    continue
                seen.add(descendant)
                pending.extend(outgoing.get(descendant, ()))
            result[node["node_id"]] = sorted(
                descendant for descendant in seen
                if (status_by_id.get(descendant) in started_statuses
                    or descendant in started_by_attempt)
            )
        return result

    @staticmethod
    def _graph_verdict_reopen_permissions_are_safe_locked(
        conn, task_id: str, node: dict[str, Any], *,
        allow_workspace_write: bool = False, t704_exception: bool = False,
        t704_a_retry_attempt_ids: frozenset[str] = frozenset(),
    ) -> bool:
        """Prove a reopened review has only known read/verdict permissions.

        Historical effective snapshots matter as much as the current Node
        contract: a previously granted task mutation would already have had
        its external effect, so reopening cannot safely pretend it was absent.
        """
        safe_permissions = set(_VERDICT_REOPEN_SAFE_PERMISSIONS)
        workspace_write = node.get("permission_mode") == "workspace-write"
        if node.get("permission_mode") not in {"readonly", "workspace-write"}:
            return False
        if workspace_write:
            # ``code.write`` is required by the workspace-write contract, but
            # it is safe to preserve a verdict attempt only for a sealed
            # report/test checkout that cannot publish code.  ``auto`` output
            # is deliberately rejected even when code.push is absent because
            # the worker still auto-commits and verifies the remote branch.
            if not allow_workspace_write or node.get("code_output") != "none":
                return False
            try:
                if GraphNode.model_validate(node).publishes_code:
                    return False
            except (TypeError, ValueError):
                return False
            safe_permissions.add("code.write")
            # The generic recovery route never reopens a workspace-write
            # verdict carrying the host-operation capability.  T-704 has a
            # separate, explicitly authorized one-time exception below.
            if not t704_exception and "server-ops" in node["required_capabilities"]:
                return False
        required = set(node.get("required_permissions") or [])
        ceiling = set(node.get("session_permissions_max") or [])
        historical_permissions = safe_permissions | ({"code.push"} if t704_exception else set())
        if (not required <= safe_permissions
                or not ceiling <= historical_permissions
                or not required <= ceiling):
            return False
        if node.get("require_code_delivery") or conn.execute(
            "SELECT 1 FROM requirements WHERE task_id=? AND parent_node_id=?",
            (task_id, node["node_id"]),
        ).fetchone():
            return False

        attempts = conn.execute(
            "SELECT attempt_id,owner_kind,executor,outcome,permissions_snapshot_json,"
            "capabilities_snapshot_json,session_ref_json FROM attempt_history "
            "WHERE task_id=? AND node_id=? ORDER BY ordinal",
            (task_id, node["node_id"]),
        ).fetchall()
        if not attempts:
            return False
        for attempt in attempts:
            if attempt["owner_kind"] != "agent" or attempt["executor"] in {None, "human"}:
                return False
            # Dot's create_task surface is separately controlled by OAuth
            # scopes, which are not frozen in AttemptHistory. Without that
            # historical scope snapshot, a Dot review cannot prove this
            # verdict-only reset had no task side effects.
            if attempt["executor"] == "dot":
                return False
            try:
                snapshot = json.loads(attempt["permissions_snapshot_json"])
                capabilities = json.loads(attempt["capabilities_snapshot_json"])
                session_ref = json.loads(attempt["session_ref_json"])
            except (TypeError, json.JSONDecodeError):
                return False
            if (not isinstance(snapshot, list)
                    or any(not isinstance(permission, str) for permission in snapshot)
                    or not isinstance(capabilities, list)
                    or any(not isinstance(capability, str) for capability in capabilities)
                    or not isinstance(session_ref, dict)):
                return False
            if not set(node["required_capabilities"]) <= set(capabilities):
                return False
            if workspace_write and not t704_exception and "server-ops" in capabilities:
                return False
            effective = set(snapshot)
            if (not required <= effective
                    or not effective <= ceiling
                    or not effective <= historical_permissions):
                return False
            if workspace_write:
                # ``code_output=none`` is persisted in the claim snapshot. The
                # generic and B paths require proof on every attempt. Only the
                # exact, event-bound A retries may carry residual-risk approval.
                if session_ref.get("code_output") != "none":
                    return False
                execution = session_ref.get("execution_session_ref")
                if ((execution is not None and not isinstance(execution, dict))
                        or (isinstance(execution, dict) and "code_output" in execution
                            and execution.get("code_output") != "none")
                        or TaskEngine._graph_session_ref_has_publication_or_side_effect(session_ref)):
                    return False
                proof_is_required = attempt["attempt_id"] not in t704_a_retry_attempt_ids
                if (proof_is_required and (not isinstance(execution, dict)
                                           or execution.get("no_code_changes_verified") is not True)):
                    return False
        return True

    @staticmethod
    def _graph_session_ref_has_publication_or_side_effect(session_ref: dict[str, Any]) -> bool:
        """Reject worker/session evidence that could have caused an external effect.

        A reviewer can consume a frozen upstream delivery, so the recursive
        scan intentionally skips ``upstream_artifacts`` and the equivalent
        ``current_delivery`` checkout binding. Publication proof for the
        reviewed attempt is stored at the attempt root or under
        ``execution_session_ref`` and remains fail-closed when any known marker
        is present.
        """
        def visit(value: Any) -> bool:
            if isinstance(value, dict):
                for key, nested in value.items():
                    if value is session_ref and key in {"upstream_artifacts", "current_delivery"}:
                        continue
                    if key in _VERDICT_REOPEN_PUBLICATION_KEYS:
                        return True
                    if visit(nested):
                        return True
            elif isinstance(value, list):
                return any(visit(item) for item in value)
            return False

        return visit(session_ref)

    def _t704_recovery_context_locked(
        self, conn, task_id: str, failed_node_id: str, downstream_node_id: str,
    ) -> tuple[dict[str, Any], RequirementGraph]:
        if (task_id != _T704_RECOVERY_TASK_ID
                or failed_node_id != _T704_RECOVERY_FAILED_NODE_ID
                or downstream_node_id != _T704_RECOVERY_DOWNSTREAM_NODE_ID):
            raise EngineError("wrong T-704 recovery target", code="forbidden")
        task, runtime = self._require_graph_runtime(conn, task_id)
        try:
            graph = self._load_requirement_graph(conn, task_id)
        except (ValueError, TypeError) as exc:
            raise EngineError("invalid recovery graph or history", code="state_conflict") from exc
        # Hash the full frozen contracts, routing, attempts and evidence. Return
        # only the binding and public statuses, never the session snapshots.
        snapshot = {
            "runtime": runtime, "graph": graph.model_dump(mode="json"),
            "task": {key: task.get(key) for key in (
                "status", "status_revision", "blocking_question", "needs_human", "updated_at",
            )},
        }
        return {
            "task_id": task_id, "failed_node_id": failed_node_id,
            "downstream_node_id": downstream_node_id,
            "context_digest": hashlib.sha256(canonical_json(snapshot).encode()).hexdigest(),
            "task_status": task["status"],
            "root_status": graph.requirements[0].status,
            "node_statuses": {node.node_id: node.status for node in graph.nodes},
        }, graph

    def get_delegated_one_time_graph_recovery_context(
        self, task_id: str, failed_node_id: str, downstream_node_id: str,
    ) -> dict[str, Any]:
        with self.db.read_snapshot():
            context, _ = self._t704_recovery_context_locked(
                self.db._conn, task_id, failed_node_id, downstream_node_id,
            )
            return context

    @staticmethod
    def _require_t704_recovery_state(
        context: dict[str, Any], graph: RequirementGraph, *, over_limit: bool = False,
        conn=None, timeout_retry: bool = False,
    ) -> frozenset[str]:
        expected = ("blocked", "needs_review", "succeeded") if over_limit and not timeout_retry else (
            "failed", "failed", "failed",
        )
        nodes = {node.node_key: node for node in graph.nodes}
        chain = ("develop", "independent_test", "cue_verify", "ning_release_decision", "deploy")
        if ((context["task_status"], context["root_status"]) != expected[:2]
                or len(graph.requirements) != 1 or len(graph.nodes) != 10
                or not set(chain) <= nodes.keys()
                or any(node.status != "succeeded" for node in graph.nodes if node.node_key not in chain)
                or any(nodes[prev].node_id not in nodes[key].depends_on
                       for prev, key in zip(chain, chain[1:]))):
            raise EngineError("unexpected T-704 graph state or dependencies", code="state_conflict")
        develop, review, cue, gate, deploy = (nodes[key] for key in chain)
        if (develop.node_id != context["failed_node_id"] or develop.kind != "agent"
                or develop.status != expected[2] or review.node_id != context["downstream_node_id"]
                or review.status != "blocked" or review.kind != "agent"
                or not review.require_verdict or review.on_reject != develop.node_id
                or review.permission_mode != "workspace-write" or review.code_output != "none"
                or review.workspace_policy != "isolated_checkout"
                or review.required_capabilities != ["server-ops"]
                or set(review.required_permissions) != {
                    "task.claim", "task.submit", "code.read", "code.write", "project.view",
                }
                or set(review.session_permissions_max) != {*review.required_permissions, "code.push"}
                or gate.kind != "approval" or not gate.required_gate
                or cue.kind != "agent" or deploy.kind != "agent"
                or any(node.status != "blocked" for node in (cue, gate, deploy))):
            raise EngineError("T-704 recovery contract changed", code="state_conflict")
        tail = {cue.node_id, gate.node_id, deploy.node_id}
        reviews = sorted(
            (a for a in graph.attempt_history if a.node_id == review.node_id),
            key=lambda attempt: attempt.ordinal,
        )
        rejections = [
            attempt for attempt in reviews
            if attempt.outcome == "rejected" and attempt.verdict == "changes_requested"
        ]
        known_a_retry_ids = (
            TaskEngine._t704_a_known_failed_retry_ids_locked(conn, review.node_id, reviews)
            if over_limit and conn is not None else frozenset()
        )
        known_risk_ids = known_a_retry_ids
        if over_limit and len(rejections) >= 4:
            known_risk_ids |= TaskEngine._t704_additional_rejections_locked(
                conn, review.node_id, reviews, rejections, known_a_retry_ids,
            )
        # Provider/network failures consume attempts, not rejection rounds. T-704's
        # sixth review attempt is its third rejection after three failed retries.
        if (any(a.outcome == "running" or a.node_id in tail for a in graph.attempt_history)
                or (over_limit and (not known_a_retry_ids
                                    or len(reviews) != len(rejections) + len(known_risk_ids)))
                or (not over_limit and (len(rejections) != 2
                                        or [a.ordinal for a in reviews] != [1, 2]))
                or (over_limit and [a.ordinal for a in reviews] != list(range(1, len(reviews) + 1)))
                or any(a.outcome not in ({"rejected", "failed", "blocked"}
                                         if over_limit else {"rejected"})
                       or (a.outcome == "rejected" and a.verdict != "changes_requested")
                       or (a.outcome != "rejected" and
                           (a.verdict is not None or a.attempt_id not in known_risk_ids))
                       or a.executor != "codex"
                       or a.session_ref.get("permission_mode") != "workspace-write"
                       or a.session_ref.get("worker_id") != OSAKA_GRAPH_WORKER_ID
                       or "server-ops" not in a.capabilities_snapshot
                       for a in reviews)
                or reviews[-1].attempt_id != rejections[-1].attempt_id
                or any(d.node_id == review.node_id and d.code_delivery is not None
                       for d in graph.deliverables)):
            raise EngineError("unexpected T-704 attempt or publication history", code="state_conflict")

        if over_limit and (
            review.max_reject_rounds != 2 or not develop.publishes_code
            or any(TaskEngine._graph_session_ref_has_publication_or_side_effect(a.session_ref)
                   for a in reviews)
            or any(
                not isinstance(a.session_ref.get("execution_session_ref"), dict)
                or a.session_ref["execution_session_ref"].get("no_code_changes_verified") is not True
                for a in rejections
            )
            or any(d.node_id in tail and d.code_delivery is not None for d in graph.deliverables)
        ):
            raise EngineError("unexpected rejection limit or delivery state", code="state_conflict")
        return known_risk_ids

    @staticmethod
    def _t704_event_locked(conn, event_id: int, actor: str, event_type: str):
        row = conn.execute(
            "SELECT content,payload_json FROM task_events "
            "WHERE task_id=? AND id=? AND actor=? AND event_type=?",
            (_T704_RECOVERY_TASK_ID, event_id, actor, event_type),
        ).fetchone()
        if row is None:
            return {}, None
        try:
            payload = json.loads(row["payload_json"])
        except (TypeError, json.JSONDecodeError):
            return {}, None
        return (payload, row["content"]) if isinstance(payload, dict) else ({}, None)

    @staticmethod
    def _require_t704_prior_use_locked(
        conn, target: tuple[str, str, str], event_id: int, prior: ReworkGrant, number: int,
        previous: GraphAttemptHistory, risks: frozenset[str],
    ) -> tuple[str, dict[str, Any]]:
        """Accept a prior use only if its audit and old or new ledger agree."""
        audit, feedback = TaskEngine._t704_event_locked(
            conn, event_id, "muse", "requirement_graph_rejection_limit_rework",
        )
        consumed = conn.execute(
            "SELECT 1 FROM graph_rework_authorizations WHERE authorization_id=? AND task_id=? "
            "UNION ALL SELECT 1 FROM graph_rework_authorization_uses WHERE authorization_id=? AND task_id=?",
            (prior.authorization_id, target[0], prior.authorization_id, target[0]),
        ).fetchone()
        delivery = audit.get("delivery")
        previous_execution = previous.session_ref.get("execution_session_ref")
        digest = audit.get("expected_context_digest")
        expected_risk = asdict(prior.risk_acceptance) if prior.risk_acceptance else None
        if (not consumed or audit.get("operator") != "muse"
                or audit.get("task_id") != target[0] or audit.get("develop_node_id") != target[1]
                or audit.get("downstream_node_id") != target[2]
                or audit.get("authorized_by") != prior.authorized_by
                or audit.get("authorization_id") != prior.authorization_id
                or audit.get("authorization_quote") != prior.authorization_quote
                or audit.get("authorization_at") != prior.authorization_at
                or not feedback or audit.get("feedback") != feedback
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or type(audit.get("rejection_round")) is not int or audit["rejection_round"] != number
                or type(audit.get("max_reject_rounds")) is not int or audit["max_reject_rounds"] != 2
                or audit.get("review_attempt_id") != previous.attempt_id
                or audit.get("host_side_effects_verified_absent") is not False
                or audit.get("residual_risk_attempt_ids") != sorted(risks)
                or audit.get("risk_acceptance") != expected_risk
                or not isinstance(delivery, dict) or delivery.get("node_id") != target[1]
                or previous.session_ref.get("upstream_artifacts") != [delivery]
                or not isinstance(previous_execution, dict)
                or previous_execution.get("observed_head") != delivery.get("commit_sha")):
            raise EngineError("invalid prior T-704 rework consumption", code="state_conflict")
        return feedback, audit

    @staticmethod
    def _t704_additional_rejections_locked(
        conn, review_node_id: str, reviews: list[GraphAttemptHistory],
        rejections: list[GraphAttemptHistory], prior_risks: frozenset[str],
    ) -> frozenset[str]:
        """Check the chain of consumed grants. Only round four has two extra proof gaps."""
        target = (_T704_RECOVERY_TASK_ID, _T704_RECOVERY_FAILED_NODE_ID, review_node_id)
        if (conn is None or len(reviews) < 9 or len(rejections) < 4
                or [a.ordinal for a in reviews] != list(range(1, len(reviews) + 1))):
            raise EngineError("incomplete T-704 review history", code="state_conflict")
        read_event = partial(TaskEngine._t704_event_locked, conn)
        worker = f"worker:{OSAKA_GRAPH_WORKER_ID}"

        def bound(payload: dict[str, Any], attempt: GraphAttemptHistory, *, optional_fence=False) -> bool:
            return (payload.get("node_id") == review_node_id
                    and payload.get("attempt_id") == attempt.attempt_id
                    and ((optional_fence and "fence" not in payload)
                         or (type(payload.get("fence")) is int and payload["fence"] == attempt.ordinal)))

        def require_claim(attempt: GraphAttemptHistory, event_id: int, attempt_id: str, outcome: str):
            claim, _ = read_event(event_id, worker, "requirement_graph_node_claimed")
            if (attempt.attempt_id != attempt_id or attempt.outcome != outcome
                    or type(attempt.session_ref.get("fence")) is not int
                    or attempt.session_ref["fence"] != attempt.ordinal
                    or not bound(claim, attempt) or claim.get("worker_id") != OSAKA_GRAPH_WORKER_ID
                    or claim.get("executor") != attempt.executor
                    or claim.get("agent_id") != attempt.owner_id):
                raise EngineError("invalid T-704 review claim", code="state_conflict")

        extra_risks = frozenset()
        for number, current in enumerate(rejections[3:], start=4):
            previous = rejections[number - 2]
            prior = REWORK_GRANTS.get((*target, number - 1))
            grant = REWORK_GRANTS.get((*target, number))
            if prior is None or grant is None or grant.rejection is None:
                raise EngineError("missing T-704 rejection binding", code="state_conflict")
            binding = grant.rejection
            TaskEngine._require_t704_prior_use_locked(
                conn, target, binding.prior_use_event_id, prior, number - 1, previous, prior_risks | extra_risks,
            )
            require_claim(current, binding.claim_event_id, binding.review_attempt_id, "rejected")
            rejection, _ = read_event(binding.rejection_event_id, worker, "requirement_graph_node_rejected")
            upstream = current.session_ref.get("upstream_artifacts")
            execution = current.session_ref.get("execution_session_ref")
            if (current.ordinal != binding.review_fence or not bound(rejection, current, optional_fence=True)
                    or rejection.get("verdict") != "changes_requested"
                    or type(rejection.get("rejection_round")) is not int or rejection["rejection_round"] != number
                    or type(rejection.get("max_reject_rounds")) is not int or rejection["max_reject_rounds"] != 2
                    or rejection.get("on_reject") != target[1]
                    or not isinstance(upstream, list) or len(upstream) != 1 or not isinstance(upstream[0], dict)
                    or upstream[0].get("node_id") != target[1]
                    or upstream[0].get("attempt_id") != binding.writer_attempt_id
                    or type(upstream[0].get("fence")) is not int or upstream[0]["fence"] != binding.writer_fence
                    or upstream[0].get("commit_sha") != binding.commit_sha
                    or not isinstance(execution, dict) or execution.get("observed_head") != binding.commit_sha):
                raise EngineError("invalid T-704 rejection or delivery", code="state_conflict")

            if number != 4:
                if grant.risk_acceptance is not None or current.ordinal != previous.ordinal + 1:
                    raise EngineError("unexpected additional T-704 retry", code="state_conflict")
                continue

            risk = grant.risk_acceptance
            if risk is None or current.ordinal != 9 or previous.ordinal != 6:
                raise EngineError("missing T-704 round 4 risk acceptance", code="state_conflict")
            clarified, failed = reviews[6:8]
            require_claim(clarified, 82796, "1861ab000bbe494d801a575e79cad261", "blocked")
            require_claim(failed, 82819, "fe0c4f3b66744deba47cc64f6bdc0eb3", "failed")
            clarification, _ = read_event(
                risk.clarification_event_id, "executor", "requirement_graph_clarification_requested",
            )
            answer, _ = read_event(82818, "muse", "clarification_answered")
            finish, _ = read_event(risk.failed_finish_event_id, worker, "requirement_graph_node_finished")
            reopened, _ = read_event(82850, "muse", "requirement_graph_node_reopened")
            if (clarified.session_ref.get("upstream_artifacts") != upstream
                    or failed.session_ref.get("upstream_artifacts") != upstream
                    or not bound(clarification, clarified)
                    or clarification.get("worker_id") != OSAKA_GRAPH_WORKER_ID
                    or clarification.get("execution_owner") != "requirement_graph"
                    or answer.get("execution_owner") != "requirement_graph"
                    or answer.get("node_ids") != [review_node_id]
                    or not bound(finish, failed) or finish.get("outcome") != "failed"
                    or "verdict" not in finish or finish["verdict"] is not None
                    or reopened.get("node_id") != review_node_id
                    or reopened.get("previous_attempt_id") != failed.attempt_id
                    or type(reopened.get("previous_fence")) is not int or reopened["previous_fence"] != 8
                    or reopened.get("previous_outcome") != "failed"):
                raise EngineError("invalid T-704 round 4 event history", code="state_conflict")
            extra_risks = frozenset({clarified.attempt_id, failed.attempt_id})
        return extra_risks

    @staticmethod
    def _t704_a_known_failed_retry_ids_locked(
        conn, review_node_id: str, reviews: list[GraphAttemptHistory],
    ) -> frozenset[str]:
        """Resolve only T-704's three authorized, failed provider retries from immutable events."""
        if conn is None or review_node_id != _T704_RECOVERY_DOWNSTREAM_NODE_ID:
            return frozenset()

        read_event = partial(TaskEngine._t704_event_locked, conn)
        b_payload, _ = read_event(
            _T704_A_B_RECOVERY_EVENT_ID, "muse", "requirement_graph_one_time_recovery",
        )
        if (b_payload.get("authorization_id") != _T704_RECOVERY_AUTHORIZATION_ID
                or not conn.execute(
                    "SELECT 1 FROM graph_recovery_authorizations WHERE authorization_id=? AND task_id='T-704'",
                    (_T704_RECOVERY_AUTHORIZATION_ID,),
                ).fetchone()):
            return frozenset()

        by_ordinal = {attempt.ordinal: attempt for attempt in reviews}
        worker = f"worker:{OSAKA_GRAPH_WORKER_ID}"

        def matches_claim(event_id: int, attempt: GraphAttemptHistory) -> bool:
            claim, _ = read_event(event_id, worker, "requirement_graph_node_claimed")
            return (claim.get("node_id") == review_node_id
                    and claim.get("attempt_id") == attempt.attempt_id
                    and type(claim.get("fence")) is int and claim["fence"] == attempt.ordinal)

        retry_ids: set[str] = set()
        for claim_id, finish_id, ordinal in _T704_A_RETRY_HISTORY:
            attempt = by_ordinal.get(ordinal)
            if (attempt is None or attempt.outcome != "failed" or attempt.verdict is not None
                    or attempt.executor != "codex" or not matches_claim(claim_id, attempt)):
                return frozenset()
            finish, content = read_event(finish_id, worker, "requirement_graph_node_finished")
            try:
                error_content = json.loads(content)
            except (TypeError, json.JSONDecodeError):
                return frozenset()
            if (finish.get("node_id") != review_node_id
                    or finish.get("attempt_id") != attempt.attempt_id
                    or type(finish.get("fence")) is not int or finish["fence"] != ordinal
                    or finish.get("outcome") != "failed" or finish.get("verdict") is not None
                    or error_content != {"error": {"message": "Upstream request failed",
                                                    "type": "upstream_error"}}):
                return frozenset()
            retry_ids.add(attempt.attempt_id)

        for claim_id, rejection_id, ordinal, rejection_round in _T704_A_REJECTION_EVENT_HISTORY:
            attempt = by_ordinal.get(ordinal)
            if (attempt is None or attempt.outcome != "rejected"
                    or attempt.verdict != "changes_requested" or not matches_claim(claim_id, attempt)):
                return frozenset()
            payload, _ = read_event(rejection_id, worker, "requirement_graph_node_rejected")
            # Rejections bind the attempt by ID. The review fence is on its
            # claim, while rework_target_fence belongs to the upstream writer.
            if (payload.get("node_id") != review_node_id
                    or payload.get("attempt_id") != attempt.attempt_id
                    or ("fence" in payload and (type(payload["fence"]) is not int
                                                or payload["fence"] != ordinal))
                    or payload.get("verdict") != "changes_requested"
                    or type(payload.get("rejection_round")) is not int
                    or payload["rejection_round"] != rejection_round
                    or payload.get("max_reject_rounds") != 2
                    or payload.get("on_reject") != _T704_RECOVERY_FAILED_NODE_ID):
                return frozenset()

        reopened, reason = read_event(_T704_A_REOPEN_EVENT_ID, "muse", "requirement_graph_node_reopened")
        if (not (reason or "").startswith("independent_test 上一轮不是 verdict 打回：")
                or reopened.get("node_id") != review_node_id
                or reopened.get("previous_outcome") != "failed"
                or reopened.get("previous_fence") != 5
                or reopened.get("previous_attempt_id") != by_ordinal[5].attempt_id):
            return frozenset()
        return frozenset(retry_ids)

    def delegated_one_time_graph_recovery(
        self, task_id: str, failed_node_id: str, downstream_node_id: str, *,
        authorized_by: str, authorization_quote: str, authorization_at: str,
        authorization_id: str, expected_context_digest: str, reason: str, actor: str = "muse",
    ) -> dict[str, Any]:
        """Consume Ning's authorization and reopen via the normal graph preflight and rollup."""
        if (actor != "muse" or authorized_by != _T704_RECOVERY_AUTHORIZED_BY
                or authorization_quote != _T704_RECOVERY_AUTHORIZATION_QUOTE
                or authorization_at != _T704_RECOVERY_AUTHORIZATION_AT
                or authorization_id != _T704_RECOVERY_AUTHORIZATION_ID
                or reason != _T704_RECOVERY_REASON):
            raise EngineError("invalid T-704 authorization or risk acceptance", code="forbidden")
        with self.db.transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM graph_recovery_authorizations WHERE authorization_id=?",
                (authorization_id,),
            ).fetchone():
                raise EngineError("authorization already consumed", code="authorization_replayed")
            context, graph = self._t704_recovery_context_locked(
                conn, task_id, failed_node_id, downstream_node_id,
            )
            if context["context_digest"] != expected_context_digest:
                raise EngineError("T-704 graph context changed", code="context_mismatch")
            self._require_t704_recovery_state(context, graph)
            conn.execute(
                "INSERT INTO graph_recovery_authorizations(authorization_id,task_id,consumed_at) "
                "VALUES (?,?,?)", (authorization_id, task_id, now_iso()),
            )
            result = self._request_requirement_graph_rework(
                task_id, reason, actor=actor, node_id=failed_node_id,
                authorized_review_id=downstream_node_id,
            )
            rework = result["graph_rework"]
            if (rework["reset_review_node_ids"] != [downstream_node_id]
                    or rework["task_status"] != "running" or rework["root_status"] != "running"):
                raise EngineError("unexpected T-704 recovery result", code="state_conflict")
            audit = {
                "task_id": task_id, "failed_node_id": failed_node_id,
                "downstream_node_id": downstream_node_id, "operator": actor,
                "authorized_by": authorized_by, "authorization_quote": authorization_quote,
                "authorization_at": authorization_at, "authorization_id": authorization_id,
                "expected_context_digest": expected_context_digest,
                "reason": reason, "residual_risk_accepted": True,
                "old_status": {"task": "failed", "root": "failed", "failed_node": "failed",
                               "downstream_node": "blocked"},
                "new_status": {"task": "running", "root": "running", "failed_node": "pending",
                               "downstream_node": "pending"},
                "pending_dependency_node_ids": rework["reset_blocked_descendant_node_ids"],
            }
            self.db.add_event(
                task_id, actor, EventType.REQUIREMENT_GRAPH_ONE_TIME_RECOVERY, reason, audit,
            )
            return audit

    @staticmethod
    def _t704_rework_grant(
        context: dict[str, Any], graph: RequirementGraph,
    ) -> tuple[ReworkGrant | None, list[GraphAttemptHistory]]:
        develop, review = context["failed_node_id"], context["downstream_node_id"]
        rejections = [
            a for a in graph.attempt_history if a.node_id == review
            and a.outcome == "rejected" and a.verdict == "changes_requested"
        ]
        key = (context["task_id"], develop, review, len(rejections))
        if context["task_status"] != "failed":
            return REWORK_GRANTS.get(key), rejections
        checkpoint = CHECKPOINT_RETRY_GRANTS.get(key)
        if checkpoint and isinstance(checkpoint.timeout, CheckpointRetryBinding):
            latest = max((a for a in graph.attempt_history if a.node_id == develop),
                         key=lambda a: a.ordinal, default=None)
            if (latest and latest.outcome == "failed" and latest.ordinal == checkpoint.timeout.fence
                    and latest.attempt_id == checkpoint.timeout.attempt_id):
                return checkpoint, rejections
        return TIMEOUT_RETRY_GRANTS.get(key), rejections

    def get_t704_rejection_limit_context(self) -> dict[str, Any]:
        with self.db.read_snapshot():
            context, graph = self._t704_recovery_context_locked(
                self.db._conn, _T704_RECOVERY_TASK_ID, _T704_RECOVERY_FAILED_NODE_ID,
                _T704_RECOVERY_DOWNSTREAM_NODE_ID,
            )
            grant, _ = self._t704_rework_grant(context, graph)
            if grant and isinstance(grant.timeout, CheckpointRetryBinding):
                context["required_feedback"] = grant.timeout.feedback
            return context

    @staticmethod
    def _t704_timeout_delivery_locked(
        conn, graph: RequirementGraph, target: tuple[str, str, str], number: int,
        binding: TimeoutRetryBinding | CheckpointRetryBinding,
        review: GraphAttemptHistory, risks: frozenset[str],
        repo: str,
    ) -> tuple[dict[str, Any], GraphAttemptHistory, ReworkGrant]:
        """Recover the reviewed delivery from its writer, never from the failed checkout."""
        task_id, node_id, review_id = target
        prior = REWORK_GRANTS.get((*target, number))
        if prior is None or prior.rejection is None:
            raise EngineError("missing prior T-704 grant", code="state_conflict")
        checkpoint = binding if isinstance(binding, CheckpointRetryBinding) else None
        retry = TIMEOUT_RETRY_GRANTS.get((*target, number))
        if retry is None or not isinstance(retry.timeout, TimeoutRetryBinding):
            raise EngineError("missing T-704 timeout grant", code="state_conflict")
        first = retry.timeout
        feedback, _ = TaskEngine._require_t704_prior_use_locked(
            conn, target, first.prior_use_event_id, prior, number, review, risks,
        )
        writers = sorted((a for a in graph.attempt_history if a.node_id == node_id), key=lambda a: a.ordinal)
        rejection = prior.rejection
        last_fence = rejection.writer_fence + (3 if checkpoint else 2)
        if [a.ordinal for a in writers] != list(range(1, last_fence + 1)):
            raise EngineError("missing T-704 writer history", code="state_conflict")
        writer, initial, failed = writers[rejection.writer_fence - 1:rejection.writer_fence + 2]
        if (writer.attempt_id != rejection.writer_attempt_id or writer.ordinal != rejection.writer_fence
                or writer.outcome != "completed" or initial.attempt_id != first.initial_attempt_id
                or initial.previous_attempt_id != writer.attempt_id or initial.ordinal != writer.ordinal + 1
                or failed.previous_attempt_id != initial.attempt_id or failed.ordinal != initial.ordinal + 1
                or initial.outcome != "blocked" or failed.outcome != "failed"):
            raise EngineError("unexpected T-704 writer attempts", code="state_conflict")
        try:
            delivery = GraphCodeDelivery.from_attempt(
                task_id, repo, node_id, writer.attempt_id, writer.ordinal, writer.session_ref,
            )
        except (TypeError, ValueError) as exc:
            raise EngineError("invalid T-704 prior delivery", code="state_conflict") from exc
        develop = next(n for n in graph.nodes if n.node_id == node_id)
        reviewer = next(n for n in graph.nodes if n.node_id == review_id)
        review_input = reviewer.model_dump()["code_input"]
        if (delivery.commit_sha != rejection.commit_sha
                or review_input not in ("auto", "inherit", {"from_node": develop.node_key})
                or (develop.require_code_delivery and not any(
                    d.node_id == node_id and d.status == "satisfied" and d.code_delivery == delivery
                    for d in graph.deliverables))):
            raise EngineError("T-704 writer delivery changed", code="state_conflict")

        read_event = partial(TaskEngine._t704_event_locked, conn)
        worker = f"worker:{OSAKA_GRAPH_WORKER_ID}"
        clarification, _ = read_event(
            first.clarification_event_id, "executor", "requirement_graph_clarification_requested",
        )
        answer, _ = read_event(first.answer_event_id, "muse", "clarification_answered")

        def bound(payload: dict[str, Any], attempt: GraphAttemptHistory) -> bool:
            return (payload.get("node_id") == node_id and payload.get("attempt_id") == attempt.attempt_id
                    and type(payload.get("fence")) is int and payload["fence"] == attempt.ordinal)

        def require_claim(attempt: GraphAttemptHistory, event_id: int,
                          previous: GraphAttemptHistory, reason: str) -> None:
            claim, _ = read_event(event_id, worker, "requirement_graph_node_claimed")
            ref = attempt.session_ref
            rework = ref.get("rework_feedback")
            if (not bound(claim, attempt) or claim.get("worker_id") != OSAKA_GRAPH_WORKER_ID
                    or claim.get("executor") != "codex" or claim.get("agent_id") != attempt.owner_id
                    or attempt.executor != "codex" or attempt.verdict is not None
                    or attempt.owner_kind != "agent" or not attempt.owner_id
                    or ref.get("agent_id") != attempt.owner_id or ref.get("executor") != attempt.executor
                    or ref.get("worker_id") != OSAKA_GRAPH_WORKER_ID
                    or type(ref.get("fence")) is not int or ref["fence"] != attempt.ordinal
                    or ref.get("permission_mode") != "workspace-write"
                    or not isinstance(rework, dict) or rework.get("reason") != reason
                    or rework.get("previous_attempt_id") != previous.attempt_id
                    or rework.get("previous_fence") != previous.ordinal
                    or rework.get("previous_outcome") != previous.outcome
                    or ref.get("upstream_artifacts", []) != []
                    or ref.get("execution_session_ref", {}) != {}
                    or attempt.input_digest != TaskEngine._graph_node_input_digest(
                        graph.requirements[0].manifest_sha256, develop.model_dump(mode="json"),
                        rework, [], ref.get("upstream_approval_conditions"),
                    )
                    or TaskEngine._graph_session_ref_has_publication_or_side_effect(ref)):
                raise EngineError("invalid T-704 retry claim or publication", code="state_conflict")

        def require_timeout(
            step: TimeoutRetryBinding | CheckpointRetryBinding, attempt: GraphAttemptHistory,
            previous: GraphAttemptHistory, reason: str,
        ) -> None:
            require_claim(attempt, step.claim_event_id, previous, reason)
            reopened, content = read_event(step.reopen_event_id, "muse", "requirement_graph_node_reopened")
            finish, summary = read_event(step.finish_event_id, worker, "requirement_graph_node_finished")
            results = [r for r in graph.result_summaries if r.source_attempt_id == attempt.attempt_id]
            if (content != reason or reopened.get("reason") != reason or reopened.get("node_id") != node_id
                    or reopened.get("previous_attempt_id") != previous.attempt_id
                    or type(reopened.get("previous_fence")) is not int
                    or reopened["previous_fence"] != previous.ordinal
                    or reopened.get("previous_outcome") != previous.outcome
                    or reopened.get("reset_reviews") != attempt.session_ref["rework_feedback"].get("reset_reviews")
                    or not bound(finish, attempt) or finish.get("outcome") != "failed"
                    or "verdict" not in finish or finish["verdict"] is not None
                    or summary != f"graph Node timed out after {step.timeout_seconds}s"
                    or len(results) != 1 or results[0].node_id != node_id or results[0].summary != summary
                    or results[0].outcome != "failed" or results[0].verdict is not None
                    or results[0].input_version != attempt.input_digest):
                raise EngineError("invalid T-704 writer timeout history", code="state_conflict")
            if isinstance(step, CheckpointRetryBinding):
                evidence = TaskEngine._graph_attempt_evidence_ids_locked(conn, attempt.attempt_id)
                if not evidence or finish.get("evidence_artifact_ids") != evidence:
                    raise EngineError("invalid T-704 checkpoint evidence", code="state_conflict")

        if (not bound(clarification, initial) or clarification.get("worker_id") != OSAKA_GRAPH_WORKER_ID
                or clarification.get("execution_owner") != "requirement_graph"
                or answer.get("execution_owner") != "requirement_graph" or answer.get("node_ids") != [node_id]):
            raise EngineError("invalid T-704 clarification history", code="state_conflict")
        require_claim(initial, first.initial_claim_event_id, writer, feedback)
        require_timeout(first, failed, writer, feedback)
        if not checkpoint:
            return delivery.model_dump(), failed, prior

        retry_feedback, audit = TaskEngine._require_t704_prior_use_locked(
            conn, target, checkpoint.prior_use_event_id, retry, number, review, risks,
        )
        current = writers[-1]
        progress, report = read_event(checkpoint.progress_event_id, "executor", "progress")
        if (audit.get("prior_authorization_id") != prior.authorization_id
                or canonical_json(audit.get("timeout_binding")) != canonical_json(asdict(first))
                or audit.get("timeout_attempt_id") != failed.attempt_id
                or type(audit.get("timeout_fence")) is not int or audit["timeout_fence"] != failed.ordinal
                or current.attempt_id != checkpoint.attempt_id or current.ordinal != checkpoint.fence
                or current.outcome != "failed" or current.previous_attempt_id != failed.attempt_id
                or not bound(progress, current) or progress.get("execution_owner") != "requirement_graph"
                or not (report or "").startswith(f"检查点已普通推送并读回 {checkpoint.checkpoint_sha}。")):
            raise EngineError("invalid T-704 checkpoint retry history", code="state_conflict")
        require_timeout(checkpoint, current, failed, retry_feedback)
        return delivery.model_dump(), current, retry

    def delegated_rejection_limit_rework(
        self, task_id: str, develop_node_id: str, downstream_node_id: str, *,
        authorized_by: str, authorization_quote: str, authorization_at: str,
        authorization_id: str, expected_context_digest: str, feedback: str, actor: str = "muse",
    ) -> dict[str, Any]:
        """Consume a registered Ning grant for a T-704 develop round or its timeout retry."""
        if actor != "muse" or not isinstance(authorization_id, str) or not authorization_id.strip():
            raise EngineError("invalid rejection limit authorization", code="forbidden")
        if not isinstance(feedback, str) or not feedback.strip():
            raise EngineError("feedback is required", code="invalid_arguments", field="feedback")
        with self.db.transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM graph_rework_authorizations WHERE authorization_id=? "
                "UNION ALL SELECT 1 FROM graph_rework_authorization_uses WHERE authorization_id=? "
                "UNION ALL SELECT 1 FROM task_events WHERE CASE WHEN json_valid(payload_json) "
                "THEN json_extract(payload_json,'$.authorization_id')=? "
                "ELSE task_id='T-704' AND event_type='requirement_graph_rejection_limit_rework' END LIMIT 1",
                (authorization_id, authorization_id, authorization_id),
            ).fetchone():
                raise EngineError("authorization already consumed", code="authorization_replayed")
            context, graph = self._t704_recovery_context_locked(
                conn, task_id, develop_node_id, downstream_node_id,
            )
            if context["context_digest"] != expected_context_digest:
                raise EngineError("T-704 graph context changed", code="context_mismatch")
            target = (task_id, develop_node_id, downstream_node_id)
            grant, rejections = self._t704_rework_grant(context, graph)
            if (grant is None or authorization_id != grant.authorization_id
                    or authorized_by != grant.authorized_by
                    or authorization_quote != grant.authorization_quote
                    or authorization_at != grant.authorization_at
                    or (isinstance(grant.timeout, CheckpointRetryBinding) and feedback != grant.timeout.feedback)):
                raise EngineError("invalid rejection limit authorization", code="forbidden")
            risk_ids = self._require_t704_recovery_state(
                context, graph, over_limit=True, conn=conn, timeout_retry=grant.timeout is not None,
            )
            latest = max(rejections, key=lambda a: a.ordinal)
            risk_acceptance = grant.risk_acceptance
            retry_audit = {}
            if grant.timeout:
                delivery, failed, prior = self._t704_timeout_delivery_locked(
                    conn, graph, target, len(rejections), grant.timeout, latest, risk_ids, self._get(task_id)["repo"],
                )
                previous_id, previous_outcome = failed.attempt_id, "failed"
                risk_acceptance = prior.risk_acceptance
                retry_audit = {
                    "prior_authorization_id": prior.authorization_id, "timeout_binding": asdict(grant.timeout),
                    "timeout_attempt_id": failed.attempt_id, "timeout_fence": failed.ordinal,
                }
            else:
                review = next(n for n in graph.nodes if n.node_id == downstream_node_id)
                deliveries = self._resolve_graph_deliveries_locked(
                    conn, self._get(task_id), review.model_dump(mode="json"),
                )
                if len(deliveries) != 1:
                    raise EngineError("expected one T-704 delivery", code="state_conflict")
                delivery = deliveries[0]
                previous_id, previous_outcome = delivery["attempt_id"], "completed"
            if (delivery["node_id"] != develop_node_id
                    or latest.session_ref.get("upstream_artifacts") != [delivery]
                    or latest.session_ref.get("execution_session_ref", {}).get("observed_head")
                    != delivery["commit_sha"]):
                raise EngineError("latest rejection must match current delivery", code="state_conflict")
            conn.execute(
                "INSERT INTO graph_rework_authorization_uses(authorization_id,task_id,consumed_at) "
                "VALUES (?,?,?)", (authorization_id, task_id, now_iso()),
            )
            rework = self._request_requirement_graph_rework(
                task_id, feedback, actor=actor, node_id=develop_node_id,
                authorized_review_id=downstream_node_id,
                t704_a_retry_attempt_ids=risk_ids,
            )["graph_rework"]
            tail = {n.node_id for n in graph.nodes if n.node_key in {
                "cue_verify", "ning_release_decision", "deploy",
            }}
            if (rework["reset_review_node_ids"] != [downstream_node_id]
                    or set(rework["reset_blocked_descendant_node_ids"]) != tail
                    or rework["previous_outcome"] != previous_outcome
                    or rework["previous_attempt_id"] != previous_id
                    or rework["task_status"] != "running" or rework["root_status"] != "running"):
                raise EngineError("unexpected T-704 rework result", code="state_conflict")
            rejection = rework["reset_reviews"][0]
            if (rejection["verdict"] != "changes_requested"
                    or rejection["rejection_round"] != len(rejections)
                    or rejection["max_reject_rounds"] != 2):
                raise EngineError("missing matching rejection event", code="state_conflict")
            audit = {
                "task_id": task_id, "develop_node_id": develop_node_id,
                "downstream_node_id": downstream_node_id, "operator": actor,
                "authorized_by": authorized_by, "authorization_quote": authorization_quote,
                "authorization_at": authorization_at, "authorization_id": authorization_id,
                "expected_context_digest": expected_context_digest, "feedback": feedback,
                "rejection_round": rejection["rejection_round"], "max_reject_rounds": 2,
                "review_attempt_id": latest.attempt_id, "delivery": delivery, **retry_audit,
                "host_side_effects_verified_absent": False,
                "residual_risk_attempt_ids": sorted(risk_ids),
                "old_status": {"task": context["task_status"], "root": context["root_status"],
                               "develop": context["node_statuses"][develop_node_id],
                               "independent_test": context["node_statuses"][downstream_node_id]},
                "new_status": {"task": "running", "root": "running", "develop": "pending",
                               "independent_test": "pending"},
                "pending_dependency_node_ids": rework["reset_blocked_descendant_node_ids"],
            }
            if risk_acceptance:
                audit["risk_acceptance"] = asdict(risk_acceptance)
            self.db.add_event(
                task_id, actor, "requirement_graph_rejection_limit_rework", feedback, audit,
            )
            return audit

    def reroute_requirement_graph_node(
        self,
        task_id: str,
        node_id: str,
        model: str,
        reason: str,
        *,
        actor: str = "muse",
    ) -> dict[str, Any]:
        """Change only an inactive agent Node's model routing on a sealed graph."""
        if actor != "muse":
            raise EngineError(
                "Requirement graph Node model routing is available only to Muse",
                code="forbidden",
            )
        if not node_id.strip():
            raise EngineError("node_id must be nonblank", code="invalid_arguments", field="node_id")
        model = model.strip()
        reason = reason.strip()
        if not model:
            raise EngineError("model must be nonblank", code="invalid_arguments", field="model")
        if not reason:
            raise EngineError("reason must be nonblank", code="invalid_arguments", field="reason")

        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            root = conn.execute(
                "SELECT status,revision FROM requirements WHERE requirement_id=?",
                (runtime["root_requirement_id"],),
            ).fetchone()
            if root is None:
                raise EngineError("Requirement graph root is missing", code="invalid_graph")
            if task["status"] in {TaskStatus.DONE.value, TaskStatus.CANCELLED.value} \
                    or root["status"] in {"succeeded", "cancelled"}:
                raise EngineError("completed or cancelled Requirement graphs cannot be rerouted",
                                  code="state_conflict")

            row = conn.execute(
                "SELECT * FROM nodes WHERE task_id=? AND node_id=?", (task_id, node_id),
            ).fetchone()
            if row is None:
                raise EngineError(f"Node {node_id} not found", code="not_found")
            node = self._decode_graph_node(row)
            if node["kind"] != "agent":
                raise EngineError("only agent Nodes can be rerouted", code="forbidden")
            routing = self._graph_node_routing(task, node)
            if routing["executor"] != "codex":
                raise EngineError(
                    "model rerouting is supported only for Nodes resolved to the Codex executor",
                    code="forbidden",
                    context={"resolved_executor": routing["executor"]},
                )
            if node["status"] not in {"pending", "ready", "blocked", "failed"}:
                if not (node["status"] == "cancelled"
                        and task["status"] == TaskStatus.FAILED.value
                        and root["status"] == "failed"):
                    raise EngineError(
                        f"Node {node_id} has status {node['status']}; only inactive, unsuccessful agent Nodes can be rerouted",
                        code="state_conflict",
                    )
            if conn.execute(
                "SELECT 1 FROM attempt_history WHERE task_id=? AND node_id=? "
                "AND outcome='running' LIMIT 1",
                (task_id, node_id),
            ).fetchone():
                raise EngineError(f"Node {node_id} has an active attempt and cannot be rerouted",
                                  code="state_conflict")

            stage_config = dict(node["legacy_stage_config"])
            previous_model = stage_config.get("model")
            stage_config["model"] = model
            updated = conn.execute(
                "UPDATE nodes SET legacy_stage_config_json=? "
                "WHERE task_id=? AND node_id=? AND status=?",
                (canonical_json(stage_config), task_id, node_id, node["status"]),
            )
            if updated.rowcount != 1:
                raise EngineError("Node changed while its model was being rerouted",
                                  code="state_conflict")
            self.db.add_event(
                task_id, actor, "requirement_graph_node_model_rerouted",
                f"Node {node['node_key']} requested model rerouted from {previous_model!r} to {model!r}",
                {
                    "node_id": node_id,
                    "node_key": node["node_key"],
                    "requirement_id": node["requirement_id"],
                    "previous_model": previous_model,
                    "requested_model": model,
                    "actor": actor,
                    "reason": reason,
                    "previous_status": node["status"],
                    "root_revision": root["revision"],
                },
            )
        return self.get_requirement_graph_state(task_id)

    def _request_requirement_graph_rework(
        self, task_id: str, feedback: str, *, actor: str, node_id: str | None,
        audit_payload: dict[str, Any] | None = None,
        delegated_root_acceptance: bool = False,
        delegated_side_effect_authorized: bool = False,
        authorized_review_id: str | None = None,
        t704_a_retry_attempt_ids: frozenset[str] = frozenset(),
    ) -> dict[str, Any]:
        """Reopen one terminal agent Node without changing enrollment or attempts."""
        if actor not in {"muse", "admin"}:
            raise EngineError(
                "Requirement graph Node rework is available only to the orchestrator or authenticated dashboard admin",
                code="forbidden",
            )
        if actor == "admin":
            self._require_authenticated_human_actor(actor)
        if node_id is not None and not node_id.strip():
            raise EngineError("node_id must be nonblank when supplied",
                              code="invalid_arguments", field="node_id")

        with self.db.transaction() as conn:
            task, runtime = self._require_graph_runtime(conn, task_id)
            if delegated_root_acceptance:
                self._require_delegated_graph_root_acceptance_locked(conn, task, runtime)
            nodes = self._graph_nodes(conn, task_id)
            nodes_by_id = {node["node_id"]: node for node in nodes}
            selected: dict[str, Any] | None = None

            if node_id is not None:
                selected = nodes_by_id.get(node_id)
                if selected is None:
                    raise EngineError(f"Node {node_id} not found", code="not_found")
                latest = conn.execute(
                    "SELECT attempt_id,ordinal,outcome FROM attempt_history "
                    "WHERE node_id=? ORDER BY ordinal DESC LIMIT 1", (node_id,),
                ).fetchone()
                active = conn.execute(
                    "SELECT 1 FROM attempt_history WHERE node_id=? AND outcome='running' LIMIT 1",
                    (node_id,),
                ).fetchone()
                if selected["status"] in {"pending", "ready"}:
                    raise EngineError(
                        f"Node {node_id} is already pending/ready; repeated rework has no effect",
                        code="state_conflict",
                    )
                if selected["status"] == "running" or active is not None:
                    raise EngineError(
                        f"Node {node_id} is running or leased and cannot be reopened",
                        code="state_conflict",
                    )
                if selected["kind"] != "agent":
                    raise EngineError(
                        "only terminal agent Nodes can be reopened; approval Nodes keep their existing reject flow",
                        code="forbidden",
                    )
                if selected["status"] not in {"succeeded", "in_review", "needs_review", "failed"}:
                    raise EngineError(
                        f"Node {node_id} has status {selected['status']}; only terminal agent Nodes can be reopened",
                        code="state_conflict",
                    )
                if latest is None:
                    raise EngineError(
                        f"Node {node_id} has no prior attempt to preserve and fence",
                        code="state_conflict",
                    )
            elif task["status"] not in {TaskStatus.IN_REVIEW.value, TaskStatus.FAILED.value}:
                raise EngineError(
                    f"graph task is {task['status']}, not in_review or failed",
                    code="state_conflict",
                )

            if task["status"] not in {
                TaskStatus.IN_REVIEW.value, TaskStatus.BLOCKED.value, TaskStatus.FAILED.value,
            }:
                raise EngineError(
                    f"graph task is {task['status']}, not held for review or failure",
                    code="state_conflict",
                )
            root = conn.execute(
                "SELECT * FROM requirements WHERE requirement_id=?",
                (runtime["root_requirement_id"],),
            ).fetchone()
            if root is None or root["status"] not in {"awaiting_acceptance", "needs_review", "failed"}:
                raise EngineError(
                    "Requirement graph is not held for acceptance, review, or failure",
                    code="state_conflict",
                )

            rollout_id = self.db.requirement_graph_batch_rollout_id_for_task(task_id, conn=conn)
            if rollout_id:
                # Reopening stays inside the existing enrollment and honors the
                # same closed/allowlist gate used by the scheduler.
                self._require_requirement_graph_batch_member(task, conn)

            downstream_by_node = self._graph_started_downstream_nodes_locked(
                conn, task_id, nodes,
            )
            reset_reviews: list[dict[str, Any]] = []
            reset_unstarted_release_tails: list[str] = []
            reset_blocked_descendants: list[str] = []
            reset_cancelled_unattempted: list[str] = []
            if selected is None:
                candidates = []
                for node in nodes:
                    if node["kind"] != "agent" or node["status"] not in {
                        "succeeded", "in_review", "needs_review", "failed",
                    }:
                        continue
                    latest = conn.execute(
                        "SELECT attempt_id,ordinal,outcome FROM attempt_history "
                        "WHERE node_id=? ORDER BY ordinal DESC LIMIT 1", (node["node_id"],),
                    ).fetchone()
                    active = conn.execute(
                        "SELECT 1 FROM attempt_history WHERE node_id=? AND outcome='running' LIMIT 1",
                        (node["node_id"],),
                    ).fetchone()
                    if latest is not None and latest["outcome"] != "running" and active is None \
                            and not downstream_by_node[node["node_id"]]:
                        candidates.append((node, latest))
                if len(candidates) > 1:
                    candidate_ids = [item[0]["node_id"] for item in candidates]
                    raise EngineError(
                        "multiple reopenable agent Nodes; supply node_id to choose one",
                        code="invalid_arguments", field="node_id",
                        context={"candidate_node_ids": candidate_ids},
                    )
                if not candidates:
                    raise EngineError(
                        "no terminal agent Node is safe to reopen; a Node may be active, missing attempt history, or have started downstream Nodes",
                        code="state_conflict",
                    )
                selected, latest = candidates[0]
            else:
                latest = conn.execute(
                    "SELECT attempt_id,ordinal,outcome FROM attempt_history "
                    "WHERE node_id=? ORDER BY ordinal DESC LIMIT 1", (selected["node_id"],),
                ).fetchone()
                failed_graph_recovery = (
                    task["status"] == TaskStatus.FAILED.value
                    and selected["status"] == "failed"
                )
                # Only the two preflighted Muse authorizations can supply this ID.
                if failed_graph_recovery or authorized_review_id is not None:
                    # A prior verdict attempt can sit between the failed Node
                    # and untouched blocked descendants. Walk every level in
                    # frozen node order so that this history barrier does not
                    # strand Nodes that have never started, while retaining the
                    # established audit ordering.
                    frontier = {selected["node_id"]}
                    visited: set[str] = set(frontier)
                    while frontier:
                        next_frontier: set[str] = set()
                        for descendant in nodes:
                            if (descendant["requirement_id"] != selected["requirement_id"]
                                    or descendant["node_id"] in visited
                                    or not any(dep in frontier for dep in descendant["depends_on"])):
                                continue
                            visited.add(descendant["node_id"])
                            prior_attempt = conn.execute(
                                "SELECT 1 FROM attempt_history WHERE task_id=? AND node_id=? LIMIT 1",
                                (task_id, descendant["node_id"]),
                            ).fetchone()
                            if (descendant["status"] in {"blocked", "cancelled"}
                                    and prior_attempt is None):
                                reset_blocked_descendants.append(descendant["node_id"])
                            next_frontier.add(descendant["node_id"])
                        frontier = next_frontier
                downstream = [
                    descendant_id for descendant_id in downstream_by_node[selected["node_id"]]
                    if descendant_id not in reset_blocked_descendants
                ]
                if downstream:
                    rework_target_ids = {selected["node_id"]}
                    ancestor_frontier = list(selected.get("depends_on") or [])
                    while ancestor_frontier:
                        ancestor_id = ancestor_frontier.pop()
                        if ancestor_id in rework_target_ids:
                            continue
                        ancestor = nodes_by_id.get(ancestor_id)
                        if (ancestor is None
                                or ancestor["requirement_id"] != selected["requirement_id"]):
                            continue
                        rework_target_ids.add(ancestor_id)
                        ancestor_frontier.extend(ancestor.get("depends_on") or [])
                    plan_release = task.get("plan", {}).get("release")
                    release_intent = ReleaseIntent.model_validate(plan_release) if plan_release else None
                    for descendant_id in downstream:
                        descendant = nodes_by_id[descendant_id]
                        review_attempt = conn.execute(
                            "SELECT attempt_id,ordinal,outcome FROM attempt_history "
                            "WHERE node_id=? ORDER BY ordinal DESC LIMIT 1", (descendant_id,),
                        ).fetchone()
                        active_review = conn.execute(
                            "SELECT 1 FROM attempt_history WHERE node_id=? AND outcome='running' LIMIT 1",
                            (descendant_id,),
                        ).fetchone()
                        allow_write_review = failed_graph_recovery or descendant_id == authorized_review_id
                        permission_mode_allowed = (
                            descendant["permission_mode"] == "readonly"
                            or (allow_write_review
                                and descendant["permission_mode"] == "workspace-write")
                        )
                        safe_verdict_permissions = permission_mode_allowed and (
                            self._graph_verdict_reopen_permissions_are_safe_locked(
                                conn, task_id, descendant,
                                allow_workspace_write=allow_write_review,
                                t704_exception=descendant_id == authorized_review_id,
                                t704_a_retry_attempt_ids=(
                                    t704_a_retry_attempt_ids
                                    if descendant_id == authorized_review_id else frozenset()
                                ),
                            )
                        )
                        release_tail = bool(
                            release_intent and release_intent.node_key == descendant["node_key"]
                            and release_intent.operation == "execute"
                            and release_intent.permissions == set(descendant["required_permissions"]) & RELEASE_PERMISSIONS
                            and descendant["requirement_id"] == runtime["root_requirement_id"]
                            and not any(descendant_id in n["depends_on"] for n in nodes)
                            and descendant["kind"] == "agent"
                            and descendant["execution_mode"] == "interactive"
                            and descendant["permission_mode"] == "readonly"
                            and descendant["workspace_policy"] == "none"
                            and not descendant["required_gate"] and not descendant["require_verdict"]
                            and not descendant["can_expand"] and not descendant["require_code_delivery"]
                            and descendant["status"] in {"pending", "in_review", "blocked"}
                            and review_attempt is None and active_review is None
                        )
                        if release_tail:
                            reset_unstarted_release_tails.append(descendant_id)
                            continue
                        verdict_only = (
                            descendant["requirement_id"] == selected["requirement_id"]
                            and descendant["kind"] == "agent"
                            and descendant["require_verdict"]
                            and descendant.get("on_reject") in rework_target_ids
                            and safe_verdict_permissions
                            and descendant["status"] in {"blocked", "in_review", "pending"}
                            and review_attempt is not None
                            and review_attempt["outcome"] in {"blocked", "rejected"}
                            and active_review is None
                            and (descendant["status"] != "pending" or review_attempt["outcome"] == "rejected")
                        )
                        if not verdict_only:
                            raise EngineError(
                                f"cannot reopen Node {selected['node_id']} because downstream Node(s) already started or succeeded: {', '.join(downstream)}",
                                code="state_conflict",
                                context={"node_id": selected["node_id"], "downstream_node_ids": downstream},
                            )
                        review_rejection = conn.execute(
                            "SELECT event_type,content,payload_json FROM task_events "
                            "WHERE task_id=? AND event_type IN ("
                            "'requirement_graph_node_rejected','requirement_graph_approval_rejected',"
                            "'requirement_graph_node_blocked','requirement_graph_node_incomplete',"
                            "'requirement_graph_clarification_requested') "
                            "AND json_extract(payload_json,'$.node_id')=? "
                            "AND json_extract(payload_json,'$.attempt_id')=? "
                            "ORDER BY id DESC LIMIT 1",
                            (task_id, descendant_id, review_attempt["attempt_id"]),
                        ).fetchone()
                        review_feedback = json.loads(review_rejection["payload_json"] or "{}") \
                            if review_rejection is not None else {}
                        reset_reviews.append({
                            "node_id": descendant_id,
                            "previous_status": descendant["status"],
                            "previous_attempt_id": review_attempt["attempt_id"],
                            "previous_fence": review_attempt["ordinal"],
                            "previous_outcome": review_attempt["outcome"],
                            "reason": review_rejection["content"] if review_rejection is not None else None,
                            "verdict": review_feedback.get("verdict"),
                            "rejection_round": review_feedback.get("rejection_round"),
                            "max_reject_rounds": review_feedback.get("max_reject_rounds"),
                        })

            assert selected is not None and latest is not None
            if delegated_root_acceptance:
                safe_to_reopen = (
                    selected.get("permission_mode") == "readonly"
                    and not GraphNode.model_validate(selected).publishes_code
                    and self._graph_verdict_reopen_permissions_are_safe_locked(
                        conn, task_id, selected,
                    )
                )
                if not safe_to_reopen and not delegated_side_effect_authorized:
                    raise EngineError(
                        "reopening this graph Node may repeat side effects; use an explicit side_effect:<node_id> target only when Ning authorized it",
                        code="forbidden",
                        context={"node_id": selected["node_id"]},
                    )

            if task["status"] == TaskStatus.FAILED.value:
                if selected["status"] != "failed" or latest["outcome"] != "failed":
                    raise EngineError(
                        "failed graph recovery must reopen its failed Node; successful Nodes are preserved",
                        code="state_conflict",
                    )
                other_failed_nodes = [
                    node["node_id"] for node in nodes
                    if node["node_id"] != selected["node_id"] and node["status"] == "failed"
                ]
                if other_failed_nodes:
                    raise EngineError(
                        "failed graph recovery is unsafe while another Node has failed",
                        code="state_conflict",
                        context={"node_ids": other_failed_nodes},
                    )
                child_requirements = conn.execute(
                    "SELECT requirement_id,status FROM requirements WHERE task_id=? AND depth>0",
                    (task_id,),
                ).fetchall()
                if child_requirements:
                    raise EngineError(
                        "failed graph recovery cannot safely resume a graph with child Requirements",
                        code="state_conflict",
                        context={"requirement_ids": [row["requirement_id"] for row in child_requirements]},
                    )

                dependency_descendants: set[str] = set()
                frontier = {selected["node_id"]}
                while frontier:
                    next_frontier: set[str] = set()
                    for candidate in nodes:
                        if (candidate["requirement_id"] != selected["requirement_id"]
                                or candidate["node_id"] in dependency_descendants
                                or candidate["node_id"] in frontier
                                or not any(dep in frontier for dep in candidate["depends_on"])):
                            continue
                        dependency_descendants.add(candidate["node_id"])
                        next_frontier.add(candidate["node_id"])
                    frontier = next_frontier

                for candidate in nodes:
                    if candidate["node_id"] == selected["node_id"]:
                        continue
                    if candidate["node_id"] in {
                        review["node_id"] for review in reset_reviews
                    }:
                        continue
                    has_history = conn.execute(
                        "SELECT 1 FROM attempt_history WHERE task_id=? AND node_id=? LIMIT 1",
                        (task_id, candidate["node_id"]),
                    ).fetchone() is not None
                    if candidate["status"] in {"succeeded", "skipped"}:
                        continue
                    if candidate["status"] == "cancelled" and not has_history:
                        if candidate["node_id"] not in reset_blocked_descendants:
                            reset_cancelled_unattempted.append(candidate["node_id"])
                        continue
                    if (candidate["status"] == "blocked" and not has_history
                            and candidate["node_id"] in dependency_descendants):
                        continue
                    raise EngineError(
                        "failed graph recovery found a Node with unknown state, history, or side effects",
                        code="state_conflict",
                        context={"node_id": candidate["node_id"], "status": candidate["status"]},
                    )
            waiting_parent = conn.execute(
                "SELECT parent_node_id FROM requirements WHERE requirement_id=? AND depth=1",
                (selected["requirement_id"],),
            ).fetchone()
            other_held = [
                node["node_id"] for node in nodes
                if not (waiting_parent and node["node_id"] == waiting_parent["parent_node_id"]
                        and node["status"] == "waiting_children")
                and node["node_id"] != selected["node_id"]
                and node["node_id"] not in {item["node_id"] for item in reset_reviews}
                and node["node_id"] not in reset_unstarted_release_tails
                and node["node_id"] not in reset_blocked_descendants
                and node["status"] in {"running", "waiting_children", "in_review", "needs_review", "blocked"}
            ]
            if other_held:
                raise EngineError(
                    "resolve other active or human-held graph Nodes before reopening this Node",
                    code="state_conflict",
                    context={"node_ids": other_held},
                )
            blocking_review_ids: set[str] = set()
            if task.get("blocking_question"):
                question_event = conn.execute(
                    "SELECT payload_json FROM task_events WHERE task_id=? AND content=? "
                    "AND event_type IN ('requirement_graph_clarification_requested', "
                    "'requirement_graph_node_blocked','requirement_graph_node_incomplete') "
                    "ORDER BY id DESC LIMIT 1",
                    (task_id, task["blocking_question"]),
                ).fetchone()
                if question_event is not None:
                    question_node_id = json.loads(question_event["payload_json"] or "{}").get("node_id")
                    if question_node_id in {item["node_id"] for item in reset_reviews}:
                        blocking_review_ids.add(question_node_id)
            if task.get("blocking_question") and selected["status"] not in {
                "in_review", "needs_review",
            } and not blocking_review_ids:
                raise EngineError(
                    "task is held by a different graph question; resolve it before reopening this Node",
                    code="state_conflict",
                )

            owner = conn.execute(
                "SELECT * FROM requirements WHERE requirement_id=?",
                (selected["requirement_id"],),
            ).fetchone()
            if owner is None:
                raise EngineError("Node Requirement not found", code="state_conflict")
            if owner["depth"] == 1:
                parent = conn.execute(
                    "SELECT * FROM nodes WHERE task_id=? AND node_id=?",
                    (task_id, owner["parent_node_id"]),
                ).fetchone()
                parent_active = conn.execute(
                    "SELECT 1 FROM attempt_history WHERE node_id=? AND outcome='running' LIMIT 1",
                    (owner["parent_node_id"],),
                ).fetchone()
                if parent is None or parent["status"] not in {
                    "succeeded", "ready", "waiting_children",
                } or parent_active is not None:
                    raise EngineError(
                        "the parent Node is active or cannot resume its child Requirement safely",
                        code="state_conflict",
                        context={"parent_node_id": owner["parent_node_id"]},
                    )
                conn.execute(
                    "UPDATE nodes SET status='waiting_children' WHERE node_id=?",
                    (owner["parent_node_id"],),
                )
            if owner["depth"] == 1:
                conn.execute(
                    "UPDATE requirements SET status='running' WHERE requirement_id=?",
                    (owner["requirement_id"],),
                )
            for review in reset_reviews:
                conn.execute(
                    "UPDATE nodes SET status='pending' WHERE task_id=? AND node_id=? "
                    "AND status IN ('blocked','in_review','pending')",
                    (task_id, review["node_id"]),
                )
            for descendant_id in reset_unstarted_release_tails:
                conn.execute(
                    "UPDATE nodes SET status='pending' WHERE task_id=? AND node_id=? "
                    "AND status IN ('pending','in_review','blocked')",
                    (task_id, descendant_id),
                )
            for descendant_id in reset_blocked_descendants:
                conn.execute(
                    "UPDATE nodes SET status='pending' WHERE task_id=? AND node_id=? "
                    "AND status IN ('blocked','cancelled')",
                    (task_id, descendant_id),
                )
            for cancelled_node_id in reset_cancelled_unattempted:
                conn.execute(
                    "UPDATE nodes SET status='pending' WHERE task_id=? AND node_id=? AND status='cancelled'",
                    (task_id, cancelled_node_id),
                )
            conn.execute(
                "UPDATE nodes SET status='pending' WHERE node_id=?",
                (selected["node_id"],),
            )
            if task.get("blocking_question"):
                self.db.update_task(
                    task_id, blocking_question=None, needs_human=False, finished_at=None,
                )
            if audit_payload and audit_payload.get("verification_summary"):
                self.db.update_task(
                    task_id, result_summary=audit_payload["verification_summary"],
                )

            now = now_iso()
            audit = {
                "source": "manual_override",
                "node_id": selected["node_id"],
                "reason": feedback,
                "previous_status": selected["status"],
                "previous_attempt_id": latest["attempt_id"],
                "previous_fence": latest["ordinal"],
                "previous_outcome": latest["outcome"],
                "rejection_round": None,
                "max_reject_rounds": selected["max_reject_rounds"],
                "rejected_artifacts": self._graph_attempt_artifact_refs_locked(
                    conn, task_id, selected["node_id"], latest["attempt_id"],
                ),
                "reset_reviews": reset_reviews,
                "reset_unstarted_release_tail_node_ids": reset_unstarted_release_tails,
                "reset_blocked_descendant_node_ids": reset_blocked_descendants,
                "reset_cancelled_unattempted_node_ids": reset_cancelled_unattempted,
                "root_requirement_id": runtime["root_requirement_id"],
            }
            if audit_payload:
                audit.update(audit_payload)
            self.db.add_event(
                task_id, actor, "requirement_graph_node_reopened", feedback,
                audit, created_at=now,
            )
            rolled = self._rollup_requirement_graph_locked(
                conn, self._get(task_id), runtime["root_requirement_id"],
            )
            result = self._get(task_id)
            result["graph_rework"] = {
                **audit,
                "reset_review_node_ids": [item["node_id"] for item in reset_reviews],
                "status": "pending",
                "requested_at": now,
                "root_status": rolled["root_status"],
                "task_status": rolled["task_status"],
            }
            return result

    def request_rework(
        self, task_id: str, feedback: str, actor: str = "muse",
        node_id: str | None = None,
        audit_payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not feedback.strip():
            raise EngineError("feedback must contain non-whitespace characters",
                              code="invalid_arguments", field="feedback")
        if self._has_requirement_graph(task_id):
            if not self._is_requirement_graph_active(task_id):
                raise EngineError(
                    "task has a Requirement graph that is not active",
                    code="graph_not_active",
                )
            return self._request_requirement_graph_rework(
                task_id, feedback, actor=actor, node_id=node_id,
                audit_payload=audit_payload,
            )
        if node_id is not None:
            raise EngineError("node_id is only valid for a Requirement graph task",
                              code="invalid_arguments", field="node_id")
        with self.db.transaction():
            task = self._get(task_id)
            self._require_status(task, TaskStatus.IN_REVIEW, TaskStatus.FAILED)
            self._ensure_no_running_merge(task)
            self.invalidate_pending_merge_jobs(task_id, "Task sent to rework before the merge completed")
            if task["current_stage"] == "design_review":
                raise EngineError("use request_design_rework with feedback at the design gate")
            if self.db.cleanup_reservation(task_id):
                raise EngineError("artifact cleanup in progress; finish/release the cleanup reservation first")
            first = (
                development_task_stage(task)
                if task["workflow_type"] in {WorkflowType.DESIGN_FIRST.value, WorkflowType.BUG_UI.value} and task["current_stage"] != "design"
                else StageDef.model_validate(task["plan"]["stages"][0])
            )
            ref = task["session_refs"].get(first.name, {})
            self.db.update_task(
                task_id,
                status=TaskStatus.QUEUED.value,
                review_entry_id=None,
                current_stage=first.name,
                **self._stage_fields(task, first, executor=ref.get("executor")),
                preferred_worker_id=ref.get("worker_id"),
                needs_human=False,
                retry_count=0,
                finished_at=None,
                merge_job_id=None, merge_status="none", merge_commit_sha=None,
                **({"result_summary": audit_payload["verification_summary"]}
                   if audit_payload and audit_payload.get("verification_summary") else {}),
            )
            if task["pr_state"] == PRState.MERGED.value:
                # Rework may publish more commits on the same branch. Its old
                # merged PR must not satisfy acceptance of the new work.
                self.db.update_task(task_id, pr_number=None, pr_url=None, pr_state=PRState.PENDING.value)
                self.db.add_event(task_id, actor, EventType.PR_UPDATED,
                                  "Rework after merge: discover/create a PR for the next published commit",
                                  {"previous_pr_number": task["pr_number"], "previous_pr_url": task["pr_url"]})
            self._transition_event(
                task_id, actor, EventType.REWORK_REQUESTED, feedback,
                audit_payload, before=task,
            )
        return self._get(task_id)

    def retry_review(
        self, task_id: str, actor: str = "muse"
    ) -> dict[str, Any]:
        """Queue only the review stage again after a failed/blocked dev_review.

        The dev stage's session and branch/commit metadata, artifacts, and review
        round are retained. The failed review session is dropped so the next
        worker starts a fresh review session; its retry budget starts at zero.
        """
        with self.db.transaction():
            task = self._get(task_id)
            if task["workflow_type"] not in {
                WorkflowType.DEV_REVIEW.value, WorkflowType.DESIGN_FIRST.value,
            }:
                raise EngineError(
                    "review stage retry is only supported for dev_review or design_first tasks"
                )
            self._require_status(task, TaskStatus.FAILED, TaskStatus.BLOCKED)
            if task["current_stage"] != "review":
                raise EngineError(
                    "review stage retry requires the dev stage to be complete "
                    "(current_stage must be 'review')"
                )
            if self.db.cleanup_reservation(task_id):
                raise EngineError(
                    "artifact cleanup in progress; finish/release the cleanup reservation first"
                )

            refs = dict(task["session_refs"])
            dev_stage = development_task_stage(task).name
            dev_ref = dict(refs.get(dev_stage) or {})
            # Older tasks stored worktree metadata only in artifacts. Promote it
            # so both existing and new tasks have the same stage reference shape.
            for key in ("branch_name", "commit_sha"):
                if not dev_ref.get(key) and task["artifacts"].get(key):
                    dev_ref[key] = task["artifacts"][key]
            if not dev_ref.get("branch_name") and not dev_ref.get("commit_sha"):
                raise EngineError(
                    "review stage retry requires completed dev branch_name or "
                    f"commit_sha in session_refs['{dev_stage}'] or artifacts"
                )
            refs[dev_stage] = dev_ref
            # A manual stage retry starts a new review session without changing
            # the completed dev session or its checked-out branch.
            refs.pop("review", None)
            review = task_stage(task, "review")
            previous_retries = task["retry_count"]
            self._release(
                task,
                status=TaskStatus.QUEUED.value,
                current_stage=review.name,
                **self._stage_fields(task, review),
                preferred_worker_id=None,
                session_refs=refs,
                stage_routes={**task["stage_routes"], "review": task["stage_routes"].get("review", {})},
                retry_count=0,
                needs_human=False,
                blocking_question=None,
                finished_at=None,
            )
            self._transition_event(
                task_id,
                actor,
                EventType.STAGE_RETRIED,
                f"review stage requeued; dev result and review_round={task['review_round']} "
                f"preserved; retry_count reset from {previous_retries} to 0; "
                "a fresh review session will be used",
                {
                    "stage": "review",
                    "review_round": task["review_round"],
                    "retry_count_before": previous_retries,
                    "retry_count_after": 0,
                    "dev_branch_name": dev_ref.get("branch_name"),
                    "dev_commit_sha": dev_ref.get("commit_sha"),
                    "review_session_reset": True,
                },
                before=task,
            )
        return self._get(task_id)

    def retry_stage(self, task_id: str, executor: str | None = None,
                    actor: str = "muse", *, routing: StageRouteOverride | None = None) -> dict[str, Any]:
        """Retry/reassign the current stage with a fresh session and attempt fence."""
        with self.db.transaction():
            task = self._get(task_id)
            stage = task_stage(task)
            pending_gate = task["status"] == TaskStatus.IN_REVIEW.value and pending_human_gate(task)
            if not pending_gate:
                self._require_status(task, TaskStatus.FAILED, TaskStatus.BLOCKED)
            if not stage.reroutable:
                raise EngineError("human design decisions use approve_design or request_design_rework")
            if self.db.cleanup_reservation(task_id):
                raise EngineError("artifact cleanup in progress; finish/release the cleanup reservation first")
            try:
                values = (routing or StageRouteOverride()).model_dump(exclude_unset=True)
                if executor is not None:
                    values["executor"] = executor
                values = StageRouteOverride.model_validate(values).model_dump(exclude_unset=True)
                route = {**task["stage_routes"].get(stage.name, {}), **values}
                resolved = route_stage(StageDef.model_validate(next(
                    s for s in task["plan"]["stages"] if s["name"] == stage.name
                )), route)
            except ValueError as exc:
                raise EngineError(str(exc)) from exc
            refs = dict(task["session_refs"])
            refs.pop(stage.name, None)  # never resume a failed/reassigned executor's session
            routes = {**task["stage_routes"], stage.name: route}
            if resolved.default_executor == "cue" or resolved.pinned_agent_id == "cue":
                self._require_cue_controls(stage.name, cue_stage_missing(task, resolved))
            self._release(
                task, status=TaskStatus.IN_REVIEW.value if resolved.human_gate else TaskStatus.QUEUED.value,
                stage_routes=routes, session_refs=refs,
                stage_executor=resolved.default_executor, permission_mode=resolved.default_permission,
                model=resolved.model, effort=resolved.effort,
                retry_count=0, preferred_worker_id=None, needs_human=False,
                blocking_question=None, finished_at=None,
                agent_seen_at=None, last_agent_activity_at=None,
                last_progress_at=None, last_progress_message=None,
            )
            self._transition_event(task_id, actor, EventType.STAGE_RETRIED,
                              f"{stage.name} stage retried with {resolved.default_executor}; fresh session",
                              {"stage": stage.name, "routing": route, "executor": resolved.default_executor,
                               "reassigned": resolved.default_executor != task["stage_executor"],
                               "session_reset": True}, before=task)
            if resolved.human_gate:
                self._notify(task_id, stage.name)
        return self._get(task_id)

    def cancel_task(self, task_id: str, reason: str = "", actor: str = "muse") -> dict[str, Any]:
        with self.db.transaction():
            task = self._get(task_id)
            if TaskStatus(task["status"]) in TERMINAL_STATUSES:
                raise EngineError(f"task {task_id} is already {task['status']}")
            self.invalidate_pending_merge_jobs(task_id, reason or "Task cancelled before the merge completed")
            if self._is_requirement_graph_active(task_id):
                return self._cancel_requirement_graph_locked(self.db._conn, task, reason, actor)
            if task["status"] == TaskStatus.RUNNING.value:
                self._finish_attempt(task, "cancelled", reason or "cancelled")
            self._release(
                task, status=TaskStatus.CANCELLED.value, finished_at=now_iso()
            )
            self._transition_event(task_id, actor, EventType.CANCELLED, reason or "cancelled", before=task)
            # Cancellation settles a child too; it may be the last sibling
            # needed by parent_done. Ordinary cancellation stays silent.
            self.notifier.maybe_enqueue_for_task(self._get(task_id), "cancelled")
        return self._get(task_id)

    # --------------------------------------------------------- attachments

    def _attachment_events(self, task_id: str, records: list[dict[str, Any]], actor: str) -> None:
        for record in records:
            self.db.add_event(task_id, actor, EventType.ATTACHMENT_ADDED,
                              f"Attachment: {record['name']} ({record['size_bytes']} bytes)", record)

    def upload_attachment(
        self,
        task_id: str,
        upload: AttachmentUpload,
        *,
        actor: str = "executor",
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        if self._has_requirement_graph(task_id):
            if not attempt_id:
                raise EngineError(
                    "Requirement graph evidence uploads require the live attempt_id",
                    code="invalid_arguments",
                )
            with self.db.read_snapshot():
                attempt = self.db._conn.execute(
                    "SELECT node_id,ordinal FROM attempt_history "
                    "WHERE task_id=? AND attempt_id=?",
                    (task_id, attempt_id),
                ).fetchone()
            if attempt is None:
                raise EngineError("unknown graph Node attempt", code="not_found")
            return self.upload_requirement_graph_node_evidence(
                task_id,
                attempt["node_id"],
                attempt_id,
                int(attempt["ordinal"]),
                None,
                upload,
                actor=actor,
            )
        with self.db.transaction():
            task = self._get(task_id)
            self._require_status(task, TaskStatus.RUNNING)
            stage = task["current_stage"]
            stage_ref = task["session_refs"].get(stage, {})
            expected = stage_ref.get("claim_id") if isinstance(stage_ref, dict) else None
            if attempt_id is not None and expected and attempt_id != expected:
                raise EngineError(
                    f"stale attempt_id {attempt_id!r} for task {task_id}"
                )
            with self.attachments.add_many(
                task_id, [upload], attempt_id=attempt_id or expected,
            ) as records:
                self._attachment_events(task_id, records, actor)
                ts = now_iso()
                self.db.update_task(
                    task_id,
                    agent_seen_at=task.get("agent_seen_at") or ts,
                    last_agent_activity_at=ts,
                )
                return records[0]

    def list_attachments(self, task_id: str) -> list[dict[str, Any]]:
        self._get(task_id)
        return self.db.list_attachments(task_id)

    def get_attachment(
        self, task_id: str, attachment_id: str, offset: int = 0,
        length: int = DEFAULT_ATTACHMENT_CHUNK, *, expected_size: int | None = None,
        expected_sha256: str | None = None, allow_past_eof: bool = False,
    ) -> dict[str, Any]:
        if offset < 0 or not 1 <= length <= MAX_ATTACHMENT_CHUNK:
            raise EngineError(f"offset must be nonnegative; length must be 1..{MAX_ATTACHMENT_CHUNK} bytes")
        with self.db.transaction():
            self._get(task_id)
            try:
                record, data = self.attachments.read(task_id, attachment_id, offset, length, verify=True)
            except ValueError as exc:
                raise EngineError(str(exc), code="attachment_read_error") from exc
            if offset > record["size_bytes"] and not allow_past_eof:
                raise EngineError(f"offset exceeds attachment size ({record['size_bytes']} bytes)")
            if expected_size is not None and expected_size != record["size_bytes"]:
                raise EngineError("attachment size does not match expected_size")
            if expected_sha256 is not None and expected_sha256.lower() != record["sha256"]:
                raise EngineError("attachment SHA-256 does not match expected_sha256")
            end = offset + len(data)
            return {
                **record, "encoding": "base64", "content_base64": base64.b64encode(data).decode(),
                "offset": offset, "returned_bytes": len(data),
                "chunk_sha256": hashlib.sha256(data).hexdigest(),
                "next_offset": end if end < record["size_bytes"] else None,
            }

    # --------------------------------------------------------------- reads

    def task_detail(
        self,
        task_id: str,
        events_limit: int = 20,
        *,
        events_before_id: int | None = None,
        events_cursor: int | None = None,
        events_offset: int = 0,
    ) -> dict[str, Any]:
        if not 0 <= events_limit <= 100:
            raise EngineError("events_limit must be 0..100")
        if (events_before_id is not None and events_cursor is not None
                and events_before_id != events_cursor):
            raise EngineError("events_before_id and events_cursor must match when both are provided")
        cursor = events_before_id if events_before_id is not None else events_cursor
        if cursor is not None and cursor < 1:
            raise EngineError("events cursor must be positive")
        if events_offset < 0:
            raise EngineError("events_offset must be nonnegative")
        task = self._get(task_id)
        page = self.db.event_page(task_id, events_limit, before_id=cursor, offset=events_offset)
        return {
            "task": task,
            "merge_jobs": self.list_merge_jobs(task_id),
            "attachments": self.list_attachments(task_id),
            "cleanup_reservation": self.db.cleanup_reservation(task_id),
            "worker_workspaces": self.db.worker_workspaces(task_id),
            **page,
            "events_window": {
                "limit": events_limit,
                "total": page["events_total"],
                "has_more": page["has_more"],
                "next_cursor": page["next_cursor"],
                "cursor": cursor,
                "offset": events_offset,
                "order": "oldest_first",
            },
            "children": [summarize(c) for c in self.db.children_of(task_id)],
            "proposals": [summarize(p) for p in self.db.proposals_from(task_id)],
        }

    def my_task_context(
        self, task_id: str, events_limit: int = 15, *, record_activity: bool = False
    ) -> dict[str, Any]:
        """What an executor needs: spec + recent clarifications/review notes."""
        task = self._get(task_id)
        if record_activity and task["status"] == TaskStatus.RUNNING.value:
            with self.db.transaction():
                fresh = self._get(task_id)
                if fresh["status"] == TaskStatus.RUNNING.value:
                    ts = now_iso()
                    task = self.db.update_task(
                        task_id,
                        agent_seen_at=fresh.get("agent_seen_at") or ts,
                        last_agent_activity_at=ts,
                    )
        relevant = {
            "clarification_requested", "clarification_answered",
            "rework_requested", "stage_completed", "stage_retried",
            "design_approved", "design_rework_requested",
            "gate_approved", "gate_rejected",
            "finalize_push_failed",
            "pr_pending", "pr_created", "pr_updated", "pr_closed", "pr_merged", "pr_sync_failed",
        }
        events = [e for e in self.db.list_events(task_id, 100) if e["event_type"] in relevant]
        stage_ref = task["session_refs"].get(task["current_stage"], {})
        attempt_id = stage_ref.get("claim_id") if isinstance(stage_ref, dict) else None
        return {
            "id": task["id"],
            "title": task["title"],
            "description": task["description"],
            "acceptance_criteria": task["acceptance_criteria"],
            "repo": task["repo"],
            "base_branch": task["base_branch"],
            "integration_branch": task["integration_branch"],
            "pr_number": task["pr_number"],
            "pr_url": task["pr_url"],
            "pr_state": task["pr_state"],
            "pr_base": task["pr_base"],
            "merge_job_id": task.get("merge_job_id"),
            "merge_status": task.get("merge_status", "none"),
            "merge_commit_sha": task.get("merge_commit_sha"),
            "merge_job": public_job(self.db.get_merge_job(task["merge_job_id"])) if task.get("merge_job_id") else None,
            "branch": f"agent/{task['id']}",
            "workflow_type": task["workflow_type"],
            "include_review": task["include_review"],
            "design": task["session_refs"].get("design_review") or task["session_refs"].get("design"),
            "stage": task["current_stage"],
            "role": task_stage(task).role,
            "stage_config": task_stage(task).model_dump(),
            "plan": task["plan"],
            "stage_history": task["stage_history"],
            "stage_routes": task["stage_routes"],
            "attempt_id": attempt_id,
            "permission_mode": task["permission_mode"],
            "execution_rules": [
                "On missing info/decisions, unclear acceptance, secret/redaction/security boundaries, "
                "unauthorized destruction or baseline conflicts: request_clarification and STOP; never bypass or guess.",
                "Reports/verification go in submit_stage_result.summary; screenshots/files in output_dir + "
                "output_files and attachments, never committed (except explicitly required repo docs).",
                f"Repo writes only on agent/{task['id']}; never main/master or force-push. "
                "Readonly/research: no tracked-file edits.",
                "Check git status/recent commits against baseline; keep scope narrow; propose_followup_task creates drafts.",
                "Always submit_stage_result; review requires verdict approved/changes_requested.",
            ],
            "review_round": task["review_round"],
            "context_refs": task["context_refs"],
            "artifacts": task["artifacts"],
            "attachments": self.list_attachments(task_id),
            "attachment_limits": {
                "default_chunk_bytes": DEFAULT_ATTACHMENT_CHUNK,
                "max_file_bytes": self.settings.attachment_max_file_bytes,
                "max_task_bytes": self.settings.attachment_max_task_bytes,
            },
            "history": events[-events_limit:],
        }
