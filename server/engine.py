"""Workflow engine: all task state transitions and guardrails live here."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from shared.models import (
    TERMINAL_STATUSES,
    AttachmentUpload,
    EventType,
    NotifyPolicy,
    PRState,
    ReviewVerdict,
    StageRouteOverride,
    TaskCreate,
    TaskStatus,
    WorkerFinalizeRequest,
    WorkerProgressRequest,
    WorkflowType,
)
from shared.permissions import HUMAN_ONLY_PERMISSION_ATOMS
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
    requires_published_task_branch,
    target_base,
    task_pr_branch,
)
from .merge_queue import MergeQueueMixin, public_job
from .notifier.dispatcher import NotificationDispatcher
from .task_eligibility import eligibility_snapshot
from .workflow_config import WorkflowConfig

MAX_SUBTASKS = 3
log = logging.getLogger(__name__)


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
    return {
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

    def _require_status(self, task: dict[str, Any], *allowed: TaskStatus) -> None:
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
            )]
            queued.sort(key=lambda task: (task.get("created_at") or "", task["id"]))
            for task in queued:
                stage = task_stage(task)
                project_id = task.get("repo") or "_none"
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
        return self._get(task_id)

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
            self._require_status(task, TaskStatus.DRAFT)
            before = task
            fields: dict[str, Any] = {"status": TaskStatus.QUEUED.value}
            overrides = overrides or {}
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
                        title=task["title"], workflow_type=wf,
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
            self.db.update_task(task_id, **fields)
            self._transition_event(task_id, actor, EventType.APPROVED, "approved", before=before)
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
            if worker["running_count"] > 0 or running:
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

    def claim(
        self, worker_id: str, capabilities: list[str],
        *, available_executors: list[str] | None = None,
        finalize_push_check: bool = False,
    ) -> dict[str, Any] | None:
        validated_assignments: dict[tuple[str, str], dict[str, Any]] = {}
        assignment_registry: dict[str, Any] | None = None
        reserved_by_worker = 0
        reserved_by_worker_executor: dict[str, int] = {}

        def eligible(task: dict[str, Any]) -> bool:
            nonlocal assignment_registry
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

    def prepare_dot_dispatches(self) -> int:
        """Assign one eligible readonly stage, leaving task status queued until fetch."""
        if not self.settings.dot_enabled:
            return 0
        worker, principal = self.settings.dot_worker_id, self.settings.dot_principal_id
        with self.db.transaction() as c:
            self.dot.expire_subscriptions()
            busy = c.execute("SELECT 1 FROM dot_dispatches WHERE worker_id=? "
                             "AND status IN ('assigned','wake_accepted','claimed')", (worker,)).fetchone()
            if busy:
                return 0
            for row in c.execute("SELECT id FROM tasks WHERE status='queued' AND stage_executor='dot' "
                                 "ORDER BY CASE priority WHEN 'P0' THEN 0 WHEN 'P1' THEN 1 ELSE 2 END,created_at,id").fetchall():
                task = self._get(row["id"])
                project = task["repo"] or "_none"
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
            if replay:
                self.touch_activity_lease(task_id, dispatch_id, principal)
            else:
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

    def request_clarification(
        self, task_id: str, question: str, actor: str = "executor",
        *, attempt_id: str | None = None,
    ) -> dict[str, Any]:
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
            with self.attachments.add_many(task_id, attachments or []) as records:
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

    def request_rework(
        self, task_id: str, feedback: str, actor: str = "muse"
    ) -> dict[str, Any]:
        if not feedback.strip():
            raise EngineError("feedback must contain non-whitespace characters",
                              code="invalid_arguments", field="feedback")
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
            )
            if task["pr_state"] == PRState.MERGED.value:
                # Rework may publish more commits on the same branch. Its old
                # merged PR must not satisfy acceptance of the new work.
                self.db.update_task(task_id, pr_number=None, pr_url=None, pr_state=PRState.PENDING.value)
                self.db.add_event(task_id, actor, EventType.PR_UPDATED,
                                  "Rework after merge: discover/create a PR for the next published commit",
                                  {"previous_pr_number": task["pr_number"], "previous_pr_url": task["pr_url"]})
            self._transition_event(task_id, actor, EventType.REWORK_REQUESTED, feedback, before=task)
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
            with self.attachments.add_many(task_id, [upload]) as records:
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

    def get_attachment(self, task_id: str, attachment_id: str, offset: int = 0, length: int = 65536) -> dict[str, Any]:
        if offset < 0 or not 1 <= length <= 1024 * 1024:
            raise EngineError("offset must be nonnegative; length must be 1..1048576 bytes")
        with self.db.transaction():
            self._get(task_id)
            record, data = self.attachments.read(task_id, attachment_id, offset, length)
            next_offset = offset + len(data)
            return {**record, "encoding": "base64", "content_base64": base64.b64encode(data).decode(),
                    "offset": offset, "next_offset": next_offset if next_offset < record["size_bytes"] else None}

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
                "max_file_bytes": self.settings.attachment_max_file_bytes,
                "max_task_bytes": self.settings.attachment_max_task_bytes,
            },
            "history": events[-events_limit:],
        }
