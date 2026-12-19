"""Decides *when* to wake Muse by email and drains the outbox."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import timedelta
from typing import Any

from shared.models import SETTLED_STATUSES, EventType, NotifyPolicy, TaskStatus
from shared.workflows import pending_human_gate

from ..config import Settings
from ..db import Database, iso, now_dt, now_iso
from .base import EmailMessage, EmailProvider

log = logging.getLogger("agent_todo.notifier")

ATTENTION = {TaskStatus.BLOCKED.value, TaskStatus.FAILED.value}
# Bound network I/O below the DB claim's 120s lease. Cancellation/crashes keep
# ownership until expiry: the remote recipient may already have accepted mail.
SEND_TIMEOUT_SECONDS = 60


class NotificationDispatcher:
    def __init__(self, db: Database, settings: Settings, provider: EmailProvider):
        self.db = db
        self.settings = settings
        self.provider = provider
        self._drain_lock = asyncio.Lock()

    # ------------------------------------------------------------ enqueue

    def maybe_enqueue_for_task(
        self, task: dict[str, Any], trigger_event: str = ""
    ) -> int | None:
        """Called by the engine after a status transition. Returns outbox id or None."""
        policy = task["notify_policy"]
        status = task["status"]
        if policy == NotifyPolicy.NEVER.value:
            return None

        # A design gate always needs a decision. on_attention must wake Muse;
        # parent_done must not wait for siblings while this child cannot proceed.
        if pending_human_gate(task) and status == TaskStatus.IN_REVIEW.value:
            delay = self.settings.digest_interval_minutes if policy == NotifyPolicy.DIGEST.value else 0
            return self._enqueue(task, task["current_stage"], delay_minutes=delay)

        if status in ATTENTION:
            return self._enqueue(task, trigger_event or status, delay_minutes=0)

        if status == TaskStatus.CANCELLED.value and policy == NotifyPolicy.PARENT_DONE.value and task.get("parent_id"):
            return self._maybe_enqueue_parent_rollup(task)

        if status != TaskStatus.IN_REVIEW.value:
            return None  # draft/queued/running/done/cancelled stay silent

        if policy == NotifyPolicy.ON_ATTENTION.value:
            return None
        if policy == NotifyPolicy.DIGEST.value:
            return self._enqueue(
                task, trigger_event or status, self.settings.digest_interval_minutes
            )
        if policy == NotifyPolicy.PARENT_DONE.value and task.get("parent_id"):
            return self._maybe_enqueue_parent_rollup(task)
        return self._enqueue(task, trigger_event or status, delay_minutes=0)

    def _maybe_enqueue_parent_rollup(self, child: dict[str, Any]) -> int | None:
        parent = self.db.get_task(child["parent_id"])
        if parent is None:
            return None
        siblings = self.db.children_of(parent["id"])
        if not all(
            TaskStatus(s["status"]) in SETTLED_STATUSES
            and not pending_human_gate(s)
            for s in siblings
        ):
            return None
        latest = max(s["updated_at"] for s in siblings)
        return self._enqueue(
            parent,
            "children_settled",
            delay_minutes=0,
            children=siblings,
            dedup_suffix=latest,
        )

    def _enqueue(
        self,
        task: dict[str, Any],
        trigger: str,
        delay_minutes: int,
        children: list[dict[str, Any]] | None = None,
        dedup_suffix: str | None = None,
    ) -> int | None:
        tid = task["id"]
        recipient = self._recipient_for_task(task)
        if not recipient:
            # A canary must never fall back to the general Muse mailbox when
            # its isolated recipient is missing, including during rollback.
            log.error("requirement_graph_canary_notification_suppressed: missing recipient for %s", tid)
            self.db.trip_requirement_graph_batch_for_task(
                tid, "notification_recipient_missing",
            )
            return None
        status = task["status"]
        domain = self.settings.email_domain
        root = task.get("email_thread_id") or f"<task-{tid}@{domain}>"
        suffix = dedup_suffix or f"{task['updated_at']}:{self.db.last_event_id(tid)}"
        dedup_key = f"{tid}:{trigger}:{task['status']}:{suffix}"
        scheduled = iso(now_dt() + timedelta(minutes=delay_minutes))
        subject, body = self._render(task, trigger, children)

        # Legacy digest means delayed per-task mail, not a combined digest.
        # Keep its existing exemption from the immediate-mail cooldown.
        if delay_minutes == 0:
            window_start = iso(
                now_dt() - timedelta(seconds=self.settings.notify_cooldown_seconds)
            )
            recent = self.db.count_sent_since(tid, window_start)
            if recent >= self.settings.notify_max_per_window:
                oid = self.db.insert_outbox(
                    {
                        "task_id": tid,
                        "trigger_event": trigger,
                        "recipient": recipient,
                        "subject": subject,
                        "body": body,
                        "status": "suppressed",
                        "dedup_key": dedup_key,
                        "scheduled_for": now_iso(),
                    }
                )
                if oid is not None:
                    self.db.update_task(tid, needs_human=True)
                    self.db.add_event(
                        tid,
                        "system",
                        EventType.NOTIFICATION_SUPPRESSED,
                        "notification cooldown hit; flagged needs_human",
                    )
                    self.db.trip_requirement_graph_batch_for_task(
                        tid, "notification_suppressed",
                    )
                return None

        first = self.db.count_outbox_for_task(tid) == 0
        seq = self.db.count_outbox_for_task(tid) + 1
        message_id = root if first else f"<task-{tid}-{seq}@{domain}>"
        oid = self.db.insert_outbox(
            {
                "task_id": tid,
                "trigger_event": trigger,
                "recipient": recipient,
                "subject": subject,
                "body": body,
                "message_id": message_id,
                "in_reply_to": None if first else root,
                "status": "pending",
                "dedup_key": dedup_key,
                "scheduled_for": scheduled,
                "cooldown_exempt": delay_minutes > 0,
                "state_bound_status": (
                    status if trigger != "children_settled" and status in {
                        TaskStatus.BLOCKED.value, TaskStatus.FAILED.value, TaskStatus.IN_REVIEW.value,
                    } else None
                ),
                "state_revision": (
                    task.get("status_revision", 0)
                    if trigger != "children_settled" and status in {
                        TaskStatus.BLOCKED.value, TaskStatus.FAILED.value, TaskStatus.IN_REVIEW.value,
                    } else None
                ),
            }
        )
        if oid is not None and not task.get("email_thread_id"):
            self.db.update_task(tid, email_thread_id=root)
        return oid

    def _recipient_for_task(self, task: dict[str, Any]) -> str:
        canary_task_id = self.settings.requirement_graph_canary_task_id
        if canary_task_id and task["id"] == canary_task_id:
            return self.settings.requirement_graph_canary_recipient.strip()
        return self.settings.muse_email

    # ------------------------------------------------------------- render

    def _render(
        self,
        task: dict[str, Any],
        trigger: str,
        children: list[dict[str, Any]] | None,
    ) -> tuple[str, str]:
        tid = task["id"]
        design_gate = task["workflow_type"] == "design_first" and task["current_stage"] == "design_review"
        status = "DESIGN_REVIEW / 待设计审批" if design_gate else task["status"].upper()
        if not design_gate and pending_human_gate(task):
            status = "HUMAN_GATE / 待人工验收"
        subject = f"[AgentTodo][{status}][{tid}] {task['title']}"
        lines = [
            f"Task: {tid}  |  {task['title']}",
            f"Status: {task['status']}  (stage: {task['current_stage']}, "
            f"workflow: {task['workflow_type']})",
            f"Recorded at: {task['updated_at']} (check current task state before acting)",
            f"Dashboard: {self.settings.hub_public_url.rstrip('/')} (search {tid})",
        ]
        if task.get("repo"):
            branch = (task["artifacts"] or {}).get("branch_name") or f"agent/{tid}"
            lines.append(f"Repo: {task['repo']}  |  Branch: {branch}")
        if task.get("result_summary"):
            lines += ["", "Summary:", task["result_summary"][:1200]]
            if len(task["result_summary"]) > 1200:
                lines.append("[Summary truncated; read the full report via get_task_detail or the dashboard.]")
        attachment_count = len(self.db.list_attachments(tid))
        if attachment_count:
            lines.append(f"Attachments: {attachment_count} (retrieve via MCP or dashboard)")
        pr = task.get("pr_url") or (task["artifacts"] or {}).get("pr_url")
        if pr:
            lines.append(f"PR: {pr} ({task.get('pr_state', 'none')})")
        elif task.get("pr_state") == "pending":
            lines.append("PR: pending; configure GITHUB_TOKEN or create manually and use set_task_pr.")
        if task["status"] == TaskStatus.BLOCKED.value and task.get("blocking_question"):
            lines += ["", "Blocking question:", task["blocking_question"]]
        if children:
            lines += ["", "Subtasks:"]
            for c in children:
                lines.append(
                    f"- {c['id']} [{c['status']}] {c['title']}: "
                    f"{(c.get('result_summary') or '')[:200]}"
                )
        proposals = self.db.proposals_from(tid)
        if proposals:
            lines += ["", "Follow-up proposals (draft, awaiting approval):"]
            for p in proposals:
                lines.append(f"- {p['id']}: {p['title']}")
        if task.get("needs_human"):
            lines += ["", "NOTE: this task is flagged for human attention; inspect its question and events before retrying."]
        lines += ["", "Suggested next step:", self._next_step(task)]
        return subject, "\n".join(lines)

    @staticmethod
    def _next_step(task: dict[str, Any]) -> str:
        tid, status = task["id"], task["status"]
        if task["workflow_type"] == "design_first" and task["current_stage"] == "design_review":
            return (
                f"Await the user's design decision, then approve_design('{tid}') to queue develop "
                f"or request_design_rework('{tid}', feedback=...). Development cannot be claimed before approval."
            )
        if pending_human_gate(task) and status == TaskStatus.IN_REVIEW.value:
            return (
                f"Verify in the browser, then approve_gate('{tid}', note=...) or "
                f"reject_gate('{tid}', feedback=...). To assign acceptance to a worker, use retry_stage."
            )
        if status == TaskStatus.BLOCKED.value:
            return (
                f"Answer via answer_clarification('{tid}', answer=...) if you can; "
                "otherwise ask the user and then call it."
            )
        if status == TaskStatus.FAILED.value:
            return (
                f"Decide: request_rework('{tid}', feedback=...) to retry with a new "
                "approach, or report the failure to the user."
            )
        if status == TaskStatus.IN_REVIEW.value:
            if task.get("repo") and task.get("artifacts", {}).get("branch_name"):
                return (
                    f"Review and merge the PR, then call complete_task('{tid}') to refresh its state. "
                    f"Without GitHub access, record the merged PR with set_task_pr first. "
                    f"Otherwise request_rework('{tid}', feedback=...)."
                )
            return (
                f"If acceptance criteria are met call complete_task('{tid}') and report "
                f"to the user; else request_rework('{tid}', feedback=...)."
            )
        return f"Inspect with get_task_detail('{tid}')."

    # -------------------------------------------------------------- drain

    def _record_failure(
        self, row: dict[str, Any], provider: str, error: str | None,
        *, retryable: bool = False, retry_at: str | None = None,
    ) -> None:
        next_attempt = (retry_at or iso(now_dt() + timedelta(minutes=10))) if retryable else None
        with self.db.transaction():
            if not self.db.update_outbox_claim(
                row["id"], row["claim_token"], status="pending" if retryable else "failed", provider=provider,
                error=error, scheduled_for=next_attempt or row["scheduled_for"],
            ):
                return
            # Transport diagnostics stay in the authenticated outbox. Events
            # carry a reference and safe metadata for the timeline/live stream.
            self.db.add_event(
                row["task_id"], "system",
                EventType.NOTIFICATION_RETRY if retryable else EventType.NOTIFICATION_FAILED,
                f"notification delivery failed by {provider}" + ("; retry scheduled" if retryable else ""),
                {"outbox_id": row["id"], "provider": provider, "next_attempt_at": next_attempt},
            )
            self.db.trip_requirement_graph_batch_for_task(
                row["task_id"], "notification_delivery_failed",
            )

    def _supersede_stale_reminder(
        self, row: dict[str, Any], task: dict[str, Any] | None,
    ) -> None:
        expected_status = row["state_bound_status"]
        current_status = task["status"] if task else None
        expected_revision = row["state_revision"]
        current_revision = task.get("status_revision", 0) if task else None
        if task is None:
            reason = "task_missing"
        elif current_status != expected_status:
            reason = f"status_changed:{expected_status}->{current_status}"
        else:
            reason = f"state_reentered:{expected_status}:revision_{expected_revision}->{current_revision}"
        with self.db.transaction():
            if self.db.update_outbox_claim(
                row["id"], row["claim_token"], status="superseded", superseded_reason=reason,
            ):
                self.db.add_event(
                    row["task_id"], "system", EventType.NOTIFICATION_SUPERSEDED,
                    "pending notification superseded because its task state changed",
                    {"outbox_id": row["id"], "expected_status": expected_status,
                     "current_status": current_status, "expected_revision": expected_revision,
                     "current_revision": current_revision, "reason": reason},
                )

    async def process_outbox_once(self) -> int:
        # Overlapping drains must not send the same pending row twice.
        async with self._drain_lock:
            return await self._process_outbox_once()

    async def _process_outbox_once(self) -> int:
        sent = 0
        for candidate in self.db.due_outbox():
            row = self.db.claim_outbox(candidate["id"])
            if row is None:
                continue
            if row.get("state_bound_status"):
                task = self.db.get_task(row["task_id"])
                if (
                    task is None
                    or task["status"] != row["state_bound_status"]
                    or task.get("status_revision", 0) != row.get("state_revision", 0)
                ):
                    self._supersede_stale_reminder(row, task)
                    continue
                # Keep the queued snapshot available for stale audit, while
                # refreshing active reminders to exactly the task data sent.
                subject, body = self._render(task, row["trigger_event"], None)
                if not self.db.update_outbox_claim(
                    row["id"], row["claim_token"], release=False, subject=subject, body=body,
                ):
                    continue
                row = {**row, "subject": subject, "body": body}
            window_start = iso(
                now_dt() - timedelta(seconds=self.settings.notify_cooldown_seconds)
            )
            if (
                not row["cooldown_exempt"]
                and self.db.count_sent_since(row["task_id"], window_start)
                >= self.settings.notify_max_per_window
            ):
                # Keep recovery backlogs instead of dropping them or bursting past
                # the per-task limit once the provider becomes available again.
                self.db.update_outbox_claim(
                    row["id"], row["claim_token"], scheduled_for=iso(
                        now_dt() + timedelta(seconds=self.settings.notify_cooldown_seconds)
                    ),
                )
                continue
            identity = row["dedup_key"] or row["message_id"] or f"outbox/{row['id']}"
            msg = EmailMessage(
                to=row["recipient"],
                subject=row["subject"],
                text_body=row["body"],
                message_id=row["message_id"],
                in_reply_to=row["in_reply_to"],
                references=[row["in_reply_to"]] if row["in_reply_to"] else [],
                idempotency_key="agent-todo/" + hashlib.sha256(identity.encode()).hexdigest(),
            )
            try:
                result = await asyncio.wait_for(self.provider.send(msg), SEND_TIMEOUT_SECONDS)
            except Exception as e:  # noqa: BLE001
                if self.provider.name == "resend":
                    # Never persist an arbitrary exception that could echo a key.
                    self._record_failure(row, "resend", "resend send exception", retryable=True)
                    log.warning("Resend send crashed: error_type=%s", type(e).__name__)
                    continue
                self._record_failure(row, self.provider.name, str(e))
                log.exception("email send crashed")
                continue
            if result.ok:
                with self.db.transaction():
                    if not self.db.update_outbox_claim(
                        row["id"], row["claim_token"], status="sent",
                        provider=result.provider, provider_msg_id=result.provider_msg_id,
                        sent_at=now_iso(), error=None,
                    ):
                        continue
                    self.db.add_event(
                        row["task_id"], "system", EventType.NOTIFIED,
                        f"notification delivered by {result.provider}",
                    )
                    sent += 1
            else:
                self._record_failure(row, result.provider, result.error,
                                     retryable=result.retryable, retry_at=result.retry_at)
        return sent
