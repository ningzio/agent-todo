"""Reliable MCP Events delivery from Dot's persistent outbox."""
from __future__ import annotations

import asyncio
import json
from datetime import timedelta

from server.db import iso, now_dt, now_iso

from .webhook import DotWebhookClient, WebhookError

MAX_ATTEMPTS = 6
BASE_RETRY_SECONDS = 5
MAX_RETRY_SECONDS = 60 * 60
BATCH_SIZE = 20


class DotEventDispatcher:
    def __init__(self, engine, deliver=None):
        self.engine = engine
        self.store = engine.dot
        self.webhook = getattr(engine, "dot_webhook_client", None) or DotWebhookClient()
        self._default_delivery = self.webhook.deliver
        self.deliver = deliver or self._default_delivery
        self._lock = asyncio.Lock()

    async def tick(self) -> int:
        if not self.engine.settings.dot_enabled:
            return 0
        async with self._lock:
            self.engine.prepare_dot_dispatches()
            webhook_filter = "" if self.deliver is not self._default_delivery else "AND s.delivery_mode='webhook'"
            rows = self.store.rows(
                "SELECT o.* FROM dot_event_outbox o JOIN dot_subscriptions s ON s.id=o.subscription_id "
                "WHERE o.status='pending' AND (o.next_attempt_at IS NULL OR o.next_attempt_at<=?) "
                f"{webhook_filter} ORDER BY o.id LIMIT ?",
                (now_iso(), BATCH_SIZE),
            )
            results = await asyncio.gather(*(self._deliver_row(row) for row in rows))
            return sum(results)

    async def _deliver_row(self, row: dict) -> int:
        subscription = self.store.subscription(row["subscription_id"])
        task = self.store.db.get_task(row["task_id"])
        dispatch = self.store.dispatch(row["dispatch_id"]) if row["dispatch_id"] else None
        event = json.loads(row["payload_json"])
        valid = bool(
            subscription
            and task
            and subscription["status"] == "active"
            and subscription["expires_at"] > now_iso()
            and (task["repo"] or "_none") in self.store.projects(subscription["principal_id"])
        )
        if dispatch and dispatch.get("node_id"):
            valid = valid and self.engine.dot_graph_wake_ready(task, dispatch)
        elif dispatch:
            valid = (valid and task["status"] == "queued"
                     and task["current_stage"] == dispatch["stage"]
                     and dispatch["status"] in {"assigned", "wake_accepted"})
        else:
            valid = (valid and task["status"] == "in_review"
                     and task["review_entry_id"] == event["data"].get("review_entry_id"))
        if not valid:
            self._skip(row, "subscription_or_event_stale")
            return 0

        attempted_at = now_iso()
        with self.store.db.transaction() as c:
            updated = c.execute(
                "UPDATE dot_event_outbox SET attempt_count=attempt_count+1,last_attempt_at=? "
                "WHERE id=? AND status='pending' AND (next_attempt_at IS NULL OR next_attempt_at<=?)",
                (attempted_at, row["id"], attempted_at),
            )
            if updated.rowcount != 1:
                return 0
            attempt_count = c.execute("SELECT attempt_count FROM dot_event_outbox WHERE id=?",
                                      (row["id"],)).fetchone()["attempt_count"]

        try:
            accepted = await self.deliver(subscription, event)
            if accepted is False:
                raise WebhookError("callback_rejected", retryable=True)
        except WebhookError as exc:
            return self._record_failure(row, event, attempt_count, exc)
        except Exception:
            return self._record_failure(
                row, event, attempt_count, WebhookError("delivery_error", retryable=True)
            )

        accepted_at = now_iso()
        status_code = getattr(accepted, "status_code", 200)
        with self.store.db.transaction() as c:
            current = c.execute("SELECT status FROM dot_event_outbox WHERE id=?", (row["id"],)).fetchone()
            if current is None or current["status"] not in {"pending", "consumed"}:
                return 0
            c.execute("UPDATE dot_event_outbox SET status='accepted',accepted_at=?,next_attempt_at=NULL,"
                      "last_error=NULL,last_status_code=?,finished_at=? WHERE id=?",
                      (accepted_at, status_code, accepted_at, row["id"]))
            if dispatch:
                c.execute("UPDATE dot_dispatches SET status='wake_accepted',updated_at=? "
                          "WHERE dispatch_id=? AND status='assigned'",
                          (accepted_at, dispatch["dispatch_id"]))
            self.store.db.add_event(
                row["task_id"], "system:dot", "dot_delivery_accepted", "Dot event accepted by callback",
                {"event_id": row["event_id"], "event_name": row["event_name"],
                 "dispatch_id": row["dispatch_id"], "attempt_count": attempt_count,
                 "status_code": status_code},
                created_at=accepted_at,
            )
        return 1

    def _record_failure(self, row: dict, event: dict, attempt_count: int, error: WebhookError) -> int:
        now = now_dt()
        retry = error.retryable and attempt_count < MAX_ATTEMPTS
        delay = min(BASE_RETRY_SECONDS * (2 ** (attempt_count - 1)), MAX_RETRY_SECONDS) if retry else None
        next_attempt_at = iso(now + timedelta(seconds=delay)) if delay else None
        recorded_at = iso(now)
        finished_at = None if retry else recorded_at
        reason = error.reason
        with self.store.db.transaction() as c:
            current = c.execute("SELECT status FROM dot_event_outbox WHERE id=?", (row["id"],)).fetchone()
            if current is None or current["status"] not in {"pending", "consumed"}:
                return 0
            if current["status"] == "consumed":
                status = "consumed"
                retry = False
                next_attempt_at = None
                finished_at = iso(now)
            else:
                status = "pending" if retry else "failed"
            c.execute("UPDATE dot_event_outbox SET status=?,last_error=?,last_status_code=?,next_attempt_at=?,"
                      "finished_at=? WHERE id=?",
                      (status, reason, error.status_code, next_attempt_at, finished_at, row["id"]))
            event_type = "dot_delivery_retry" if retry else "dot_delivery_failed"
            if status == "consumed":
                event_type = "dot_delivery_ack_lost"
            content = (f"Dot event delivery failed ({reason}); retry scheduled"
                       if retry else f"Dot event delivery failed ({reason})")
            self.store.db.add_event(
                row["task_id"], "system:dot", event_type, content,
                {"event_id": row["event_id"], "event_name": row["event_name"],
                 "dispatch_id": row["dispatch_id"], "attempt_count": attempt_count,
                 "reason": reason, "status_code": error.status_code,
                 "next_attempt_at": next_attempt_at},
                created_at=recorded_at,
            )
        return 0

    def _skip(self, row: dict, reason: str) -> None:
        finished_at = now_iso()
        with self.store.db.transaction() as c:
            changed = c.execute(
                "UPDATE dot_event_outbox SET status='skipped',last_error=?,next_attempt_at=NULL,finished_at=? "
                "WHERE id=? AND status='pending'", (reason, finished_at, row["id"]),
            )
            if changed.rowcount:
                self.store.db.add_event(
                    row["task_id"], "system:dot", "dot_delivery_skipped",
                    f"Dot event delivery skipped ({reason})",
                    {"event_id": row["event_id"], "event_name": row["event_name"],
                     "dispatch_id": row["dispatch_id"], "reason": reason},
                    created_at=finished_at,
                )
