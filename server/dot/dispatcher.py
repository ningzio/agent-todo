"""Persistent local wake-up seam; this phase deliberately has no HTTP sender.

Tests/embedders inject an async ``deliver(subscription, event) -> bool``.
True means L1 accepted only; fetch records L2 and submission records L4.
Retries keep the persisted event ID and payload. Production signing, backoff,
wake timeouts and OAuth belong to a later integration unit.
"""
from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable

from server.db import now_iso

LocalDelivery = Callable[[dict, dict], Awaitable[bool]]


class DotEventDispatcher:
    def __init__(self, engine, deliver: LocalDelivery | None = None):
        self.engine = engine
        self.store = engine.dot
        self.deliver = deliver
        self._lock = asyncio.Lock()

    async def tick(self) -> int:
        if not self.engine.settings.dot_enabled:
            return 0
        async with self._lock:
            self.store.expire_status_queries()
            self.engine.prepare_dot_dispatches()
            if self.deliver is None:
                # This repository baseline has no HTTPS sender. Record that
                # status-query delivery is unavailable; never imply a webhook
                # was attempted or accepted.
                for row in self.store.rows(
                    "SELECT request_id FROM dot_status_queries WHERE reply_status='pending' "
                    "AND delivery_status IN ('pending','failed')"
                ):
                    self.store.mark_status_delivery_unavailable(row["request_id"])
                return 0
            sent = 0
            for row in self.store.rows("SELECT * FROM dot_event_outbox WHERE status='pending' ORDER BY id LIMIT 20"):
                with self.store.db.transaction() as c:
                    sub = self.store.subscription(row["subscription_id"])
                    task = self.store.db.get_task(row["task_id"])
                    status_query = self.store.status_query_for_event(row["event_id"])
                    if status_query:
                        # Status probes are a separate experiment record. They
                        # never claim, touch, or otherwise mutate the task.
                        ref = task["session_refs"].get(task["current_stage"], {}) if task else {}
                        valid = (
                            status_query["reply_status"] == "pending"
                            and sub is not None and sub["status"] == "active"
                            and sub["expires_at"] > now_iso()
                            and status_query["project_key"] in self.store.projects(status_query["principal_id"])
                            and task is not None and task["status"] == "running"
                            and task["stage_executor"] == "dot"
                            and task["permission_mode"] == "readonly"
                            and task["locked_by_worker_id"] == status_query["worker_id"]
                            and isinstance(ref, dict) and ref.get("claim_id") == status_query["attempt_id"]
                            and status_query["deadline_at"] > now_iso()
                        )
                        latest = self.store.latest_dispatch(status_query["task_id"]) if task else None
                        valid = valid and latest is not None and latest["dispatch_id"] == status_query["attempt_id"] and latest["status"] == "claimed"
                        if not valid:
                            if status_query["reply_status"] == "pending":
                                c.execute(
                                    "UPDATE dot_status_queries SET reply_status='invalidated',invalidated_at=? "
                                    "WHERE request_id=? AND reply_status='pending'", (now_iso(), status_query["request_id"])
                                )
                            c.execute("UPDATE dot_event_outbox SET status='skipped' WHERE id=?", (row["id"],))
                            continue
                        c.execute("UPDATE dot_event_outbox SET attempt_count=attempt_count+1 WHERE id=?", (row["id"],))
                    else:
                        valid = (sub["status"] == "active" and sub["expires_at"] > now_iso()
                                 and (task["repo"] or "_none") in self.store.projects(sub["principal_id"]))
                    dispatch = self.store.dispatch(row["dispatch_id"]) if row["dispatch_id"] else None
                    if status_query:
                        dispatch = None
                    elif dispatch:
                        valid = valid and task["status"] == "queued" and task["current_stage"] == dispatch["stage"] and dispatch["status"] in {"assigned", "wake_accepted"}
                    else:
                        event = json.loads(row["payload_json"])
                        valid = valid and task["status"] == "in_review" and task["review_entry_id"] == event["data"].get("review_entry_id")
                    if not valid:
                        c.execute("UPDATE dot_event_outbox SET status='skipped' WHERE id=?", (row["id"],))
                        continue
                    if not status_query:
                        c.execute("UPDATE dot_event_outbox SET attempt_count=attempt_count+1 WHERE id=?", (row["id"],))
                # Never hold a SQLite transaction while calling the delivery seam.
                try:
                    accepted = await self.deliver(sub, json.loads(row["payload_json"]))
                except Exception:
                    accepted = False  # Failure stays local; it cannot roll back the task/email path.
                if accepted:
                    with self.store.db.transaction() as c:
                        c.execute("UPDATE dot_event_outbox SET status='accepted',accepted_at=? "
                                  "WHERE id=? AND status IN ('pending','consumed')", (now_iso(), row["id"]))
                        if dispatch:
                            c.execute("UPDATE dot_dispatches SET status='wake_accepted',updated_at=? "
                                      "WHERE dispatch_id=? AND status='assigned'", (now_iso(), dispatch["dispatch_id"]))
                    if status_query:
                        self.store.mark_status_delivery_attempt(status_query["request_id"], accepted=True)
                    sent += 1
                elif status_query:
                    self.store.mark_status_delivery_attempt(status_query["request_id"], accepted=False)
            return sent
