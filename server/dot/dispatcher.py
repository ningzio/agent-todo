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
            self.engine.prepare_dot_dispatches()
            if self.deliver is None:
                return 0
            sent = 0
            for row in self.store.rows("SELECT * FROM dot_event_outbox WHERE status='pending' ORDER BY id LIMIT 20"):
                with self.store.db.transaction() as c:
                    sub = self.store.subscription(row["subscription_id"])
                    task = self.store.db.get_task(row["task_id"])
                    valid = (sub["status"] == "active" and sub["expires_at"] > now_iso()
                             and (task["repo"] or "_none") in self.store.projects(sub["principal_id"]))
                    dispatch = self.store.dispatch(row["dispatch_id"]) if row["dispatch_id"] else None
                    if dispatch:
                        valid = valid and task["status"] == "queued" and task["current_stage"] == dispatch["stage"] and dispatch["status"] in {"assigned", "wake_accepted"}
                    else:
                        event = json.loads(row["payload_json"])
                        valid = valid and task["status"] == "in_review" and task["review_entry_id"] == event["data"].get("review_entry_id")
                    if not valid:
                        c.execute("UPDATE dot_event_outbox SET status='skipped' WHERE id=?", (row["id"],))
                        continue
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
                    sent += 1
            return sent
