"""Dot control records, separate from Muse's email outbox.

This phase stores local subscriptions only: no callback URLs or signing secrets.
Task status writes belong exclusively to TaskEngine.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import uuid4

from server.db import Database, now_iso

ACTIVE = ("assigned", "wake_accepted", "claimed")
EVENTS = ("task.assigned", "task.resumed", "task.review_ready")


def init_schema(c) -> None:
    # execute(), not executescript(): preserve the caller's migration transaction.
    for sql in (
        "CREATE TABLE IF NOT EXISTS dot_project_grants ("
        "principal_id TEXT NOT NULL, project_key TEXT NOT NULL, "
        "max_profile TEXT NOT NULL DEFAULT 'readonly' CHECK(max_profile='readonly'), "
        "enabled INTEGER NOT NULL DEFAULT 1, updated_at TEXT NOT NULL, "
        "PRIMARY KEY(principal_id,project_key))",
        "CREATE TABLE IF NOT EXISTS dot_subscriptions ("
        "id TEXT PRIMARY KEY, principal_id TEXT NOT NULL, worker_id TEXT NOT NULL, "
        "project_key TEXT NOT NULL, event_name TEXT NOT NULL, "
        "status TEXT NOT NULL DEFAULT 'active', expires_at TEXT NOT NULL, "
        "created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
        "CREATE TABLE IF NOT EXISTS dot_dispatches ("
        "dispatch_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), "
        "stage TEXT NOT NULL, worker_id TEXT NOT NULL, principal_id TEXT NOT NULL, "
        "subscription_id TEXT NOT NULL REFERENCES dot_subscriptions(id), "
        "status TEXT NOT NULL DEFAULT 'assigned', assigned_at TEXT NOT NULL, "
        "claimed_at TEXT, settled_at TEXT, updated_at TEXT NOT NULL)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_dot_active_dispatch "
        "ON dot_dispatches(task_id) WHERE status IN ('assigned','wake_accepted','claimed')",
        "CREATE TABLE IF NOT EXISTS dot_event_outbox ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE NOT NULL, "
        "dedup_key TEXT UNIQUE NOT NULL, subscription_id TEXT NOT NULL REFERENCES dot_subscriptions(id), "
        "task_id TEXT NOT NULL REFERENCES tasks(id), dispatch_id TEXT REFERENCES dot_dispatches(dispatch_id), "
        "event_name TEXT NOT NULL, payload_json TEXT NOT NULL, "
        "status TEXT NOT NULL DEFAULT 'pending', attempt_count INTEGER NOT NULL DEFAULT 0, "
        "created_at TEXT NOT NULL, accepted_at TEXT)",
        "CREATE INDEX IF NOT EXISTS idx_dot_outbox_pending ON dot_event_outbox(status,id)",
    ):
        c.execute(sql)


class DotStore:
    def __init__(self, db: Database):
        self.db = db

    def rows(self, sql: str, args=()) -> list[dict[str, Any]]:
        with self.db.transaction() as c:
            return [dict(row) for row in c.execute(sql, args).fetchall()]

    def projects(self, principal: str) -> list[str]:
        return [r["project_key"] for r in self.rows(
            "SELECT project_key FROM dot_project_grants WHERE principal_id=? AND enabled=1",
            (principal,),
        )]

    def grant(self, principal: str, project: str, enabled: bool) -> None:
        with self.db.transaction() as c:
            c.execute(
                "INSERT INTO dot_project_grants(principal_id,project_key,enabled,updated_at) "
                "VALUES(?,?,?,?) ON CONFLICT(principal_id,project_key) DO UPDATE SET "
                "enabled=excluded.enabled,updated_at=excluded.updated_at",
                (principal, project, enabled, now_iso()),
            )
            if not enabled:
                c.execute("UPDATE dot_subscriptions SET status='revoked',updated_at=? "
                          "WHERE principal_id=? AND project_key=?", (now_iso(), principal, project))
                self.expire_subscriptions()

    def refresh_liveness(self, worker_id: str) -> None:
        with self.db.transaction() as c:
            row = c.execute("SELECT MAX(expires_at) AS until FROM dot_subscriptions "
                            "WHERE worker_id=? AND status='active' AND expires_at>?",
                            (worker_id, now_iso())).fetchone()
            c.execute("UPDATE workers SET liveness_until=? WHERE id=? AND node_kind='push_mcp'",
                      (row["until"], worker_id))

    def record_activity(self, worker: str, principal: str, connection_method: str) -> None:
        """Authenticated MCP activity, independent of subscriptions/heartbeats."""
        with self.db.transaction() as c:
            c.execute("UPDATE workers SET last_seen_at=?,connection_method=? "
                      "WHERE id=? AND node_kind='push_mcp' "
                      "AND json_extract(metadata_json,'$.principal_id')=?",
                      (now_iso(), connection_method, worker, principal))

    def subscribe(self, principal: str, worker: str, project: str, name: str, expires: str) -> dict:
        sid = "sub_" + hashlib.sha256(json.dumps([principal, worker, project, name]).encode()).hexdigest()[:24]
        with self.db.transaction() as c:
            c.execute("INSERT INTO dot_subscriptions VALUES(?,?,?,?,?,'active',?,?,?) "
                      "ON CONFLICT(id) DO UPDATE SET status='active',expires_at=excluded.expires_at,updated_at=excluded.updated_at",
                      (sid, principal, worker, project, name, expires, now_iso(), now_iso()))
            self.refresh_liveness(worker)
        return {"id": sid, "refreshBefore": expires, "cursor": None, "truncated": False}

    def unsubscribe(self, principal: str, sid: str) -> bool:
        with self.db.transaction() as c:
            rows = self.rows("SELECT * FROM dot_subscriptions WHERE id=? AND principal_id=?", (sid, principal))
            if not rows:
                return False
            c.execute("UPDATE dot_subscriptions SET status='unsubscribed',updated_at=? WHERE id=?", (now_iso(), sid))
            self.expire_subscriptions()
            self.refresh_liveness(rows[0]["worker_id"])
            return True

    def expire_subscriptions(self) -> None:
        with self.db.transaction() as c:
            c.execute("UPDATE dot_subscriptions SET status='expired',updated_at=? "
                      "WHERE status='active' AND expires_at<=?", (now_iso(), now_iso()))
            c.execute("UPDATE dot_event_outbox SET status='skipped' WHERE status='pending' AND "
                      "subscription_id IN (SELECT id FROM dot_subscriptions WHERE status!='active')")
            c.execute("UPDATE dot_dispatches SET status='aborted',settled_at=?,updated_at=? "
                      "WHERE status IN ('assigned','wake_accepted') AND subscription_id IN "
                      "(SELECT id FROM dot_subscriptions WHERE status!='active')", (now_iso(), now_iso()))
            for row in self.rows("SELECT id FROM workers WHERE node_kind='push_mcp'"):
                self.refresh_liveness(row["id"])

    def subscription(self, sid: str) -> dict | None:
        rows = self.rows("SELECT * FROM dot_subscriptions WHERE id=?", (sid,))
        return rows[0] if rows else None

    def dispatch(self, dispatch_id: str) -> dict | None:
        rows = self.rows("SELECT * FROM dot_dispatches WHERE dispatch_id=?", (dispatch_id,))
        return rows[0] if rows else None

    def latest_dispatch(self, task_id: str) -> dict | None:
        rows = self.rows("SELECT * FROM dot_dispatches WHERE task_id=? ORDER BY rowid DESC LIMIT 1", (task_id,))
        return rows[0] if rows else None

    def settle(self, task_id: str, status: str) -> None:
        with self.db.transaction() as c:
            c.execute("UPDATE dot_dispatches SET status=?,settled_at=?,updated_at=? "
                      "WHERE task_id=? AND status IN ('assigned','wake_accepted','claimed')",
                      (status, now_iso(), now_iso(), task_id))
            c.execute("UPDATE dot_event_outbox SET status='skipped' WHERE task_id=? AND status='pending' "
                      "AND dispatch_id IS NOT NULL", (task_id,))

    def enqueue(self, subscription: dict, task_id: str, name: str, data: dict,
                dedup_key: str, dispatch_id: str | None = None) -> None:
        event = {"eventId": "evt_" + uuid4().hex, "name": name,
                 "timestamp": now_iso(), "data": data, "cursor": None}
        with self.db.transaction() as c:
            c.execute("INSERT OR IGNORE INTO dot_event_outbox(event_id,dedup_key,subscription_id,task_id,"
                      "dispatch_id,event_name,payload_json,created_at) VALUES(?,?,?,?,?,?,?,?)",
                      (event["eventId"], dedup_key, subscription["id"], task_id, dispatch_id,
                       name, json.dumps(event, ensure_ascii=False, separators=(",", ":")), now_iso()))

    def review_ready(self, task: dict) -> None:
        project = task["repo"] or "_none"
        for sub in self.rows("SELECT * FROM dot_subscriptions WHERE project_key=? AND event_name='task.review_ready' "
                             "AND status='active' AND expires_at>?", (project, now_iso())):
            if project in self.projects(sub["principal_id"]):
                self.enqueue(sub, task["id"], "task.review_ready",
                             {"project_key": project, "task_id": task["id"], "review_entry_id": task["review_entry_id"]},
                             f"review:{sub['id']}:{task['review_entry_id']}")
