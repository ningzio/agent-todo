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
EVENTS = ("task.assigned", "task.resumed", "task.review_ready", "task.status_requested")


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
        "CREATE TABLE IF NOT EXISTS dot_status_queries ("
        "request_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), "
        "attempt_id TEXT NOT NULL, principal_id TEXT NOT NULL, worker_id TEXT NOT NULL, "
        "subscription_id TEXT NOT NULL REFERENCES dot_subscriptions(id), project_key TEXT NOT NULL, "
        "event_id TEXT UNIQUE NOT NULL, deadline_at TEXT NOT NULL, created_at TEXT NOT NULL, "
        "delivery_status TEXT NOT NULL DEFAULT 'pending' CHECK(delivery_status IN ('pending','accepted','failed','skipped')), "
        "delivery_attempts INTEGER NOT NULL DEFAULT 0, delivery_failed_at TEXT, "
        "transport_accepted_at TEXT, reply_status TEXT NOT NULL DEFAULT 'pending' "
        "CHECK(reply_status IN ('pending','progress','no_new_evidence','timeout','invalidated')), "
        "reply_outcome TEXT, evidence TEXT, reply_received_at TEXT, invalidated_at TEXT)",
        "CREATE INDEX IF NOT EXISTS idx_dot_status_task_attempt ON dot_status_queries(task_id,attempt_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_dot_status_pending_attempt "
        "ON dot_status_queries(task_id,attempt_id) WHERE reply_status='pending'",
    ):
        c.execute(sql)
    columns = {row["name"] for row in c.execute("PRAGMA table_info(dot_status_queries)")}
    if "timeout_at" not in columns:
        c.execute("ALTER TABLE dot_status_queries ADD COLUMN timeout_at TEXT")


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
            c.execute("UPDATE dot_status_queries SET reply_status='invalidated',invalidated_at=? "
                      "WHERE task_id=? AND reply_status='pending'", (now_iso(), task_id))
            c.execute("UPDATE dot_event_outbox SET status='skipped' WHERE task_id=? AND status='pending' "
                      "AND dispatch_id IS NOT NULL", (task_id,))

    def enqueue(self, subscription: dict, task_id: str, name: str, data: dict,
                dedup_key: str, dispatch_id: str | None = None) -> dict:
        event = {"eventId": "evt_" + uuid4().hex, "name": name,
                 "timestamp": now_iso(), "data": data, "cursor": None}
        with self.db.transaction() as c:
            c.execute("INSERT OR IGNORE INTO dot_event_outbox(event_id,dedup_key,subscription_id,task_id,"
                      "dispatch_id,event_name,payload_json,created_at) VALUES(?,?,?,?,?,?,?,?)",
                      (event["eventId"], dedup_key, subscription["id"], task_id, dispatch_id,
                       name, json.dumps(event, ensure_ascii=False, separators=(",", ":")), now_iso()))
        return event

    def status_query(self, request_id: str) -> dict | None:
        rows = self.rows("SELECT * FROM dot_status_queries WHERE request_id=?", (request_id,))
        return rows[0] if rows else None

    def status_query_for_event(self, event_id: str) -> dict | None:
        rows = self.rows("SELECT * FROM dot_status_queries WHERE event_id=?", (event_id,))
        return rows[0] if rows else None

    def pending_status_query(self, task_id: str, attempt_id: str) -> dict | None:
        rows = self.rows(
            "SELECT * FROM dot_status_queries WHERE task_id=? AND attempt_id=? AND reply_status='pending'",
            (task_id, attempt_id),
        )
        return rows[0] if rows else None

    def insert_status_query(self, *, request_id: str, task_id: str, attempt_id: str,
                            principal_id: str, worker_id: str, subscription_id: str,
                            project_key: str, event: dict, deadline_at: str,
                            created_at: str) -> None:
        with self.db.transaction() as c:
            c.execute(
                "INSERT INTO dot_status_queries(request_id,task_id,attempt_id,principal_id,worker_id,"
                "subscription_id,project_key,event_id,deadline_at,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (request_id, task_id, attempt_id, principal_id, worker_id, subscription_id,
                 project_key, event["eventId"], deadline_at, created_at),
            )

    def mark_status_delivery_attempt(self, request_id: str, *, accepted: bool) -> None:
        with self.db.transaction() as c:
            if accepted:
                c.execute(
                    "UPDATE dot_status_queries SET delivery_status='accepted',"
                    "transport_accepted_at=?,delivery_attempts=delivery_attempts+1 "
                    "WHERE request_id=? AND delivery_status IN ('pending','failed')",
                    (now_iso(), request_id),
                )
            else:
                c.execute(
                    "UPDATE dot_status_queries SET delivery_status='failed',"
                    "delivery_failed_at=?,delivery_attempts=delivery_attempts+1 "
                    "WHERE request_id=? AND delivery_status IN ('pending','failed')",
                    (now_iso(), request_id),
                )

    def mark_status_delivery_unavailable(self, request_id: str) -> None:
        """Expose that no transport is configured without pretending a send occurred."""
        with self.db.transaction() as c:
            c.execute(
                "UPDATE dot_status_queries SET delivery_status='failed',delivery_failed_at=? "
                "WHERE request_id=? AND delivery_status IN ('pending','failed')",
                (now_iso(), request_id),
            )

    def expire_status_queries(self, now: str | None = None) -> None:
        now = now or now_iso()
        with self.db.transaction() as c:
            c.execute(
                "UPDATE dot_status_queries SET reply_status='timeout',timeout_at=? "
                "WHERE reply_status='pending' AND deadline_at<=?", (now, now)
            )
            c.execute(
                "UPDATE dot_event_outbox SET status='skipped' WHERE status='pending' AND "
                "event_id IN (SELECT event_id FROM dot_status_queries WHERE reply_status='timeout')"
            )

    def invalidate_status_query(self, request_id: str) -> None:
        with self.db.transaction() as c:
            c.execute(
                "UPDATE dot_status_queries SET reply_status='invalidated',invalidated_at=? "
                "WHERE request_id=? AND reply_status='pending'", (now_iso(), request_id)
            )
            c.execute(
                "UPDATE dot_event_outbox SET status='skipped' WHERE status='pending' AND event_id "
                "IN (SELECT event_id FROM dot_status_queries WHERE request_id=?)", (request_id,)
            )

    def record_status_reply(self, request_id: str, outcome: str, evidence: str | None) -> dict | None:
        with self.db.transaction() as c:
            row = c.execute("SELECT * FROM dot_status_queries WHERE request_id=?", (request_id,)).fetchone()
            if row is None:
                return None
            if row["reply_status"] != "pending":
                return {**dict(row), "idempotent_replay": True}
            ts = now_iso()
            c.execute(
                "UPDATE dot_status_queries SET reply_status=?,reply_outcome=?,evidence=?,reply_received_at=? "
                "WHERE request_id=? AND reply_status='pending'",
                (outcome, outcome, evidence, ts, request_id),
            )
            updated = c.execute("SELECT * FROM dot_status_queries WHERE request_id=?", (request_id,)).fetchone()
            return {**dict(updated), "idempotent_replay": False}

    def status_probe_result(self, request_id: str) -> dict | None:
        row = self.status_query(request_id)
        if not row:
            return None
        return row

    def review_ready(self, task: dict) -> None:
        project = task["repo"] or "_none"
        for sub in self.rows("SELECT * FROM dot_subscriptions WHERE project_key=? AND event_name='task.review_ready' "
                             "AND status='active' AND expires_at>?", (project, now_iso())):
            if project in self.projects(sub["principal_id"]):
                self.enqueue(sub, task["id"], "task.review_ready",
                             {"project_key": project, "task_id": task["id"], "review_entry_id": task["review_entry_id"]},
                             f"review:{sub['id']}:{task['review_entry_id']}")
