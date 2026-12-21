"""Dot subscriptions and event outbox, separate from Muse's email outbox.

Webhook destinations and signing secrets are encrypted before they reach SQLite.
Task status writes belong exclusively to TaskEngine.
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import secrets
from datetime import timedelta
from typing import Any
from uuid import uuid4

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from server.db import Database, iso, now_dt, now_iso

ACTIVE = ("assigned", "wake_accepted", "claimed")
EVENTS = ("task.assigned", "task.resumed", "task.review_ready")
logger = logging.getLogger(__name__)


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
        "created_at TEXT NOT NULL, updated_at TEXT NOT NULL, "
        "delivery_mode TEXT NOT NULL DEFAULT 'local', callback_url_hash TEXT, "
        "callback_url_ciphertext TEXT, signing_secret_ciphertext TEXT, "
        "previous_signing_secret_ciphertext TEXT, previous_secret_expires_at TEXT)",
        "CREATE TABLE IF NOT EXISTS dot_subscription_merges ("
        "subscription_id TEXT PRIMARY KEY REFERENCES dot_subscriptions(id), "
        "kept_subscription_id TEXT NOT NULL REFERENCES dot_subscriptions(id), merged_at TEXT NOT NULL)",
        "CREATE TABLE IF NOT EXISTS dot_dispatches ("
        "dispatch_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), "
        "stage TEXT NOT NULL, worker_id TEXT NOT NULL, principal_id TEXT NOT NULL, "
        "subscription_id TEXT NOT NULL REFERENCES dot_subscriptions(id), "
        "status TEXT NOT NULL DEFAULT 'assigned', assigned_at TEXT NOT NULL, "
        "claimed_at TEXT, settled_at TEXT, updated_at TEXT NOT NULL, "
        "node_id TEXT, attempt_id TEXT, fence INTEGER)",
        "CREATE TABLE IF NOT EXISTS dot_task_requests ("
        "principal_id TEXT NOT NULL, project_key TEXT NOT NULL, request_hash TEXT NOT NULL, "
        "task_id TEXT NOT NULL REFERENCES tasks(id), created_at TEXT NOT NULL, "
        "PRIMARY KEY(principal_id,project_key,request_hash))",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_dot_active_dispatch "
        "ON dot_dispatches(task_id) WHERE status IN ('assigned','wake_accepted','claimed')",
        "CREATE TABLE IF NOT EXISTS dot_event_outbox ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE NOT NULL, "
        "dedup_key TEXT UNIQUE NOT NULL, subscription_id TEXT NOT NULL REFERENCES dot_subscriptions(id), "
        "task_id TEXT NOT NULL REFERENCES tasks(id), dispatch_id TEXT REFERENCES dot_dispatches(dispatch_id), "
        "event_name TEXT NOT NULL, payload_json TEXT NOT NULL, "
        "status TEXT NOT NULL DEFAULT 'pending', attempt_count INTEGER NOT NULL DEFAULT 0, "
        "created_at TEXT NOT NULL, accepted_at TEXT, last_attempt_at TEXT, "
        "next_attempt_at TEXT, last_error TEXT, last_status_code INTEGER, finished_at TEXT)",
        "CREATE INDEX IF NOT EXISTS idx_dot_outbox_pending ON dot_event_outbox(status,id)",
        "CREATE TABLE IF NOT EXISTS dot_callback_verifications ("
        "principal_id TEXT NOT NULL, callback_url_hash TEXT NOT NULL, "
        "verified_at TEXT NOT NULL, expires_at TEXT NOT NULL, "
        "PRIMARY KEY(principal_id,callback_url_hash))",
    ):
        c.execute(sql)
    subscription_columns = {row["name"] for row in c.execute("PRAGMA table_info(dot_subscriptions)")}
    for name, column_type in (
        ("delivery_mode", "TEXT NOT NULL DEFAULT 'local'"),
        ("callback_url_hash", "TEXT"),
        ("callback_url_ciphertext", "TEXT"),
        ("signing_secret_ciphertext", "TEXT"),
        ("previous_signing_secret_ciphertext", "TEXT"),
        ("previous_secret_expires_at", "TEXT"),
    ):
        if name not in subscription_columns:
            c.execute(f"ALTER TABLE dot_subscriptions ADD COLUMN {name} {column_type}")
    outbox_columns = {row["name"] for row in c.execute("PRAGMA table_info(dot_event_outbox)")}
    for name, column_type in (
        ("last_attempt_at", "TEXT"),
        ("next_attempt_at", "TEXT"),
        ("last_error", "TEXT"),
        ("last_status_code", "INTEGER"),
        ("finished_at", "TEXT"),
    ):
        if name not in outbox_columns:
            c.execute(f"ALTER TABLE dot_event_outbox ADD COLUMN {name} {column_type}")
    c.execute("CREATE INDEX IF NOT EXISTS idx_dot_outbox_due ON dot_event_outbox(status,next_attempt_at,id)")
    dispatch_columns = {row["name"] for row in c.execute("PRAGMA table_info(dot_dispatches)")}
    for name, column_type in (
        ("node_id", "TEXT"),
        ("attempt_id", "TEXT"),
        ("fence", "INTEGER"),
    ):
        if name not in dispatch_columns:
            c.execute(f"ALTER TABLE dot_dispatches ADD COLUMN {name} {column_type}")
    _merge_duplicate_subscriptions(c)
    c.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_dot_active_subscription "
              "ON dot_subscriptions(principal_id,project_key,event_name,delivery_mode) WHERE status='active'")


def _merge_duplicate_subscriptions(c) -> None:
    groups = c.execute(
        "SELECT principal_id,project_key,event_name,delivery_mode FROM dot_subscriptions "
        "WHERE status='active' GROUP BY principal_id,project_key,event_name,delivery_mode HAVING COUNT(*)>1"
    ).fetchall()
    merged_at = now_iso()
    for group in groups:
        subscriptions = c.execute(
            "SELECT id FROM dot_subscriptions WHERE principal_id=? AND project_key=? AND event_name=? "
            "AND delivery_mode=? AND status='active' ORDER BY updated_at DESC,created_at DESC,id DESC",
            tuple(group),
        ).fetchall()
        kept_id = subscriptions[0]["id"]
        for subscription in subscriptions[1:]:
            sid = subscription["id"]
            c.execute("UPDATE dot_subscriptions SET status='revoked',updated_at=? WHERE id=?", (merged_at, sid))
            c.execute("INSERT INTO dot_subscription_merges(subscription_id,kept_subscription_id,merged_at) "
                      "VALUES(?,?,?)", (sid, kept_id, merged_at))
            c.execute("UPDATE dot_dispatches SET subscription_id=?,updated_at=? WHERE subscription_id=? "
                      "AND status IN ('assigned','wake_accepted','claimed')", (kept_id, merged_at, sid))
            # Preserve queued work and stable event IDs, but discard duplicate
            # deliveries already represented on the retained subscription.
            for event in c.execute("SELECT id,dedup_key FROM dot_event_outbox "
                                   "WHERE subscription_id=? AND status='pending' ORDER BY id", (sid,)).fetchall():
                dedup_key = event["dedup_key"].replace(sid, kept_id)
                existing = c.execute("SELECT 1 FROM dot_event_outbox WHERE dedup_key=? AND id!=?",
                                     (dedup_key, event["id"])).fetchone()
                if existing:
                    c.execute("UPDATE dot_event_outbox SET status='skipped',last_error='subscription_superseded',"
                              "next_attempt_at=NULL,finished_at=? WHERE id=?", (merged_at, event["id"]))
                else:
                    c.execute("UPDATE dot_event_outbox SET subscription_id=?,dedup_key=? WHERE id=?",
                              (kept_id, dedup_key, event["id"]))
            logger.warning("Merged duplicate Dot subscription %s into %s", sid, kept_id)


class DotStore:
    def active_dispatch_snapshot(self) -> list[dict[str, Any]]:
        """Expose routing fences without callback credentials or delivery mutations."""
        return self.db.query_all(
            "SELECT task_id, stage, node_id, worker_id, status FROM dot_dispatches "
            "WHERE status IN ('assigned','wake_accepted','claimed')"
        )

    def shadow_routing_snapshot(
        self, principal: str, worker_id: str,
    ) -> dict[str, list[dict[str, Any]]]:
        """Read only the grant, subscription and dispatch facts used by Dot routing."""
        grants = self.db.query_all(
            "SELECT project_key FROM dot_project_grants "
            "WHERE principal_id=? AND enabled=1 ORDER BY project_key",
            (principal,),
        )
        subscriptions = self.db.query_all(
            "SELECT project_key, event_name, status, expires_at, delivery_mode "
            "FROM dot_subscriptions WHERE principal_id=? AND worker_id=? "
            "ORDER BY project_key, event_name, delivery_mode",
            (principal, worker_id),
        )
        dispatches = self.db.query_all(
            "SELECT d.task_id, d.stage, d.node_id, d.worker_id, d.status, d.subscription_id, "
            "s.project_key, s.event_name, s.status AS subscription_status, "
            "s.expires_at AS subscription_expires_at "
            "FROM dot_dispatches d LEFT JOIN dot_subscriptions s ON s.id=d.subscription_id "
            "WHERE d.principal_id=? AND d.worker_id=? "
            "AND d.status IN ('assigned','wake_accepted','claimed') "
            "ORDER BY d.assigned_at, d.dispatch_id",
            (principal, worker_id),
        )
        return {"project_grants": grants, "subscriptions": subscriptions, "dispatches": dispatches}

    def __init__(self, db: Database, settings=None):
        self.db = db
        key_material = ""
        if settings is not None:
            key_material = settings.dot_webhook_encryption_key or settings.dot_mcp_token
        self._encryption_key = hashlib.sha256(
            b"agent-todo:dot-webhook-credentials:v1\0" + key_material.encode("utf-8")
        ).digest() if key_material else None

    def _encrypt(self, subscription_id: str, field: str, value: str) -> str:
        if self._encryption_key is None:
            raise ValueError("webhook credential encryption is unavailable")
        nonce = secrets.token_bytes(12)
        aad = f"{subscription_id}:{field}".encode("utf-8")
        encrypted = AESGCM(self._encryption_key).encrypt(nonce, value.encode("utf-8"), aad)
        return "v1:" + base64.urlsafe_b64encode(nonce + encrypted).decode("ascii")

    def _decrypt(self, subscription_id: str, field: str, value: str) -> str:
        if self._encryption_key is None or not value.startswith("v1:"):
            raise ValueError("webhook credential is unavailable")
        encrypted = base64.urlsafe_b64decode(value[3:].encode("ascii"))
        aad = f"{subscription_id}:{field}".encode("utf-8")
        return AESGCM(self._encryption_key).decrypt(encrypted[:12], encrypted[12:], aad).decode("utf-8")

    def rows(self, sql: str, args=()) -> list[dict[str, Any]]:
        with self.db.transaction() as c:
            return [dict(row) for row in c.execute(sql, args).fetchall()]

    def projects(self, principal: str) -> list[str]:
        return [r["project_key"] for r in self.rows(
            "SELECT project_key FROM dot_project_grants WHERE principal_id=? AND enabled=1",
            (principal,),
        )]

    def requested_task(self, principal: str, project: str, request_hash: str) -> str | None:
        with self.db.transaction() as c:
            row = c.execute(
                "SELECT task_id FROM dot_task_requests "
                "WHERE principal_id=? AND project_key=? AND request_hash=?",
                (principal, project, request_hash),
            ).fetchone()
        return row["task_id"] if row else None

    def record_task_request(self, principal: str, project: str, request_hash: str,
                            task_id: str, created_at: str) -> None:
        with self.db.transaction() as c:
            c.execute(
                "INSERT INTO dot_task_requests(principal_id,project_key,request_hash,task_id,created_at) "
                "VALUES(?,?,?,?,?)",
                (principal, project, request_hash, task_id, created_at),
            )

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
                rows = c.execute("SELECT id FROM dot_subscriptions WHERE principal_id=? AND project_key=? "
                                 "AND status='revoked'", (principal, project)).fetchall()
                for row in rows:
                    self._skip_subscription_events(c, row["id"], "project_revoked")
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

    def subscribe(self, principal: str, worker: str, project: str, name: str, expires: str,
                  *, delivery_mode: str = "local", callback_url: str | None = None,
                  signing_secret: str | None = None) -> dict:
        if delivery_mode not in {"local", "webhook"}:
            raise ValueError("unsupported delivery mode")
        now = now_iso()
        with self.db.transaction() as c:
            existing = self._subscription_for_key(c, principal, project, name, delivery_mode)
            sid = existing["id"] if existing else self.subscription_id(principal, project, name, delivery_mode)
            callback_hash = callback_ciphertext = secret_ciphertext = None
            previous_ciphertext = previous_expires_at = None
            if delivery_mode == "webhook":
                if not callback_url or not signing_secret:
                    raise ValueError("webhook callback credentials are required")
                callback_hash = hashlib.sha256(callback_url.encode("utf-8")).hexdigest()
                callback_ciphertext = self._encrypt(sid, "callback_url", callback_url)
                secret_ciphertext = self._encrypt(sid, "signing_secret", signing_secret)
                if (existing and existing["status"] == "active" and existing["callback_url_hash"] == callback_hash
                        and existing["signing_secret_ciphertext"]):
                    try:
                        old_secret = self._decrypt(sid, "signing_secret", existing["signing_secret_ciphertext"])
                    except Exception:
                        old_secret = None
                    if old_secret and old_secret != signing_secret:
                        previous_ciphertext = existing["signing_secret_ciphertext"]
                        previous_expires_at = iso(now_dt() + timedelta(minutes=5))
                    elif existing["previous_signing_secret_ciphertext"]:
                        previous_ciphertext = existing["previous_signing_secret_ciphertext"]
                        previous_expires_at = existing["previous_secret_expires_at"]
            c.execute(
                "INSERT INTO dot_subscriptions(id,principal_id,worker_id,project_key,event_name,status,"
                "expires_at,created_at,updated_at,delivery_mode,callback_url_hash,callback_url_ciphertext,"
                "signing_secret_ciphertext,previous_signing_secret_ciphertext,previous_secret_expires_at) "
                "VALUES(?,?,?,?,?,'active',?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                "worker_id=excluded.worker_id,status='active',expires_at=excluded.expires_at,updated_at=excluded.updated_at,"
                "callback_url_hash=excluded.callback_url_hash,callback_url_ciphertext=excluded.callback_url_ciphertext,"
                "signing_secret_ciphertext=excluded.signing_secret_ciphertext,"
                "previous_signing_secret_ciphertext=excluded.previous_signing_secret_ciphertext,"
                "previous_secret_expires_at=excluded.previous_secret_expires_at",
                (sid, principal, worker, project, name, expires, now, now, delivery_mode, callback_hash,
                 callback_ciphertext, secret_ciphertext, previous_ciphertext, previous_expires_at),
            )
            if existing and existing["worker_id"] != worker:
                self.refresh_liveness(existing["worker_id"])
            self.refresh_liveness(worker)
        return {"id": sid, "refreshBefore": expires, "cursor": None, "truncated": False}

    @staticmethod
    def _subscription_for_key(c, principal: str, project: str, name: str, delivery_mode: str):
        return c.execute(
            "SELECT s.* FROM dot_subscriptions s WHERE principal_id=? AND project_key=? AND event_name=? "
            "AND delivery_mode=? AND NOT EXISTS (SELECT 1 FROM dot_subscription_merges m WHERE m.subscription_id=s.id) "
            "ORDER BY CASE status WHEN 'active' THEN 0 WHEN 'expired' THEN 1 ELSE 2 END,"
            "updated_at DESC,created_at DESC,id DESC LIMIT 1",
            (principal, project, name, delivery_mode),
        ).fetchone()

    def subscription_id(self, principal: str, project: str, name: str, delivery_mode: str = "local") -> str:
        with self.db.transaction() as c:
            existing = self._subscription_for_key(c, principal, project, name, delivery_mode)
            if existing:
                return existing["id"]
        identity = json.dumps([principal, project, name, delivery_mode], ensure_ascii=False, separators=(",", ":"))
        return "sub_" + hashlib.sha256(identity.encode("utf-8")).hexdigest()[:24]

    def renew_for_poll(self, principal: str, worker: str, project: str, name: str, expires: str) -> None:
        """Renew registered delivery modes independently; never make one stand in for another."""
        with self.db.transaction() as c:
            webhook = self._subscription_for_key(c, principal, project, name, "webhook")
            if webhook and webhook["status"] in {"active", "expired"}:
                c.execute("UPDATE dot_subscriptions SET status='active',expires_at=?,updated_at=? WHERE id=?",
                          (expires, now_iso(), webhook["id"]))
                self.refresh_liveness(webhook["worker_id"])
                local = self._subscription_for_key(c, principal, project, name, "local")
                if local and local["status"] in {"active", "expired"}:
                    c.execute("UPDATE dot_subscriptions SET status='active',expires_at=?,updated_at=? WHERE id=?",
                              (expires, now_iso(), local["id"]))
            else:
                self.subscribe(principal, worker, project, name, expires)

    def callback_verified(self, principal: str, callback_url: str) -> bool:
        callback_hash = hashlib.sha256(callback_url.encode("utf-8")).hexdigest()
        rows = self.rows("SELECT expires_at FROM dot_callback_verifications WHERE principal_id=? "
                         "AND callback_url_hash=?", (principal, callback_hash))
        return bool(rows and rows[0]["expires_at"] > now_iso())

    def mark_callback_verified(self, principal: str, callback_url: str) -> None:
        callback_hash = hashlib.sha256(callback_url.encode("utf-8")).hexdigest()
        verified_at = now_iso()
        expires_at = iso(now_dt() + timedelta(minutes=5))
        with self.db.transaction() as c:
            c.execute("INSERT INTO dot_callback_verifications VALUES(?,?,?,?) "
                      "ON CONFLICT(principal_id,callback_url_hash) DO UPDATE SET "
                      "verified_at=excluded.verified_at,expires_at=excluded.expires_at",
                      (principal, callback_hash, verified_at, expires_at))

    def unsubscribe_matching(self, principal: str, name: str, project: str, callback_url: str) -> bool:
        callback_hash = hashlib.sha256(callback_url.encode("utf-8")).hexdigest()
        rows = self.rows("SELECT id FROM dot_subscriptions WHERE principal_id=? AND event_name=? "
                         "AND project_key=? AND delivery_mode='webhook' AND callback_url_hash=?",
                         (principal, name, project, callback_hash))
        if not rows:
            return False
        return self.unsubscribe(principal, rows[0]["id"])

    def unsubscribe(self, principal: str, sid: str) -> bool:
        with self.db.transaction() as c:
            rows = self.rows("SELECT * FROM dot_subscriptions WHERE id=? AND principal_id=?", (sid, principal))
            if not rows:
                return False
            c.execute("UPDATE dot_subscriptions SET status='unsubscribed',updated_at=? WHERE id=?", (now_iso(), sid))
            self._skip_subscription_events(c, sid, "subscription_unsubscribed")
            self.expire_subscriptions()
            self.refresh_liveness(rows[0]["worker_id"])
            return True

    def expire_subscriptions(self) -> None:
        with self.db.transaction() as c:
            expiring = c.execute("SELECT id FROM dot_subscriptions WHERE status='active' AND expires_at<=?",
                                 (now_iso(),)).fetchall()
            c.execute("UPDATE dot_subscriptions SET status='expired',updated_at=? "
                      "WHERE status='active' AND expires_at<=?", (now_iso(), now_iso()))
            for row in expiring:
                self._skip_subscription_events(c, row["id"], "subscription_expired")
            c.execute(
                "UPDATE dot_dispatches SET subscription_id=(SELECT s.id FROM dot_subscriptions s "
                "JOIN tasks t ON s.project_key=COALESCE(t.repo,'_none') "
                "JOIN dot_event_outbox o ON o.dispatch_id=dot_dispatches.dispatch_id "
                "AND o.event_name=s.event_name WHERE s.principal_id=dot_dispatches.principal_id "
                "AND s.worker_id=dot_dispatches.worker_id AND s.status='active' AND s.expires_at>? "
                "ORDER BY CASE s.delivery_mode WHEN 'webhook' THEN 0 ELSE 1 END,s.created_at LIMIT 1) "
                "WHERE status IN ('assigned','wake_accepted') AND subscription_id IN "
                "(SELECT id FROM dot_subscriptions WHERE status!='active') AND EXISTS ("
                "SELECT 1 FROM dot_subscriptions s JOIN tasks t ON s.project_key=COALESCE(t.repo,'_none') "
                "JOIN dot_event_outbox o ON o.dispatch_id=dot_dispatches.dispatch_id "
                "AND o.event_name=s.event_name WHERE s.principal_id=dot_dispatches.principal_id "
                "AND s.worker_id=dot_dispatches.worker_id AND s.status='active' AND s.expires_at>?)",
                (now_iso(), now_iso()),
            )
            c.execute(
                "UPDATE dot_dispatches SET status='aborted',settled_at=?,updated_at=? "
                "WHERE status IN ('assigned','wake_accepted') AND subscription_id IN "
                "(SELECT id FROM dot_subscriptions WHERE status!='active')",
                (now_iso(), now_iso()),
            )
            for row in self.rows("SELECT id FROM workers WHERE node_kind='push_mcp'"):
                self.refresh_liveness(row["id"])

    def _skip_subscription_events(self, c, subscription_id: str, reason: str) -> None:
        rows = c.execute("SELECT id,task_id,event_id,event_name,dispatch_id FROM dot_event_outbox "
                         "WHERE subscription_id=? AND status='pending'", (subscription_id,)).fetchall()
        finished_at = now_iso()
        for row in rows:
            c.execute("UPDATE dot_event_outbox SET status='skipped',last_error=?,next_attempt_at=NULL,finished_at=? "
                      "WHERE id=? AND status='pending'", (reason, finished_at, row["id"]))
            self.db.add_event(row["task_id"], "system:dot", "dot_delivery_skipped",
                              f"Dot event delivery skipped ({reason})", {
                                  "event_id": row["event_id"], "event_name": row["event_name"],
                                  "dispatch_id": row["dispatch_id"], "reason": reason,
                              }, created_at=finished_at)

    def subscription(self, sid: str) -> dict | None:
        rows = self.rows("SELECT * FROM dot_subscriptions WHERE id=?", (sid,))
        if not rows:
            return None
        subscription = rows[0]
        if subscription.get("delivery_mode") == "webhook":
            try:
                subscription["callback_url"] = self._decrypt(
                    sid, "callback_url", subscription["callback_url_ciphertext"]
                )
                subscription["signing_secret"] = self._decrypt(
                    sid, "signing_secret", subscription["signing_secret_ciphertext"]
                )
                previous = subscription.get("previous_signing_secret_ciphertext")
                subscription["previous_signing_secret"] = (
                    self._decrypt(sid, "signing_secret", previous) if previous else None
                )
                subscription["credentials_unavailable"] = False
            except Exception:
                subscription["callback_url"] = None
                subscription["signing_secret"] = None
                subscription["previous_signing_secret"] = None
                subscription["credentials_unavailable"] = True
        return subscription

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
            c.execute("UPDATE dot_event_outbox SET status='skipped',last_error='dispatch_no_longer_active',"
                      "next_attempt_at=NULL,finished_at=? WHERE task_id=? AND status='pending' "
                      "AND dispatch_id IS NOT NULL", (now_iso(), task_id))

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
                             "AND status='active' AND expires_at>? AND (delivery_mode='webhook' OR NOT EXISTS ("
                             "SELECT 1 FROM dot_subscriptions h WHERE h.principal_id=dot_subscriptions.principal_id "
                             "AND h.project_key=dot_subscriptions.project_key AND h.event_name=dot_subscriptions.event_name "
                             "AND h.delivery_mode='webhook' AND h.status='active' AND h.expires_at>?))",
                             (project, now_iso(), now_iso())):
            if project in self.projects(sub["principal_id"]):
                self.enqueue(sub, task["id"], "task.review_ready",
                             {"project_key": project, "task_id": task["id"], "review_entry_id": task["review_entry_id"]},
                             f"review:{sub['id']}:{task['review_entry_id']}")
