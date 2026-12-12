"""Persistence for per-project automatic assignment and its audit trail."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from .catalog import DEFAULT_WORKSPACE_ID


ASSIGNMENT_POLICY_VERSION = "agent_auto_assignment_v1"
ASSIGNMENT_SCHEMA_NAME = "project_auto_assignment"
ASSIGNMENT_SCHEMA_VERSION = 1


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def initialize_schema(connection) -> None:
    """Create assignment tables after the legacy task table exists."""
    connection.execute(
        "CREATE TABLE IF NOT EXISTS project_auto_assignment_settings ("
        "workspace_id TEXT NOT NULL, project_id TEXT NOT NULL, enabled INTEGER NOT NULL "
        "DEFAULT 0 CHECK(enabled IN (0, 1)), updated_by TEXT, updated_at TEXT NOT NULL, "
        "PRIMARY KEY(workspace_id, project_id))"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS task_auto_assignments ("
        "task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, stage TEXT NOT NULL, "
        "project_id TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN "
        "('assigned', 'assigned_human', 'claimed', 'refused', 'revoked', 'expired', 'released')), "
        "agent_id TEXT, agent_instance_id TEXT, worker_id TEXT, executor TEXT, claim_token TEXT, "
        "lease_expires_at TEXT, assigned_at TEXT, claimed_at TEXT, decision_reason TEXT, "
        "candidates_json TEXT NOT NULL DEFAULT '[]', decision_fingerprint TEXT, "
        "updated_at TEXT NOT NULL, PRIMARY KEY(task_id, stage))"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_task_auto_assignments_lease "
        "ON task_auto_assignments(project_id, status, lease_expires_at)"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS auto_assignment_events ("
        "event_id TEXT PRIMARY KEY, created_at TEXT NOT NULL, actor TEXT NOT NULL, "
        "event_type TEXT NOT NULL, project_id TEXT, task_id TEXT, stage TEXT, "
        "payload_json TEXT NOT NULL DEFAULT '{}')"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_auto_assignment_events_project "
        "ON auto_assignment_events(project_id, created_at)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_auto_assignment_events_task "
        "ON auto_assignment_events(task_id, stage, created_at)"
    )
    connection.execute(
        "INSERT INTO agent_registry_versions(name, version, applied_at) VALUES (?,?,?) "
        "ON CONFLICT(name) DO NOTHING",
        (ASSIGNMENT_SCHEMA_NAME, ASSIGNMENT_SCHEMA_VERSION, _now_iso()),
    )


class AutoAssignmentStore:
    """Keeps configuration, assignment leases, and decision audit writes atomic."""

    def __init__(self, database):
        self.database = database

    def get_project(self, project_id: str, *, workspace_id: str = DEFAULT_WORKSPACE_ID) -> dict[str, Any]:
        row = self.database.query_one(
            "SELECT * FROM project_auto_assignment_settings WHERE workspace_id=? AND project_id=?",
            (workspace_id, project_id),
        )
        if row is None:
            return {
                "workspace_id": workspace_id,
                "project_id": project_id,
                "enabled": False,
                "updated_by": None,
                "updated_at": None,
                "policy_version": ASSIGNMENT_POLICY_VERSION,
            }
        result = dict(row)
        result["enabled"] = bool(result["enabled"])
        result["policy_version"] = ASSIGNMENT_POLICY_VERSION
        return result

    def list_projects(self, *, workspace_id: str = DEFAULT_WORKSPACE_ID) -> list[dict[str, Any]]:
        rows = self.database.query_all(
            "SELECT * FROM project_auto_assignment_settings WHERE workspace_id=? "
            "ORDER BY project_id",
            (workspace_id,),
        )
        return [
            {
                **dict(row),
                "enabled": bool(row["enabled"]),
                "policy_version": ASSIGNMENT_POLICY_VERSION,
            }
            for row in rows
        ]

    def is_enabled(self, project_id: str | None, *, workspace_id: str = DEFAULT_WORKSPACE_ID) -> bool:
        if not project_id:
            return False
        row = self.database.query_one(
            "SELECT enabled FROM project_auto_assignment_settings WHERE workspace_id=? AND project_id=?",
            (workspace_id, project_id),
        )
        return bool(row and row["enabled"])

    def set_project_enabled(
        self,
        project_id: str,
        enabled: bool,
        *,
        actor: str = "admin",
        workspace_id: str = DEFAULT_WORKSPACE_ID,
    ) -> dict[str, Any]:
        if not project_id or project_id != project_id.strip():
            raise ValueError("project_id must be nonempty and have no surrounding whitespace")
        now = _now_iso()
        with self.database.transaction() as connection:
            previous = connection.execute(
                "SELECT enabled FROM project_auto_assignment_settings "
                "WHERE workspace_id=? AND project_id=?",
                (workspace_id, project_id),
            ).fetchone()
            previous_enabled = bool(previous and previous["enabled"])
            if previous is None or previous_enabled != enabled:
                connection.execute(
                    "INSERT INTO project_auto_assignment_settings(workspace_id, project_id, enabled, "
                    "updated_by, updated_at) VALUES (?,?,?,?,?) ON CONFLICT(workspace_id, project_id) "
                    "DO UPDATE SET enabled=excluded.enabled, updated_by=excluded.updated_by, "
                    "updated_at=excluded.updated_at",
                    (workspace_id, project_id, int(enabled), actor, now),
                )
                self.add_event(
                    "project_config_changed",
                    project_id=project_id,
                    actor=actor,
                    payload={
                        "policy_version": ASSIGNMENT_POLICY_VERSION,
                        "previous_enabled": previous_enabled,
                        "enabled": enabled,
                    },
                    created_at=now,
                )
                if not enabled:
                    self._revoke_unclaimed(project_id, actor=actor, created_at=now)
            setting = self.get_project(project_id, workspace_id=workspace_id)
            setting["changed"] = previous is None or previous_enabled != enabled
            return setting

    def _revoke_unclaimed(self, project_id: str, *, actor: str, created_at: str) -> None:
        with self.database.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM task_auto_assignments WHERE project_id=? "
                "AND status IN ('assigned', 'assigned_human')",
                (project_id,),
            ).fetchall()
            for row in rows:
                connection.execute(
                    "UPDATE task_auto_assignments SET status='revoked', claim_token=NULL, "
                    "lease_expires_at=NULL, decision_reason='project_disabled', updated_at=? "
                    "WHERE task_id=? AND stage=? AND status IN ('assigned', 'assigned_human')",
                    (created_at, row["task_id"], row["stage"]),
                )
                self.add_event(
                    "assignment_revoked",
                    project_id=project_id,
                    task_id=row["task_id"],
                    stage=row["stage"],
                    actor=actor,
                    payload={
                        "policy_version": ASSIGNMENT_POLICY_VERSION,
                        "reason": "project_disabled",
                        "agent_id": row["agent_id"],
                        "agent_instance_id": row["agent_instance_id"],
                        "worker_id": row["worker_id"],
                        "executor": row["executor"],
                    },
                    created_at=created_at,
                )

    def get_assignment(self, task_id: str, stage: str) -> dict[str, Any] | None:
        row = self.database.query_one(
            "SELECT * FROM task_auto_assignments WHERE task_id=? AND stage=?",
            (task_id, stage),
        )
        return self._decode_assignment(row) if row else None

    def list_assignments(self, *, project_id: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM task_auto_assignments"
        args: tuple[Any, ...] = ()
        if project_id is not None:
            sql += " WHERE project_id=?"
            args = (project_id,)
        sql += " ORDER BY updated_at, task_id, stage"
        return [self._decode_assignment(row) for row in self.database.query_all(sql, args)]

    def active_assignments(self, *, as_of: str) -> list[dict[str, Any]]:
        rows = self.database.query_all(
            "SELECT * FROM task_auto_assignments WHERE status='assigned' "
            "AND lease_expires_at>? ORDER BY assigned_at, task_id, stage",
            (as_of,),
        )
        return [self._decode_assignment(row) for row in rows]

    def record_decision(
        self,
        *,
        task_id: str,
        stage: str,
        project_id: str,
        status: str,
        candidates: list[dict[str, Any]],
        fingerprint: str,
        reason: str | None = None,
        selected: dict[str, Any] | None = None,
        lease_token: str | None = None,
        lease_expires_at: str | None = None,
        actor: str = "system",
    ) -> dict[str, Any]:
        if status not in {"assigned", "assigned_human", "refused"}:
            raise ValueError("invalid automatic assignment decision status")
        now = _now_iso()
        selected = selected or {}
        with self.database.transaction() as connection:
            existing_row = connection.execute(
                "SELECT * FROM task_auto_assignments WHERE task_id=? AND stage=?",
                (task_id, stage),
            ).fetchone()
            existing = self._decode_assignment(existing_row) if existing_row else None
            duplicate_refusal = bool(
                status == "refused" and existing and existing["status"] == "refused"
                and existing["decision_fingerprint"] == fingerprint
            )
            connection.execute(
                "INSERT INTO task_auto_assignments(task_id, stage, project_id, status, agent_id, "
                "agent_instance_id, worker_id, executor, claim_token, lease_expires_at, assigned_at, "
                "claimed_at, decision_reason, candidates_json, decision_fingerprint, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(task_id, stage) DO UPDATE SET "
                "project_id=excluded.project_id, status=excluded.status, agent_id=excluded.agent_id, "
                "agent_instance_id=excluded.agent_instance_id, worker_id=excluded.worker_id, "
                "executor=excluded.executor, claim_token=excluded.claim_token, "
                "lease_expires_at=excluded.lease_expires_at, assigned_at=excluded.assigned_at, "
                "claimed_at=excluded.claimed_at, decision_reason=excluded.decision_reason, "
                "candidates_json=excluded.candidates_json, "
                "decision_fingerprint=excluded.decision_fingerprint, updated_at=excluded.updated_at",
                (
                    task_id,
                    stage,
                    project_id,
                    status,
                    selected.get("agent_id"),
                    selected.get("agent_instance_id"),
                    selected.get("worker_id"),
                    selected.get("executor"),
                    lease_token,
                    lease_expires_at,
                    now if selected else None,
                    None,
                    reason,
                    _json(candidates),
                    fingerprint,
                    now,
                ),
            )
            if not duplicate_refusal:
                payload = {
                    "policy_version": ASSIGNMENT_POLICY_VERSION,
                    "status": status,
                    "selected": selected or None,
                    "reason": reason,
                    "candidates": candidates,
                    "lease_expires_at": lease_expires_at,
                    "decision_fingerprint": fingerprint,
                }
                self.add_event(
                    "auto_assignment_refused" if status == "refused" else "auto_assignment_assigned",
                    project_id=project_id,
                    task_id=task_id,
                    stage=stage,
                    actor=actor,
                    payload=payload,
                    created_at=now,
                )
        return self.get_assignment(task_id, stage) or {}

    def mark_expired(self, task_id: str, stage: str, *, lease_token: str, actor: str = "system") -> bool:
        now = _now_iso()
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM task_auto_assignments WHERE task_id=? AND stage=? "
                "AND status='assigned' AND claim_token=?",
                (task_id, stage, lease_token),
            ).fetchone()
            if row is None:
                return False
            connection.execute(
                "UPDATE task_auto_assignments SET status='expired', claim_token=NULL, "
                "lease_expires_at=NULL, decision_reason='assignment_lease_expired', updated_at=? "
                "WHERE task_id=? AND stage=? AND status='assigned' AND claim_token=?",
                (now, task_id, stage, lease_token),
            )
            self.add_event(
                "auto_assignment_lease_expired",
                project_id=row["project_id"],
                task_id=task_id,
                stage=stage,
                actor=actor,
                payload={
                    "policy_version": ASSIGNMENT_POLICY_VERSION,
                    "agent_id": row["agent_id"],
                    "agent_instance_id": row["agent_instance_id"],
                    "worker_id": row["worker_id"],
                    "executor": row["executor"],
                },
                created_at=now,
            )
            return True

    def release_stale_assignment(self, task_id: str, stage: str, *, reason: str) -> bool:
        now = _now_iso()
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM task_auto_assignments WHERE task_id=? AND stage=? AND status='assigned'",
                (task_id, stage),
            ).fetchone()
            if row is None:
                return False
            connection.execute(
                "UPDATE task_auto_assignments SET status='released', claim_token=NULL, "
                "lease_expires_at=NULL, decision_reason=?, updated_at=? WHERE task_id=? "
                "AND stage=? AND status='assigned'",
                (reason, now, task_id, stage),
            )
            self.add_event(
                "auto_assignment_released",
                project_id=row["project_id"],
                task_id=task_id,
                stage=stage,
                payload={
                    "policy_version": ASSIGNMENT_POLICY_VERSION,
                    "reason": reason,
                    "agent_id": row["agent_id"],
                    "agent_instance_id": row["agent_instance_id"],
                    "worker_id": row["worker_id"],
                    "executor": row["executor"],
                },
                created_at=now,
            )
            return True

    def mark_claimed(
        self,
        *,
        task_id: str,
        stage: str,
        worker_id: str,
        lease_token: str,
        attempt_id: str,
        lease_expires_at: str,
    ) -> bool:
        now = _now_iso()
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM task_auto_assignments WHERE task_id=? AND stage=? "
                "AND status='assigned' AND worker_id=? AND claim_token=? AND lease_expires_at>?",
                (task_id, stage, worker_id, lease_token, now),
            ).fetchone()
            if row is None:
                return False
            cursor = connection.execute(
                "UPDATE task_auto_assignments SET status='claimed', claim_token=?, "
                "lease_expires_at=?, claimed_at=?, updated_at=? WHERE task_id=? AND stage=? "
                "AND status='assigned' AND worker_id=? AND claim_token=? AND lease_expires_at>?",
                (
                    attempt_id,
                    lease_expires_at,
                    now,
                    now,
                    task_id,
                    stage,
                    worker_id,
                    lease_token,
                    now,
                ),
            )
            if cursor.rowcount == 1:
                self.add_event(
                    "auto_assignment_claimed",
                    project_id=row["project_id"],
                    task_id=task_id,
                    stage=stage,
                    actor=f"worker:{worker_id}",
                    payload={
                        "policy_version": ASSIGNMENT_POLICY_VERSION,
                        "agent_id": row["agent_id"],
                        "agent_instance_id": row["agent_instance_id"],
                        "worker_id": worker_id,
                        "executor": row["executor"],
                        "attempt_id": attempt_id,
                        "lease_expires_at": lease_expires_at,
                    },
                    created_at=now,
                )
            return cursor.rowcount == 1

    def add_event(
        self,
        event_type: str,
        *,
        project_id: str | None = None,
        task_id: str | None = None,
        stage: str | None = None,
        actor: str = "system",
        payload: dict[str, Any] | None = None,
        created_at: str | None = None,
    ) -> str:
        event_id = uuid4().hex
        timestamp = created_at or _now_iso()
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO auto_assignment_events(event_id, created_at, actor, event_type, "
                "project_id, task_id, stage, payload_json) VALUES (?,?,?,?,?,?,?,?)",
                (event_id, timestamp, actor, event_type, project_id, task_id, stage, _json(payload or {})),
            )
        return event_id

    def list_events(
        self, *, project_id: str | None = None, task_id: str | None = None, limit: int = 100,
    ) -> list[dict[str, Any]]:
        predicates = []
        args: list[Any] = []
        if project_id is not None:
            predicates.append("project_id=?")
            args.append(project_id)
        if task_id is not None:
            predicates.append("task_id=?")
            args.append(task_id)
        sql = "SELECT * FROM auto_assignment_events"
        if predicates:
            sql += " WHERE " + " AND ".join(predicates)
        sql += " ORDER BY created_at DESC, event_id DESC LIMIT ?"
        args.append(limit)
        rows = self.database.query_all(sql, tuple(args))
        return [self._decode_event(row) for row in rows]

    @staticmethod
    def _decode_assignment(row) -> dict[str, Any]:
        result = dict(row)
        result["candidates"] = json.loads(result.pop("candidates_json") or "[]")
        return result

    @staticmethod
    def _decode_event(row) -> dict[str, Any]:
        result = dict(row)
        result["payload"] = json.loads(result.pop("payload_json") or "{}")
        return result
