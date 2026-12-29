"""Persistence boundary for agent identities and project-scoped grants."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from shared.cue import cue_capabilities

from .catalog import (
    DEFAULT_WORKSPACE_ID,
    legacy_identity_pair,
    seed_agents,
    seed_instances,
    seed_project_grants,
)
from .models import AgentRecord, AgentInstanceRecord, ProjectAgentGrantRecord


SCHEMA_NAME = "agent_registry"
SCHEMA_VERSION = 1
ATTEMPT_BACKFILL_BATCH_SIZE = 100


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def initialize_schema(connection, *, seed_enabled: bool = True) -> None:
    """Create the versioned additive schema and idempotently seed its baseline."""
    connection.execute(
        "CREATE TABLE IF NOT EXISTS agent_registry_versions ("
        "name TEXT PRIMARY KEY, version INTEGER NOT NULL, applied_at TEXT NOT NULL)"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS agents ("
        "id TEXT PRIMARY KEY, agent_type TEXT NOT NULL CHECK(agent_type IN "
        "('muse','dot','cue','codex','agy','human')), display_name TEXT NOT NULL,"
        "deployment_kind TEXT NOT NULL CHECK(deployment_kind IN ('cloud','local')),"
        "status TEXT NOT NULL CHECK(status IN ('active','paused')),"
        "permissions_json TEXT NOT NULL, capabilities_json TEXT NOT NULL,"
        "max_concurrency INTEGER CHECK(max_concurrency IS NULL OR max_concurrency > 0),"
        "user_id TEXT NOT NULL, workspace_id TEXT NOT NULL, created_by_user_id TEXT,"
        "created_at TEXT NOT NULL, updated_at TEXT NOT NULL)"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS agent_instances ("
        "id TEXT PRIMARY KEY, agent_id TEXT NOT NULL REFERENCES agents(id),"
        "instance_name TEXT NOT NULL, worker_id TEXT NOT NULL, executor TEXT NOT NULL,"
        "deployment_kind TEXT NOT NULL CHECK(deployment_kind IN ('cloud','local')),"
        "status TEXT NOT NULL CHECK(status IN ('active','paused')),"
        "identity_source TEXT NOT NULL CHECK(identity_source='legacy_self_reported'),"
        "max_concurrency INTEGER CHECK(max_concurrency IS NULL OR max_concurrency > 0),"
        "user_id TEXT NOT NULL, workspace_id TEXT NOT NULL, created_by_user_id TEXT,"
        "created_at TEXT NOT NULL, updated_at TEXT NOT NULL,"
        "UNIQUE(worker_id, executor))"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS project_agent_grants ("
        "id TEXT PRIMARY KEY, project_id TEXT NOT NULL,"
        "agent_id TEXT NOT NULL REFERENCES agents(id), permissions_json TEXT NOT NULL,"
        "enabled INTEGER NOT NULL DEFAULT 0, user_id TEXT NOT NULL,"
        "workspace_id TEXT NOT NULL, created_by_user_id TEXT,"
        "created_at TEXT NOT NULL, updated_at TEXT NOT NULL,"
        "UNIQUE(workspace_id, project_id, agent_id))"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS agent_registry_backfill_state ("
        "name TEXT PRIMARY KEY, last_task_number INTEGER NOT NULL DEFAULT 0,"
        "completed INTEGER NOT NULL DEFAULT 0)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_agent_instances_agent "
        "ON agent_instances(agent_id, status)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_agent_instances_worker "
        "ON agent_instances(worker_id, executor)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_project_agent_grants_project "
        "ON project_agent_grants(workspace_id, project_id, agent_id)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_project_agent_grants_agent "
        "ON project_agent_grants(agent_id, workspace_id)"
    )

    timestamp = _now_iso()
    connection.execute(
        "INSERT INTO agent_registry_versions(name, version, applied_at) VALUES (?,?,?) "
        "ON CONFLICT(name) DO NOTHING",
        (SCHEMA_NAME, SCHEMA_VERSION, timestamp),
    )
    if not seed_enabled:
        return

    agents = seed_agents()
    instances = seed_instances()
    grants = seed_project_grants(agents)
    for record in agents:
        connection.execute(
            "INSERT INTO agents(id, agent_type, display_name, deployment_kind, status,"
            " permissions_json, capabilities_json, max_concurrency, user_id, workspace_id,"
            " created_by_user_id, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(id) DO NOTHING",
            (
                record.id,
                record.agent_type.value,
                record.display_name,
                record.deployment_kind.value,
                record.status.value,
                _json(record.permissions),
                _json(record.capabilities),
                record.max_concurrency,
                record.user_id,
                record.workspace_id,
                record.created_by_user_id,
                timestamp,
                timestamp,
            ),
        )
    for record in instances:
        connection.execute(
            "INSERT INTO agent_instances(id, agent_id, instance_name, worker_id, executor,"
            " deployment_kind, status, identity_source, max_concurrency, user_id, workspace_id,"
            " created_by_user_id, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(id) DO NOTHING",
            (
                record.id,
                record.agent_id,
                record.instance_name,
                record.worker_id,
                record.executor,
                record.deployment_kind.value,
                record.status.value,
                record.identity_source.value,
                record.max_concurrency,
                record.user_id,
                record.workspace_id,
                record.created_by_user_id,
                timestamp,
                timestamp,
            ),
        )
    for record in grants:
        connection.execute(
            "INSERT INTO project_agent_grants(id, project_id, agent_id, permissions_json,"
            " enabled, user_id, workspace_id, created_by_user_id, created_at, updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
            (
                record.id,
                record.project_id,
                record.agent_id,
                _json(record.permissions),
                int(record.enabled),
                record.user_id,
                record.workspace_id,
                record.created_by_user_id,
                timestamp,
                timestamp,
            ),
        )

def _legacy_identity_map() -> dict[tuple[str, str], tuple[str, str]]:
    return {(instance.worker_id, instance.executor): (instance.agent_id, instance.id)
            for instance in seed_instances()}


def legacy_attempt_identity_fields(attempt: dict[str, Any]) -> dict[str, Any]:
    worker_id, executor = legacy_identity_pair(attempt)
    mapping = _legacy_identity_map()
    identity = mapping.get((worker_id, executor)) or mapping.get((worker_id, "*"))
    return {
        "agent_id": identity[0] if identity else None,
        "agent_instance_id": identity[1] if identity else None,
        "identity_source": "legacy_self_reported" if identity else None,
        "identity_mapping_status": "mapped" if identity else "unmapped",
    }


def backfill_legacy_attempt_ownership(connection, *, batch_size: int = ATTEMPT_BACKFILL_BATCH_SIZE) -> int:
    """Attach only statically mapped legacy worker/executor pairs in bounded batches."""
    state_name = "attempt_agent_ownership"
    connection.execute(
        "INSERT INTO agent_registry_backfill_state(name, last_task_number, completed)"
        " VALUES (?,0,0) ON CONFLICT(name) DO NOTHING",
        (state_name,),
    )
    state = connection.execute(
        "SELECT last_task_number, completed FROM agent_registry_backfill_state WHERE name=?",
        (state_name,),
    ).fetchone()
    last_number = int(state["last_task_number"])
    if state["completed"]:
        has_new_rows = connection.execute(
            "SELECT 1 FROM tasks WHERE CAST(SUBSTR(id, 3) AS INTEGER) > ? LIMIT 1",
            (last_number,),
        ).fetchone()
        if not has_new_rows:
            return 0

    rows = connection.execute(
        "SELECT id, stage_history_json FROM tasks "
        "WHERE CAST(SUBSTR(id, 3) AS INTEGER) > ? "
        "ORDER BY CAST(SUBSTR(id, 3) AS INTEGER) LIMIT ?",
        (last_number, batch_size),
    ).fetchall()
    if not rows:
        connection.execute(
            "UPDATE agent_registry_backfill_state SET completed=1 WHERE name=?",
            (state_name,),
        )
        return 0

    updated = 0
    cursor_number = last_number
    for row in rows:
        cursor_number = int(row["id"][2:])
        history = json.loads(row["stage_history_json"] or "[]")
        changed = False
        for attempt in history:
            if not isinstance(attempt, dict):
                continue
            fields = legacy_attempt_identity_fields(attempt)
            if fields["agent_id"] is None and (
                attempt.get("agent_id") or attempt.get("agent_instance_id")
            ):
                continue
            if any(
                attempt.get(key) and attempt[key] != value
                for key, value in fields.items()
                if key in {"agent_id", "agent_instance_id"}
            ):
                continue
            if all(key in attempt and attempt[key] == value for key, value in fields.items()):
                continue
            attempt.update(fields)
            changed = True
        if changed:
            connection.execute(
                "UPDATE tasks SET stage_history_json=? WHERE id=?",
                (_json(history), row["id"]),
            )
            updated += 1

    completed = len(rows) < batch_size
    connection.execute(
        "UPDATE agent_registry_backfill_state SET last_task_number=?, completed=? WHERE name=?",
        (cursor_number, int(completed), state_name),
    )
    return updated


class AgentRegistryStore:
    """Small repository API that keeps registry SQL out of task workflow code."""

    def __init__(self, database):
        self.database = database

    def snapshot(self) -> dict[str, list[dict[str, Any]]]:
        with self.database.read_snapshot():
            agent_rows = self.database.query_all("SELECT * FROM agents ORDER BY id")
            instance_rows = self.database.query_all("SELECT * FROM agent_instances ORDER BY id")
            grant_rows = self.database.query_all(
                "SELECT * FROM project_agent_grants ORDER BY project_id, agent_id"
            )
        agents = []
        for row in agent_rows:
            item = dict(row)
            item["permissions"] = json.loads(item.pop("permissions_json"))
            item["capabilities"] = json.loads(item.pop("capabilities_json"))
            agent = AgentRecord.model_validate(item).model_dump(mode="json")
            if agent["agent_type"] == "cue":
                agent["agent_capabilities"] = cue_capabilities()
            agents.append(agent)
        instances = [AgentInstanceRecord.model_validate(dict(row)).model_dump(mode="json")
                     for row in instance_rows]
        grants = []
        for row in grant_rows:
            item = dict(row)
            item["permissions"] = json.loads(item.pop("permissions_json"))
            item["enabled"] = bool(item["enabled"])
            grants.append(ProjectAgentGrantRecord.model_validate(item).model_dump(mode="json"))
        return {"agents": agents, "instances": instances, "grants": grants}

    def backfill_legacy_attempt_ownership(self, *, batch_size: int = ATTEMPT_BACKFILL_BATCH_SIZE) -> int:
        with self.database.transaction() as connection:
            return backfill_legacy_attempt_ownership(connection, batch_size=batch_size)

    def start_attempt_backfill(self) -> None:
        """Initialize the cursor once and resume any interrupted backfill."""
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO agent_registry_backfill_state(name, last_task_number, completed) "
                "VALUES ('attempt_agent_ownership',0,0) ON CONFLICT(name) DO NOTHING"
            )

    def reset_attempt_backfill(self) -> None:
        """Explicitly request a full rescan of historical task attempts."""
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO agent_registry_backfill_state(name, last_task_number, completed) "
                "VALUES ('attempt_agent_ownership',0,0) ON CONFLICT(name) DO UPDATE "
                "SET last_task_number=0, completed=0"
            )

    def attempt_backfill_complete(self) -> bool:
        row = self.database.query_one(
            "SELECT completed FROM agent_registry_backfill_state "
            "WHERE name='attempt_agent_ownership'"
        )
        return bool(row and row["completed"])

    def attempt_audit_fields(
        self,
        *,
        worker_id: str,
        executor: str,
        project_id: str | None,
        required_permissions: list[str],
        session_permissions_max: list[str],
        required_capabilities: list[str],
        actor: str | None = None,
    ) -> dict[str, Any]:
        worker_id, executor = legacy_identity_pair({
            "worker_id": worker_id, "executor": executor, "actor": actor,
        })
        with self.database.read_snapshot():
            instance = self._resolve_instance(worker_id, executor)
            agent = self._get_agent(instance["agent_id"]) if instance else None
            grant = self._get_grant(project_id, instance["agent_id"]) if instance and project_id else None
        agent_permissions = set(agent["permissions"] if agent else [])
        project_permissions = set(grant["permissions"] if grant else [])
        effective = sorted(
            agent_permissions & project_permissions & set(session_permissions_max)
        )
        return {
            "agent_id": agent["id"] if agent else None,
            "agent_instance_id": instance["id"] if instance else None,
            "identity_source": instance["identity_source"] if instance else None,
            "identity_mapping_status": "mapped" if instance else "unmapped",
            "project_agent_grant_id": grant["id"] if grant else None,
            "agent_permissions_snapshot": sorted(agent_permissions),
            "project_permissions_snapshot": sorted(project_permissions),
            "effective_session_permissions": effective,
            "required_permissions": sorted(set(required_permissions)),
            "session_permissions_max": sorted(set(session_permissions_max)),
            "required_capabilities": sorted(set(required_capabilities)),
            "agent_capabilities_snapshot": sorted(agent["capabilities"] if agent else []),
        }

    @staticmethod
    def attempt_identity_fields(attempt: dict[str, Any]) -> dict[str, Any]:
        """Resolve a legacy attempt using the registry's fixed seed mapping."""
        return legacy_attempt_identity_fields(attempt)

    def _resolve_instance(self, worker_id: str, executor: str) -> dict[str, Any] | None:
        row = self.database.query_one(
            "SELECT * FROM agent_instances WHERE worker_id=? AND executor=?",
            (worker_id, executor),
        )
        if row is None:
            row = self.database.query_one(
                "SELECT * FROM agent_instances WHERE worker_id=? AND executor='*'",
                (worker_id,),
            )
        return row

    def _get_agent(self, agent_id: str) -> dict[str, Any] | None:
        row = self.database.query_one("SELECT * FROM agents WHERE id=?", (agent_id,))
        if row is None:
            return None
        item = dict(row)
        item["permissions"] = json.loads(item.pop("permissions_json"))
        item["capabilities"] = json.loads(item.pop("capabilities_json"))
        return item

    def _get_grant(self, project_id: str | None, agent_id: str) -> dict[str, Any] | None:
        if project_id is None:
            return None
        row = self.database.query_one(
            "SELECT * FROM project_agent_grants "
            "WHERE project_id=? AND agent_id=? AND enabled=1 "
            "AND workspace_id=?",
            (project_id, agent_id, DEFAULT_WORKSPACE_ID),
        )
        if row is None:
            return None
        item = dict(row)
        item["permissions"] = json.loads(item.pop("permissions_json"))
        item["enabled"] = bool(item["enabled"])
        return item
