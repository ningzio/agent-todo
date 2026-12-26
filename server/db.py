"""SQLite (WAL) persistence layer. Tasks are exposed as plain dicts with JSON
columns decoded (``depends_on_json`` -> ``depends_on`` etc.)."""

from __future__ import annotations

import json
import hashlib
import logging
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator
from uuid import uuid4

from shared.models import PRIORITY_RANK, TaskStatus
from shared.spaces import SPACES, is_space_id
from shared.workflows import effective_capabilities, legacy_plan

JSON_FIELDS = (
    "depends_on",
    "context_refs",
    "required_capabilities",
    "session_refs",
    "artifacts",
    "plan",
    "stage_routes",
    "stage_history",
)


def _space_task_filter(space_id: str | None, row_alias: str = "event") -> tuple[str, str, list[str]]:
    if space_id is None:
        return "", "", []
    if not is_space_id(space_id):
        raise ValueError(f"unknown space id: {space_id}")
    join = f" JOIN tasks AS scoped_task ON scoped_task.id={row_alias}.task_id"
    if space_id == "inbox":
        known_repos = [space["source"] for space in SPACES if space["id"] != "inbox"]
        placeholders = ", ".join("?" for _ in known_repos)
        return join, f"(scoped_task.repo IS NULL OR scoped_task.repo NOT IN ({placeholders}))", known_repos
    source = next(space["source"] for space in SPACES if space["id"] == space_id)
    return join, "scoped_task.repo=?", [source]

TASK_COLUMNS: dict[str, str] = {
    "id": "TEXT PRIMARY KEY",
    "parent_id": "TEXT",
    "source_task_id": "TEXT",
    "depth": "INTEGER NOT NULL DEFAULT 0",
    "depends_on_json": "TEXT NOT NULL DEFAULT '[]'",
    "title": "TEXT NOT NULL",
    "description": "TEXT NOT NULL DEFAULT ''",
    "acceptance_criteria": "TEXT NOT NULL DEFAULT ''",
    "repo": "TEXT",
    "base_branch": "TEXT",
    "integration_branch": "TEXT",
    "pr_number": "INTEGER",
    "pr_url": "TEXT",
    "pr_state": "TEXT NOT NULL DEFAULT 'none' CHECK(pr_state IN ('none','pending','open','merged','closed','not_required'))",
    "pr_base": "TEXT",
    "merge_job_id": "INTEGER",
    "merge_status": "TEXT NOT NULL DEFAULT 'none'",
    "merge_commit_sha": "TEXT",
    "context_refs_json": "TEXT NOT NULL DEFAULT '[]'",
    "workflow_type": "TEXT NOT NULL",
    "include_review": "INTEGER NOT NULL DEFAULT 0",
    "plan_json": "TEXT NOT NULL DEFAULT '{}'",
    "stage_routes_json": "TEXT NOT NULL DEFAULT '{}'",
    "stage_history_json": "TEXT NOT NULL DEFAULT '[]'",
    "current_stage": "TEXT NOT NULL",
    "stage_executor": "TEXT NOT NULL",
    "required_capabilities_json": "TEXT NOT NULL DEFAULT '[]'",
    "preferred_worker_id": "TEXT",
    "model": "TEXT",
    "effort": "TEXT",
    "permission_mode": "TEXT NOT NULL DEFAULT 'workspace-write'",
    "priority": "TEXT NOT NULL DEFAULT 'P1'",
    "allow_subtasks": "INTEGER NOT NULL DEFAULT 0",
    "status": "TEXT NOT NULL",
    "status_revision": "INTEGER NOT NULL DEFAULT 0",
    "locked_by_worker_id": "TEXT",
    "lease_expires_at": "TEXT",
    "session_refs_json": "TEXT NOT NULL DEFAULT '{}'",
    "result_summary": "TEXT",
    "review_entry_id": "TEXT",
    "artifacts_json": "TEXT NOT NULL DEFAULT '{}'",
    "blocking_question": "TEXT",
    "needs_human": "INTEGER NOT NULL DEFAULT 0",
    "notify_policy": "TEXT NOT NULL DEFAULT 'immediate'",
    "email_thread_id": "TEXT",
    "last_notified_at": "TEXT",
    "notify_count_window": "INTEGER NOT NULL DEFAULT 0",
    "notify_window_start": "TEXT",
    "retry_count": "INTEGER NOT NULL DEFAULT 0",
    "max_retries": "INTEGER NOT NULL DEFAULT 2",
    "review_round": "INTEGER NOT NULL DEFAULT 0",
    "max_review_rounds": "INTEGER NOT NULL DEFAULT 2",
    "timeout_sec": "INTEGER NOT NULL DEFAULT 3600",
    "max_turns": "INTEGER NOT NULL DEFAULT 40",
    "created_by": "TEXT",
    "created_at": "TEXT NOT NULL",
    "updated_at": "TEXT NOT NULL",
    "started_at": "TEXT",
    "finished_at": "TEXT",
    "last_progress_at": "TEXT",
    "last_progress_message": "TEXT",
    "agent_seen_at": "TEXT",
    "last_agent_activity_at": "TEXT",
}


def now_dt() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def now_iso() -> str:
    return iso(now_dt())


def _decode_task(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    d = dict(row)
    for f in JSON_FIELDS:
        d[f] = json.loads(d.pop(f + "_json") or ("{}" if f in ("session_refs", "artifacts", "plan", "stage_routes") else "[]"))
    d["allow_subtasks"] = bool(d["allow_subtasks"])
    d["include_review"] = bool(d["include_review"])
    d["needs_human"] = bool(d["needs_human"])
    return d


def _encode_fields(fields: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in fields.items():
        if k in JSON_FIELDS:
            out[k + "_json"] = json.dumps(v, ensure_ascii=False)
        elif isinstance(v, bool):
            out[k] = int(v)
        else:
            out[k] = v
    return out


class Database:
    def __init__(self, path: str, *, on_events_committed: Callable[[tuple[int, ...]], None] | None = None,
                 agent_registry_enabled: bool = True):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._conn = sqlite3.connect(
            path, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._depth = 0
        self._event_ids: list[int] = []
        self._on_events_committed = on_events_committed
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema(agent_registry_enabled=agent_registry_enabled)
        from .agent_registry.assignment import AutoAssignmentStore
        from .agent_registry.store import AgentRegistryStore

        self.agent_registry = AgentRegistryStore(self)
        self.auto_assignment = AutoAssignmentStore(self)

    # ------------------------------------------------------------ plumbing

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Re-entrant transaction; publish IDs only after the outer commit and lock release.

        Savepoints let a caught inner failure roll back its own writes and IDs.
        SQLite may roll back the entire transaction on errors such as SQLITE_FULL;
        preserve that error and require a fresh outer transaction before retrying.
        Notification failures must never turn a committed write into an API error.
        """
        committed: tuple[int, ...] = ()
        with self._lock:
            outer = self._depth == 0
            savepoint = f"nested_{self._depth}"
            first_event = len(self._event_ids)
            if outer:
                self._conn.execute("BEGIN IMMEDIATE")
            else:
                if not self._conn.in_transaction:
                    raise sqlite3.OperationalError("transaction was rolled back; retry the entire operation")
                self._conn.execute(f"SAVEPOINT {savepoint}")
            self._depth += 1
            try:
                yield self._conn
                if not self._conn.in_transaction:
                    raise sqlite3.OperationalError("transaction was rolled back; retry the entire operation")
                if outer:
                    self._conn.execute("COMMIT")
                    committed = tuple(self._event_ids)
                else:
                    self._conn.execute(f"RELEASE SAVEPOINT {savepoint}")
            except BaseException:
                # An automatic rollback also deletes every savepoint. Trying
                # to use one would hide the original storage/constraint error.
                if self._conn.in_transaction:
                    if outer:
                        self._conn.execute("ROLLBACK")
                    else:
                        self._conn.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                        self._conn.execute(f"RELEASE SAVEPOINT {savepoint}")
                del self._event_ids[first_event:]
                raise
            finally:
                self._depth -= 1
                if outer:
                    self._event_ids.clear()
        if committed and self._on_events_committed:
            try:
                self._on_events_committed(committed)
            except Exception:
                logging.getLogger(__name__).exception("event commit notification failed")

    @contextmanager
    def read_snapshot(self) -> Iterator[None]:
        """Keep related domain reads on one consistent, deferred transaction."""
        with self._lock:
            outer = self._depth == 0
            if outer:
                self._conn.execute("BEGIN")
                self._depth = 1
            try:
                yield
            finally:
                if outer:
                    try:
                        if self._conn.in_transaction:
                            self._conn.execute("ROLLBACK")
                    finally:
                        self._depth = 0
                        self._event_ids.clear()

    def query_all(self, sql: str, args=()) -> list[dict[str, Any]]:
        """Return plain rows through the public, lock-aware read boundary."""
        with self._lock:
            return [dict(row) for row in self._conn.execute(sql, args).fetchall()]

    def query_one(self, sql: str, args=()) -> dict[str, Any] | None:
        """Return one plain row through the public, lock-aware read boundary."""
        with self._lock:
            row = self._conn.execute(sql, args).fetchone()
        return dict(row) if row else None

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self, *, agent_registry_enabled: bool = True) -> None:
        from .agent_registry.store import initialize_schema

        cols = ",\n    ".join(f"{n} {t}" for n, t in TASK_COLUMNS.items())
        with self.transaction() as c:
            c.execute(
                "CREATE TABLE IF NOT EXISTS sequences "
                "(name TEXT PRIMARY KEY, value INTEGER NOT NULL)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS workers ("
                "id TEXT PRIMARY KEY, name TEXT, capabilities_json TEXT NOT NULL DEFAULT '[]',"
                "max_concurrency INTEGER NOT NULL DEFAULT 1,"
                "running_count INTEGER NOT NULL DEFAULT 0,"
                "executor_concurrency_json TEXT NOT NULL DEFAULT '{}',"
                "running_by_executor_json TEXT NOT NULL DEFAULT '{}',"
                "status TEXT NOT NULL DEFAULT 'online',"
                "last_heartbeat_at TEXT, metadata_json TEXT NOT NULL DEFAULT '{}',"
                "version_json TEXT, draining INTEGER NOT NULL DEFAULT 0,"
                "drain_started_at TEXT, drain_timed_out INTEGER NOT NULL DEFAULT 0)"
            )
            worker_cols = {row["name"] for row in c.execute("PRAGMA table_info(workers)")}
            if "version_json" not in worker_cols:
                c.execute("ALTER TABLE workers ADD COLUMN version_json TEXT")
            for col in ("executor_concurrency_json", "running_by_executor_json"):
                if col not in worker_cols:
                    c.execute(f"ALTER TABLE workers ADD COLUMN {col} TEXT NOT NULL DEFAULT '{{}}'")
            for col, definition in {
                "node_kind": "TEXT NOT NULL DEFAULT 'pull_worker'",
                "liveness_until": "TEXT",
                "capability_profile": "TEXT",
                "last_seen_at": "TEXT",
                "connection_method": "TEXT",
                "draining": "INTEGER NOT NULL DEFAULT 0",
                "drain_started_at": "TEXT",
                "drain_timed_out": "INTEGER NOT NULL DEFAULT 0",
            }.items():
                if col not in worker_cols:
                    c.execute(f"ALTER TABLE workers ADD COLUMN {col} {definition}")
            initialize_schema(c, seed_enabled=agent_registry_enabled)
            c.execute(f"CREATE TABLE IF NOT EXISTS tasks (\n    {cols}\n)")
            existing_cols = {
                row["name"]
                for row in c.execute("PRAGMA table_info(tasks)").fetchall()
            }
            for col_name, col_type in TASK_COLUMNS.items():
                if col_name not in existing_cols:
                    c.execute(f"ALTER TABLE tasks ADD COLUMN {col_name} {col_type}")
            from .requirement_graph_schema import initialize_requirement_graph_schema

            initialize_requirement_graph_schema(c)
            from .agent_registry.assignment import initialize_schema as initialize_auto_assignment_schema

            initialize_auto_assignment_schema(c)
            # Freeze pre-upgrade tasks against the packaged compatibility presets.
            for row in c.execute("SELECT * FROM tasks WHERE plan_json='{}'").fetchall():
                task = _decode_task(row)
                c.execute("UPDATE tasks SET plan_json=? WHERE id=?",
                          (json.dumps(legacy_plan(task), ensure_ascii=False), task["id"]))
            c.execute("CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_tasks_parent ON tasks(parent_id)")
            c.execute(
                "CREATE TABLE IF NOT EXISTS merge_jobs ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL REFERENCES tasks(id),"
                "repo TEXT NOT NULL, source_branch TEXT NOT NULL, target_branch TEXT NOT NULL,"
                "source_sha TEXT, target_sha TEXT, review_entry_id TEXT,"
                "status TEXT NOT NULL CHECK(status IN "
                "('pending','prechecking','queued','running','succeeded','failed','conflict','superseded')),"
                "precheck_json TEXT NOT NULL DEFAULT '{}', merge_commit_sha TEXT, error TEXT,"
                "worker_id TEXT, claim_token TEXT, lease_expires_at TEXT, retry_of_id INTEGER,"
                "created_at TEXT NOT NULL, updated_at TEXT NOT NULL, finished_at TEXT)"
            )
            c.execute("CREATE INDEX IF NOT EXISTS idx_merge_jobs_task ON merge_jobs(task_id, id)")
            c.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_merge_single_running ON merge_jobs(status) "
                "WHERE status='running'"
            )
            c.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_merge_task_active ON merge_jobs(task_id) "
                "WHERE status IN ('pending','prechecking','queued','running')"
            )
            from .dot.store import init_schema
            init_schema(c)
            from .dot.oauth_store import init_schema as init_dot_oauth_schema
            init_dot_oauth_schema(c)
            c.execute(
                "CREATE TABLE IF NOT EXISTS task_events ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,"
                "actor TEXT, event_type TEXT NOT NULL, content TEXT,"
                "payload_json TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL)"
            )
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_task ON task_events(task_id)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS delegated_acceptance_actions ("
                "action_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id),"
                "authorization_source_id TEXT NOT NULL, decision TEXT NOT NULL "
                "CHECK(decision IN ('accept','reject')), expected_context_digest TEXT NOT NULL,"
                "reject_target TEXT, consumed_at TEXT NOT NULL)"
            )
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_delegated_acceptance_task "
                "ON delegated_acceptance_actions(task_id, consumed_at)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS graph_recovery_authorizations ("
                "authorization_id TEXT PRIMARY KEY, task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),"
                "consumed_at TEXT NOT NULL)"
            )
            # A prior failed-writer recovery may already occupy the unique
            # task slot in graph_recovery_authorizations. Keep its ledger intact.
            c.execute(
                "CREATE TABLE IF NOT EXISTS graph_rework_authorizations ("
                "authorization_id TEXT PRIMARY KEY, task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),"
                "consumed_at TEXT NOT NULL)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS graph_rework_authorization_uses ("
                "authorization_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id),"
                "consumed_at TEXT NOT NULL)"
            )
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_graph_rework_authorization_uses_task "
                "ON graph_rework_authorization_uses(task_id, consumed_at)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS task_attachments ("
                "id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id),"
                "name TEXT NOT NULL, media_type TEXT NOT NULL, size_bytes INTEGER NOT NULL,"
                "sha256 TEXT NOT NULL, created_at TEXT NOT NULL)"
            )
            c.execute("CREATE INDEX IF NOT EXISTS idx_attachments_task ON task_attachments(task_id)")
            c.execute(
                "CREATE TABLE IF NOT EXISTS artifact_cleanup_reservations ("
                "task_id TEXT PRIMARY KEY REFERENCES tasks(id), reservation_id TEXT UNIQUE NOT NULL,"
                "worker_id TEXT NOT NULL, created_at TEXT NOT NULL)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS worker_workspaces ("
                "task_id TEXT NOT NULL REFERENCES tasks(id), worker_id TEXT NOT NULL,"
                "status TEXT NOT NULL DEFAULT 'active', attempts INTEGER NOT NULL DEFAULT 0,"
                "next_retry_at TEXT, last_error TEXT, preserved_refs_json TEXT NOT NULL DEFAULT '[]',"
                "updated_at TEXT NOT NULL, PRIMARY KEY(task_id, worker_id))"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS notifications_outbox ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,"
                "trigger_event TEXT NOT NULL, recipient TEXT NOT NULL,"
                "subject TEXT NOT NULL, body TEXT NOT NULL,"
                "message_id TEXT, in_reply_to TEXT,"
                "status TEXT NOT NULL DEFAULT 'pending',"
                "dedup_key TEXT UNIQUE, provider TEXT, provider_msg_id TEXT,"
                "scheduled_for TEXT NOT NULL, sent_at TEXT, error TEXT,"
                "state_bound_status TEXT, state_revision INTEGER, superseded_reason TEXT,"
                "created_at TEXT NOT NULL)"
            )
            outbox_cols = {row["name"] for row in c.execute("PRAGMA table_info(notifications_outbox)")}
            for col in ("claim_token", "claim_expires_at"):
                if col not in outbox_cols:
                    c.execute(f"ALTER TABLE notifications_outbox ADD COLUMN {col} TEXT")
            if "cooldown_exempt" not in outbox_cols:
                c.execute(
                    "ALTER TABLE notifications_outbox ADD COLUMN cooldown_exempt INTEGER NOT NULL DEFAULT 0"
                )
                # Before retry scheduling existed, a pending row scheduled after
                # creation was a delayed digest. Preserve its guard exemption.
                c.execute(
                    "UPDATE notifications_outbox SET cooldown_exempt=1 "
                    "WHERE status='pending' AND scheduled_for > created_at"
                )
            for name, definition in {
                "state_bound_status": "TEXT",
                "state_revision": "INTEGER",
                "superseded_reason": "TEXT",
            }.items():
                if name not in outbox_cols:
                    c.execute(f"ALTER TABLE notifications_outbox ADD COLUMN {name} {definition}")
            # Tag legacy state reminders so pending work from before this
            # migration is checked before delivery. Aggregate parent notices
            # are explicitly not tied to the parent's current status.
            c.execute(
                "UPDATE notifications_outbox SET state_bound_status=CASE "
                "WHEN trigger_event IN ('blocked','failed') THEN trigger_event "
                "WHEN trigger_event!='children_settled' AND (subject LIKE '%[IN_REVIEW]%' "
                "OR subject LIKE '%[HUMAN_GATE]%' OR subject LIKE '%[DESIGN_REVIEW]%') "
                "THEN 'in_review' END, "
                "state_revision=(SELECT status_revision FROM tasks WHERE tasks.id=notifications_outbox.task_id) "
                "WHERE status='pending' AND state_bound_status IS NULL "
                "AND (trigger_event IN ('blocked','failed') OR trigger_event!='children_settled' "
                "AND (subject LIKE '%[IN_REVIEW]%' OR subject LIKE '%[HUMAN_GATE]%' "
                "OR subject LIKE '%[DESIGN_REVIEW]%'))"
            )
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_notification_outbox_status_id "
                "ON notifications_outbox(status,id)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS resend_key_health ("
                "key_fingerprint TEXT PRIMARY KEY, status TEXT NOT NULL,"
                "cooldown_until TEXT, last_error_type TEXT, updated_at TEXT NOT NULL)"
            )
        self._migrate_pr_state_check()
        self._migrate_merge_status_check()

    def _migrate_merge_status_check(self) -> None:
        """Extend the legacy CHECK while retaining queue rows and unique indexes."""
        with self.transaction() as c:
            schema = c.execute("SELECT sql FROM sqlite_master WHERE name='merge_jobs' AND type='table'").fetchone()["sql"]
            if "'superseded'" in schema:
                return
            indexes = [row["sql"] for row in c.execute(
                "SELECT sql FROM sqlite_master WHERE tbl_name='merge_jobs' AND type='index' AND sql IS NOT NULL"
            )]
            definition = schema[schema.index("("):].replace("'conflict'", "'conflict','superseded'")
            columns = ", ".join(row["name"] for row in c.execute("PRAGMA table_info(merge_jobs)"))
            c.execute("CREATE TABLE merge_jobs_status_migration " + definition)
            c.execute(f"INSERT INTO merge_jobs_status_migration ({columns}) SELECT {columns} FROM merge_jobs")
            c.execute("DROP TABLE merge_jobs")
            c.execute("ALTER TABLE merge_jobs_status_migration RENAME TO merge_jobs")
            for statement in indexes:
                c.execute(statement)
            if c.execute("PRAGMA foreign_key_check").fetchall():
                raise sqlite3.IntegrityError("merge status migration left foreign-key violations")

    def _migrate_pr_state_check(self) -> None:
        """Rebuild legacy tasks tables so the PR exemption is a valid stored state."""
        row = self._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='tasks'"
        ).fetchone()
        schema_sql = row["sql"] if row else ""
        if "CHECK(pr_state" not in schema_sql or "not_required" in schema_sql:
            return

        # SQLite cannot alter a CHECK constraint. Rebuild only the tasks table,
        # preserving every column and leaving child-table foreign keys intact.
        self._conn.execute("PRAGMA foreign_keys=OFF")
        try:
            names = ", ".join(TASK_COLUMNS)
            definitions = ",\n    ".join(
                f"{name} {definition}" for name, definition in TASK_COLUMNS.items()
            )
            with self.transaction() as c:
                c.execute(f"CREATE TABLE tasks_pr_state_migration (\n    {definitions}\n)")
                c.execute(f"INSERT INTO tasks_pr_state_migration ({names}) SELECT {names} FROM tasks")
                c.execute("DROP TABLE tasks")
                c.execute("ALTER TABLE tasks_pr_state_migration RENAME TO tasks")
                c.execute("CREATE INDEX idx_tasks_status ON tasks(status)")
                c.execute("CREATE INDEX idx_tasks_parent ON tasks(parent_id)")
                if c.execute("PRAGMA foreign_key_check").fetchall():
                    raise sqlite3.IntegrityError("task PR-state migration left foreign-key violations")
        finally:
            self._conn.execute("PRAGMA foreign_keys=ON")

    # --------------------------------------------------------------- tasks

    def next_task_id(self) -> str:
        with self.transaction() as c:
            row = c.execute(
                "SELECT value FROM sequences WHERE name='task'"
            ).fetchone()
            value = (row["value"] if row else 0) + 1
            c.execute(
                "INSERT INTO sequences(name, value) VALUES('task', ?) "
                "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
                (value,),
            )
        return f"T-{value}"

    def insert_task(self, fields: dict[str, Any]) -> dict[str, Any]:
        enc = _encode_fields(fields)
        names = ", ".join(enc)
        marks = ", ".join("?" for _ in enc)
        with self.transaction() as c:
            c.execute(
                f"INSERT INTO tasks ({names}) VALUES ({marks})", tuple(enc.values())
            )
        return self.get_task(fields["id"])  # type: ignore[return-value]

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE id=?", (task_id,)
            ).fetchone()
        return _decode_task(row)

    def update_task(self, task_id: str, **fields: Any) -> dict[str, Any]:
        fields["updated_at"] = now_iso()
        with self.transaction() as c:
            if "status" in fields:
                current = c.execute(
                    "SELECT status,status_revision FROM tasks WHERE id=?", (task_id,)
                ).fetchone()
                if current and current["status"] != fields["status"]:
                    fields["status_revision"] = current["status_revision"] + 1
            enc = _encode_fields(fields)
            sets = ", ".join(f"{k}=?" for k in enc)
            c.execute(
                f"UPDATE tasks SET {sets} WHERE id=?", (*enc.values(), task_id)
            )
        return self.get_task(task_id)  # type: ignore[return-value]

    @staticmethod
    def _task_filters(
        status: str | None = None,
        parent_id: str | None = None,
        repo: str | None = None,
        *, repo_is_null: bool = False, parent_is_null: bool = False,
    ) -> tuple[str, list[Any]]:
        if repo and repo_is_null:
            raise ValueError("repo and repo_is_null cannot be combined")
        if parent_id and parent_is_null:
            raise ValueError("parent_id and parent_is_null cannot be combined")
        sql = " FROM tasks WHERE 1=1"
        args: list[Any] = []
        if status:
            sql += " AND status=?"
            args.append(status)
        if parent_id:
            sql += " AND parent_id=?"
            args.append(parent_id)
        if repo:
            sql += " AND repo=?"
            args.append(repo)
        if repo_is_null:
            sql += " AND (repo IS NULL OR repo='')"
        if parent_is_null:
            sql += " AND (parent_id IS NULL OR parent_id='')"
        return sql, args

    def list_tasks(
        self,
        status: str | None = None,
        parent_id: str | None = None,
        repo: str | None = None,
        limit: int = 100,
        offset: int = 0,
        *, repo_is_null: bool = False, parent_is_null: bool = False,
    ) -> list[dict[str, Any]]:
        where, args = self._task_filters(status, parent_id, repo,
                                        repo_is_null=repo_is_null, parent_is_null=parent_is_null)
        sql = "SELECT *" + where + " ORDER BY CAST(SUBSTR(id, 3) AS INTEGER) DESC LIMIT ? OFFSET ?"
        args.extend([limit, offset])
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        return [_decode_task(r) for r in rows]  # type: ignore[misc]

    def task_page(
        self, status: str | None = None, parent_id: str | None = None,
        repo: str | None = None, limit: int = 30, offset: int = 0,
        *, repo_is_null: bool = False, parent_is_null: bool = False,
    ) -> dict[str, Any]:
        where, args = self._task_filters(status, parent_id, repo,
                                        repo_is_null=repo_is_null, parent_is_null=parent_is_null)
        with self.read_snapshot():
            total = self._conn.execute("SELECT COUNT(*)" + where, args).fetchone()[0]
            tasks = self.list_tasks(status, parent_id, repo, limit, offset,
                                    repo_is_null=repo_is_null, parent_is_null=parent_is_null)
        has_more = offset + len(tasks) < total
        return {"tasks": tasks, "total": total, "offset": offset, "limit": limit,
                "has_more": has_more, "next_offset": offset + limit if has_more else None}

    def search_tasks(
        self,
        keyword: str | None = None,
        status: str | None = None,
        limit: int = 20,
        offset: int = 0,
        *, allowed_repos: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Compact title-substring search; %, _ and backslash are literal text."""
        sql = (
            "SELECT id, title, status, workflow_type, current_stage AS stage, repo, updated_at, "
            "pr_number, pr_url, pr_state, pr_base, merge_job_id, merge_status, merge_commit_sha "
            "FROM tasks WHERE 1=1"
        )
        args: list[Any] = []
        if allowed_repos is not None:
            if not allowed_repos:
                return []
            marks = ",".join("?" for _ in allowed_repos)
            sql += f" AND COALESCE(repo, '_none') IN ({marks})"
            args.extend(allowed_repos)
        if keyword:
            escaped = keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            sql += " AND title LIKE ? ESCAPE '\\'"
            args.append(f"%{escaped}%")
        if status:
            sql += " AND status=?"
            args.append(status)
        sql += " ORDER BY CAST(SUBSTR(id, 3) AS INTEGER) DESC LIMIT ? OFFSET ?"
        args.extend((limit, offset))
        with self._lock:
            return [dict(r) for r in self._conn.execute(sql, args).fetchall()]

    def children_of(self, parent_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE parent_id=? "
                "ORDER BY CAST(SUBSTR(id, 3) AS INTEGER)",
                (parent_id,),
            ).fetchall()
        return [_decode_task(r) for r in rows]  # type: ignore[misc]

    def proposals_from(self, source_task_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE source_task_id=? AND status='draft' "
                "ORDER BY CAST(SUBSTR(id, 3) AS INTEGER)",
                (source_task_id,),
            ).fetchall()
        return [_decode_task(r) for r in rows]  # type: ignore[misc]

    # ----------------------------------------------------------- artifacts

    @staticmethod
    def _decode_merge_job(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        job = dict(row)
        job["precheck"] = json.loads(job.pop("precheck_json"))
        return job

    def get_merge_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            return self._decode_merge_job(self._conn.execute(
                "SELECT * FROM merge_jobs WHERE id=?", (job_id,),
            ).fetchone())

    def list_merge_jobs(self, task_id: str | None = None, status: str | None = None,
                        limit: int = 100) -> list[dict[str, Any]]:
        sql, args = "SELECT * FROM merge_jobs WHERE 1=1", []
        if task_id:
            sql += " AND task_id=?"
            args.append(task_id)
        if status:
            sql += " AND status=?"
            args.append(status)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        with self._lock:
            return [self._decode_merge_job(r) for r in self._conn.execute(sql, args).fetchall()]

    def update_merge_job(self, job_id: int, **fields: Any) -> dict[str, Any]:
        if "precheck" in fields:
            fields["precheck_json"] = json.dumps(fields.pop("precheck"), ensure_ascii=False)
        fields["updated_at"] = now_iso()
        with self.transaction() as c:
            c.execute(f"UPDATE merge_jobs SET {', '.join(f'{k}=?' for k in fields)} WHERE id=?",
                      (*fields.values(), job_id))
        return self.get_merge_job(job_id)

    def insert_attachment(self, fields: dict[str, Any]) -> None:
        with self.transaction() as c:
            c.execute(
                "INSERT INTO task_attachments(id, task_id, name, media_type, size_bytes, sha256, created_at) "
                "VALUES (:id, :task_id, :name, :media_type, :size_bytes, :sha256, :created_at)", fields,
            )

    def list_attachments(self, task_id: str) -> list[dict[str, Any]]:
        with self._lock:
            records = [dict(r) for r in self._conn.execute(
                "SELECT attachment.*,artifact.node_id,artifact.attempt_id,node.node_key "
                "FROM task_attachments AS attachment "
                "LEFT JOIN artifacts AS artifact ON artifact.artifact_id=attachment.id "
                "LEFT JOIN nodes AS node ON node.node_id=artifact.node_id "
                "WHERE attachment.task_id=? ORDER BY attachment.created_at,attachment.id",
                (task_id,),
            ).fetchall()]
            for record in records:
                if record.get("node_id") is None and record.get("attempt_id") is None:
                    record.pop("node_id", None)
                    record.pop("attempt_id", None)
                    record.pop("node_key", None)
            return records

    def get_attachment(self, task_id: str, attachment_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM task_attachments WHERE task_id=? AND id=?", (task_id, attachment_id)
            ).fetchone()
        return dict(row) if row else None

    def delete_attachments(self, task_id: str) -> None:
        with self.transaction() as c:
            c.execute("DELETE FROM task_attachments WHERE task_id=?", (task_id,))

    def expired_artifact_tasks(self, cutoff: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE status IN ('done','failed','cancelled') "
                "AND finished_at IS NOT NULL AND julianday(finished_at) < julianday(?) ORDER BY id", (cutoff,)
            ).fetchall()
        return [_decode_task(r) for r in rows]  # type: ignore[misc]

    def terminal_tasks(self) -> list[dict[str, Any]]:
        """Return terminal task history for owner-side cleanup discovery."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE status IN ('done','failed','cancelled') "
                "AND finished_at IS NOT NULL ORDER BY CAST(SUBSTR(id, 3) AS INTEGER)"
            ).fetchall()
        return [_decode_task(r) for r in rows]  # type: ignore[misc]

    def cleanup_reservation(self, task_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM artifact_cleanup_reservations WHERE task_id=?", (task_id,)
            ).fetchone()
        return dict(row) if row else None

    def worker_workspaces(self, task_id: str | None = None, worker_id: str | None = None) -> list[dict[str, Any]]:
        where, args = [], []
        for key, value in (("task_id", task_id), ("worker_id", worker_id)):
            if value is not None:
                where.append(f"{key}=?")
                args.append(value)
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM worker_workspaces" + (" WHERE " + " AND ".join(where) if where else ""), args,
            ).fetchall()
        return [{**dict(row), "preserved_refs": json.loads(row["preserved_refs_json"])} for row in rows]

    # -------------------------------------------------------------- events

    def add_event(
        self,
        task_id: str,
        actor: str,
        event_type: str,
        content: str = "",
        payload: dict[str, Any] | None = None,
        created_at: str | None = None,
    ) -> int:
        with self.transaction() as c:
            cursor = c.execute(
                "INSERT INTO task_events(task_id, actor, event_type, content, "
                "payload_json, created_at) VALUES (?,?,?,?,?,?)",
                (
                    task_id,
                    actor,
                    str(event_type),
                    content,
                    json.dumps(payload or {}, ensure_ascii=False),
                    created_at or now_iso(),
                ),
            )
            event_id = int(cursor.lastrowid)
            self._event_ids.append(event_id)
        return event_id

    def event_head(self, space_id: str | None = None) -> int:
        join, scope, arguments = _space_task_filter(space_id)
        join = join.replace(" JOIN tasks AS ", " LEFT JOIN tasks AS ")
        where = f" WHERE (({scope}) OR event.task_id='_system')" if scope else ""
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(event.id), 0) FROM task_events AS event" + join + where,
                arguments,
            ).fetchone()
        return int(row[0])

    def global_event_page(
        self, after_id: int, limit: int = 100, space_id: str | None = None
    ) -> dict[str, Any]:
        """Scan committed event IDs, optionally limited to one fixed space.

        Content and actor are deliberately never read into the public event path.
        The caller applies the public metadata contract before serialization.
        """
        if not 0 <= after_id <= 2**63 - 1 or not 1 <= limit <= 500:
            raise ValueError("invalid global event cursor or limit")
        join, scope, scope_arguments = _space_task_filter(space_id)
        join = join.replace(" JOIN tasks AS ", " LEFT JOIN tasks AS ")
        conditions = ["event.id>?"]
        if scope:
            # Safe system worker edges are global admin dashboard metadata;
            # public_event applies the strict system-event allowlist.
            conditions.append(f"(({scope}) OR event.task_id='_system')")
        where = " WHERE " + " AND ".join(conditions)
        arguments = [after_id, *scope_arguments]
        with self._lock:
            head = self.event_head(space_id)
            rows = self._conn.execute(
                "SELECT event.id, event.task_id, event.event_type, event.payload_json "
                "FROM task_events AS event" + join + where + " ORDER BY event.id LIMIT ?",
                (*arguments, limit + 1),
            ).fetchall()
        page = rows[:limit]
        return {"events": [self._decode_event(row) for row in page],
                "next_after_id": int(page[-1]["id"]) if page else after_id,
                "has_more": len(rows) > limit, "head_id": head}

    def get_event(self, task_id: str, event_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM task_events WHERE task_id=? AND id=?", (task_id, event_id)
            ).fetchone()
        return self._decode_event(row) if row else None

    def latest_decision_event(self, task_id: str, *, review: bool = False) -> dict[str, Any] | None:
        """Find decisions independently of the recent-event window."""
        if review:
            predicate = "event_type='stage_completed' AND json_extract(payload_json, '$.verdict') IS NOT NULL"
        else:
            predicate = "event_type IN ('completed', 'rework_requested', 'design_approved', 'design_rework_requested', 'gate_approved', 'gate_rejected')"
        with self._lock:
            row = self._conn.execute(
                f"SELECT * FROM task_events WHERE task_id=? AND ({predicate}) ORDER BY id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
        return self._decode_event(row) if row else None

    @staticmethod
    def _decode_event(row: sqlite3.Row) -> dict[str, Any]:
        event = dict(row)
        event["payload"] = json.loads(event.pop("payload_json") or "{}")
        return event

    def has_attempt_event(
        self, task_id: str, event_type: str, attempt_id: str
    ) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM task_events WHERE task_id=? AND event_type=? "
                "AND json_extract(payload_json, '$.attempt_id')=? LIMIT 1",
                (task_id, event_type, attempt_id),
            ).fetchone()
        return row is not None

    def last_event_id(self, task_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(id), 0) AS mid FROM task_events WHERE task_id=?",
                (task_id,),
            ).fetchone()
        return int(row["mid"])

    def count_events(self, task_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS total FROM task_events WHERE task_id=?", (task_id,)
            ).fetchone()
        return int(row["total"])

    def list_events(
        self,
        task_id: str,
        limit: int = 50,
        *,
        before_id: int | None = None,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        if limit < 0:
            raise ValueError("event limit must be nonnegative")
        if before_id is not None and before_id < 1:
            raise ValueError("before_id must be positive")
        if offset < 0:
            raise ValueError("event offset must be nonnegative")
        if limit == 0:
            return []
        with self._lock:
            if before_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM task_events WHERE task_id=? AND id<? "
                    "ORDER BY id DESC LIMIT ?",
                    (task_id, before_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM task_events WHERE task_id=? "
                    "ORDER BY id DESC LIMIT ? OFFSET ?",
                    (task_id, limit, offset),
                ).fetchall()
        return [self._decode_event(r) for r in reversed(rows)]

    def event_page(
        self, task_id: str, limit: int, *, before_id: int | None = None, offset: int = 0
    ) -> dict[str, Any]:
        """Page newest-first by ID, retaining the legacy oldest-first order within a page.

        An exclusive ID cursor takes precedence over offset so new events cannot
        shift subsequent pages. Count and page share the connection's read lock.
        """
        if limit < 0:
            raise ValueError("event limit must be nonnegative")
        with self._lock:
            total = self.count_events(task_id)
            page = self.list_events(task_id, limit + 1, before_id=before_id, offset=offset)
        has_more = len(page) > limit
        events = page[-limit:] if limit else []
        return {
            "events": events,
            "events_total": total,
            "has_more": has_more,
            "next_cursor": events[0]["id"] if has_more and events else None,
        }

    # ------------------------------------------------------------- workers

    def reconcile_worker_liveness(self, online_within_seconds: int = 90) -> int:
        """Persist timeout edges once, using the same threshold as list_workers.

        status is the last observed edge; reads still derive online from time.
        Push nodes have subscription liveness and are deliberately excluded.
        """
        observed = now_dt()
        cutoff = iso(observed - timedelta(seconds=online_within_seconds))
        with self.transaction() as c:
            rows = c.execute(
                "SELECT id, last_heartbeat_at FROM workers WHERE node_kind='pull_worker' "
                "AND status='online' AND last_heartbeat_at IS NOT NULL AND last_heartbeat_at<=?",
                (cutoff,),
            ).fetchall()
            for row in rows:
                c.execute("UPDATE workers SET status='offline' WHERE id=?", (row["id"],))
                effective = datetime.fromisoformat(row["last_heartbeat_at"]) + timedelta(seconds=online_within_seconds)
                self.add_event(
                    "_system", "system", "worker_offline", "Worker heartbeat timed out",
                    {"worker_id": row["id"], "from_status": "online", "to_status": "offline",
                     "last_heartbeat_at": row["last_heartbeat_at"], "effective_at": iso(effective),
                     "observed_at": iso(observed)},
                )
        return len(rows)

    def heartbeat(
        self,
        worker_id: str,
        name: str | None,
        capabilities: list[str],
        max_concurrency: int,
        running_task_ids: list[str],
        metadata: dict[str, Any],
        lease_seconds: int,
        version: dict[str, Any] | None = None,
        executor_concurrency: dict[str, int] | None = None,
        running_by_executor: dict[str, int] | None = None,
        draining: bool = False,
        drain_started_at: str | None = None,
        drain_timed_out: bool = False,
        drain_timeout_sec: int | None = None,
    ) -> None:
        now = now_dt()
        lease = iso(now + timedelta(seconds=lease_seconds))
        with self.transaction() as c:
            # Also observe a gap before a late heartbeat overwrites its evidence,
            # even if the background scan was delayed or the Hub restarted.
            self.reconcile_worker_liveness(lease_seconds)
            previous = c.execute(
                "SELECT status, draining, drain_started_at, drain_timed_out FROM workers WHERE id=?",
                (worker_id,),
            ).fetchone()
            previous_draining = bool(previous and previous["draining"])
            previous_timed_out = bool(previous and previous["drain_timed_out"])
            already_timed_out = False
            if draining:
                previous_started_at = previous["drain_started_at"] if previous_draining else None
                drain_started_at = (
                    drain_started_at
                    or previous_started_at
                    or iso(now)
                )
                already_timed_out = previous_timed_out and drain_started_at == previous_started_at
                drain_timed_out = bool(drain_timed_out or already_timed_out)
            else:
                drain_started_at = None
                drain_timed_out = False

            if draining and drain_timed_out and not already_timed_out:
                self.add_event(
                    "_system",
                    f"worker:{worker_id}",
                    "worker_drain_timeout",
                    f"Worker {worker_id} remains draining after the configured timeout.",
                    {
                        "worker_id": worker_id,
                        "draining_since": drain_started_at,
                        "drain_timeout_sec": drain_timeout_sec,
                    },
                )

            c.execute(
                "INSERT INTO workers(id, name, capabilities_json, max_concurrency, "
                "running_count, status, last_heartbeat_at, metadata_json, version_json, "
                "executor_concurrency_json, running_by_executor_json, draining, "
                "drain_started_at, drain_timed_out) "
                "VALUES (?,?,?,?,?,'online',?,?,?,?,?,?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET name=excluded.name, "
                "capabilities_json=excluded.capabilities_json, "
                "max_concurrency=excluded.max_concurrency, "
                "running_count=excluded.running_count, status='online', "
                "last_heartbeat_at=excluded.last_heartbeat_at, "
                "metadata_json=excluded.metadata_json, version_json=excluded.version_json, "
                "executor_concurrency_json=excluded.executor_concurrency_json, "
                "running_by_executor_json=excluded.running_by_executor_json, "
                "draining=excluded.draining, drain_started_at=excluded.drain_started_at, "
                "drain_timed_out=excluded.drain_timed_out",
                (
                    worker_id,
                    name or worker_id,
                    json.dumps(capabilities),
                    max_concurrency,
                    len(running_task_ids),
                    iso(now),
                    json.dumps(metadata),
                    json.dumps(version) if version is not None else None,
                    json.dumps(executor_concurrency or {}),
                    json.dumps(running_by_executor or {}),
                    int(draining),
                    drain_started_at,
                    int(drain_timed_out),
                ),
            )
            if previous and previous["status"] == "offline":
                self.add_event(
                    "_system", f"worker:{worker_id}", "worker_online", "Worker heartbeat recovered",
                    {"worker_id": worker_id, "from_status": "offline", "to_status": "online",
                     "effective_at": iso(now), "observed_at": iso(now)},
                )
            for tid in running_task_ids:
                c.execute(
                    "UPDATE tasks SET lease_expires_at=?, updated_at=? "
                    "WHERE id=? AND status='running' AND locked_by_worker_id=?",
                    (lease, iso(now), tid, worker_id),
                )

    def list_workers(
        self,
        online_within_seconds: int = 90,
        *,
        as_of: datetime | str | None = None,
    ) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM workers ORDER BY id"
            ).fetchall()
        now = datetime.fromisoformat(as_of) if isinstance(as_of, str) else as_of
        now = now or now_dt()
        cutoff = iso(now - timedelta(seconds=online_within_seconds))
        out = []
        for r in rows:
            d = dict(r)
            d["capabilities"] = json.loads(d.pop("capabilities_json"))
            d["metadata"] = json.loads(d.pop("metadata_json"))
            d["version"] = json.loads(d.pop("version_json") or "null")
            d["executor_concurrency"] = json.loads(d.pop("executor_concurrency_json"))
            d["running_by_executor"] = json.loads(d.pop("running_by_executor_json"))
            d["online"] = (
                bool(d["liveness_until"] and d["liveness_until"] > iso(now))
                if d["node_kind"] == "push_mcp" else
                bool(d["last_heartbeat_at"] and d["last_heartbeat_at"] > cutoff)
            )
            # Keep the legacy column for compatibility; public status is live.
            d["status"] = "online" if d["online"] else "offline"
            d["draining"] = bool(d["draining"])
            d["drain_timed_out"] = bool(d["drain_timed_out"])
            if d["draining"] and d["online"]:
                d["status"] = "draining"
            out.append(d)
        return out

    def running_counts_by_executor(self, worker_id: str, capabilities: list[str]) -> dict[str, int]:
        """Count live Hub-owned legacy and Requirement graph work for a worker."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT stage_executor, COUNT(*) AS n FROM tasks "
                "WHERE status='running' AND locked_by_worker_id=? GROUP BY stage_executor",
                (worker_id,),
            ).fetchall()
            graph_rows = self._conn.execute(
                "SELECT executor, COUNT(*) AS n FROM attempt_history "
                "WHERE outcome='running' AND lease_expires_at>? "
                "AND json_extract(session_ref_json,'$.worker_id')=? GROUP BY executor",
                (now_iso(), worker_id),
            ).fetchall()
        counts: dict[str, int] = {}
        for row in rows:
            executor = row["stage_executor"]
            if not executor or executor == "auto":
                executor = next((name for name in ("codex", "antigravity")
                                 if name in capabilities), "auto")
            counts[executor] = counts.get(executor, 0) + row["n"]
        for row in graph_rows:
            executor = row["executor"] or next(
                (name for name in ("codex", "antigravity") if name in capabilities), "auto"
            )
            counts[executor] = counts.get(executor, 0) + row["n"]
        return counts

    def _sync_running_count(self, worker_id: str) -> None:
        with self.transaction() as c:
            worker = c.execute("SELECT * FROM workers WHERE id=?", (worker_id,)).fetchone()
            if worker is None:
                return
            counts = dict.fromkeys({
                *json.loads(worker["executor_concurrency_json"]),
                *json.loads(worker["running_by_executor_json"]),
            }, 0)
            counts.update(self.running_counts_by_executor(
                worker_id, json.loads(worker["capabilities_json"]),
            ))
            c.execute(
                "UPDATE workers SET running_count=?, running_by_executor_json=? WHERE id=?",
                (sum(counts.values()), json.dumps(counts), worker_id),
            )

    def claim_next_task(
        self, worker_id: str, capabilities: list[str], lease_seconds: int,
        *, eligible: Callable[[dict[str, Any]], bool] | None = None,
    ) -> dict[str, Any] | None:
        caps = set(capabilities)
        with self.transaction() as c:
            rows = c.execute("SELECT * FROM tasks WHERE status='queued'").fetchall()
            candidates = []
            for row in rows:
                t = _decode_task(row)
                assert t is not None
                if not effective_capabilities(
                    t["required_capabilities"],
                    t["stage_executor"],
                    workflow_type=t["workflow_type"],
                    current_stage=t["current_stage"],
                    plan=t["plan"], stage_routes=t["stage_routes"],
                ) <= caps:
                    continue
                if t["depends_on"]:
                    marks = ",".join("?" for _ in t["depends_on"])
                    done = c.execute(
                        f"SELECT COUNT(*) AS n FROM tasks WHERE id IN ({marks}) "
                        "AND status='done'",
                        t["depends_on"],
                    ).fetchone()["n"]
                    if done != len(set(t["depends_on"])):
                        continue
                pref = t["preferred_worker_id"]
                if pref and pref != worker_id:
                    # Affinity: leave it for its home worker while that worker is
                    # alive; any other worker may take it once the home is gone.
                    w = c.execute(
                        "SELECT last_heartbeat_at, node_kind, liveness_until FROM workers WHERE id=?", (pref,)
                    ).fetchone()
                    cutoff = iso(now_dt() - timedelta(seconds=lease_seconds))
                    if w and (
                        bool(w["liveness_until"] and w["liveness_until"] > now_iso())
                        if w["node_kind"] == "push_mcp" else
                        bool(w["last_heartbeat_at"] and w["last_heartbeat_at"] >= cutoff)
                    ):
                        continue
                if eligible is not None and not eligible(t):
                    continue
                candidates.append(t)
            if not candidates:
                return None
            candidates.sort(
                key=lambda t: (
                    0 if t["preferred_worker_id"] == worker_id else 1,
                    PRIORITY_RANK.get(t["priority"], 9),
                    t["created_at"],
                    int(t["id"][2:]),
                )
            )
            pick = candidates[0]
            now = now_dt()
            c.execute(
                "UPDATE tasks SET status=?, locked_by_worker_id=?, lease_expires_at=?, "
                "started_at=COALESCE(started_at, ?), updated_at=? WHERE id=?",
                (
                    TaskStatus.RUNNING.value,
                    worker_id,
                    iso(now + timedelta(seconds=lease_seconds)),
                    iso(now),
                    iso(now),
                    pick["id"],
                ),
            )
            # TaskEngine records the claim after persisting its attempt fence,
            # in this same outer transaction, so the event contains that ID.
            self._sync_running_count(worker_id)
        return self.get_task(pick["id"])

    def expired_running_tasks(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE status='running' AND lease_expires_at < ?",
                (now_iso(),),
            ).fetchall()
        return [_decode_task(r) for r in rows]  # type: ignore[misc]

    # --------------------------------------------------- Resend key health

    def get_resend_key_health(self, fingerprint: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM resend_key_health WHERE key_fingerprint=?", (fingerprint,)
            ).fetchone()
        return dict(row) if row else None

    def set_resend_key_health(
        self, fingerprint: str, *, status: str, cooldown_until: str | None,
        last_error_type: str | None,
    ) -> None:
        """Only hashes and fixed error categories belong in this table."""
        with self.transaction() as c:
            c.execute(
                "INSERT INTO resend_key_health(key_fingerprint, status, cooldown_until,"
                " last_error_type, updated_at) VALUES (?,?,?,?,?) "
                "ON CONFLICT(key_fingerprint) DO UPDATE SET status=excluded.status,"
                " cooldown_until=excluded.cooldown_until,"
                " last_error_type=excluded.last_error_type, updated_at=excluded.updated_at",
                (fingerprint, status, cooldown_until, last_error_type, now_iso()),
            )

    # -------------------------------------------------------------- outbox

    def requirement_graph_batch_rollout_id_for_task(
        self, task_id: str, *, conn: sqlite3.Connection | None = None,
    ) -> str | None:
        connection = conn or self._conn
        row = connection.execute(
            "SELECT rollout_id FROM requirement_graph_batch_tasks WHERE task_id=?",
            (task_id,),
        ).fetchone()
        return row["rollout_id"] if row else None

    def trip_requirement_graph_batch_rollout(
        self, rollout_id: str, reason: str, affected_task_ids: list[str] | tuple[str, ...],
    ) -> bool:
        task_ids = sorted({task_id for task_id in affected_task_ids if task_id})
        created_at = now_iso()
        affected_json = json.dumps(task_ids, ensure_ascii=False)
        dedup_source = f"{rollout_id}\n{reason}\n{affected_json}"
        dedup_key = hashlib.sha256(dedup_source.encode("utf-8")).hexdigest()
        with self.transaction() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO requirement_graph_batch_rollouts "
                "(rollout_id,created_at,updated_at) VALUES (?,?,?)",
                (rollout_id, created_at, created_at),
            )
            state = conn.execute(
                "SELECT * FROM requirement_graph_batch_rollouts WHERE rollout_id=?",
                (rollout_id,),
            ).fetchone()
            first_trip = state["tripped_at"] is None
            merged_task_ids = sorted({
                *json.loads(state["affected_task_ids_json"] or "[]"), *task_ids,
            })
            conn.execute(
                "UPDATE requirement_graph_batch_rollouts SET tripped_at=COALESCE(tripped_at,?),"
                "trigger_reason=COALESCE(trigger_reason,?),affected_task_ids_json=?,updated_at=? "
                "WHERE rollout_id=?",
                (created_at, reason, json.dumps(merged_task_ids, ensure_ascii=False),
                 created_at, rollout_id),
            )
            conn.execute(
                "INSERT OR IGNORE INTO requirement_graph_batch_events "
                "(rollout_id,trigger_reason,affected_task_ids_json,dedup_key,created_at) "
                "VALUES (?,?,?,?,?)",
                (rollout_id, reason, affected_json, dedup_key, created_at),
            )
            if first_trip:
                for task_id in task_ids:
                    if conn.execute("SELECT 1 FROM tasks WHERE id=?", (task_id,)).fetchone():
                        self.add_event(
                            task_id,
                            "system",
                            "requirement_graph_rollout_tripped",
                            f"Requirement graph batch gate closed: {reason}",
                            {"rollout_id": rollout_id, "trigger_reason": reason,
                             "affected_task_ids": merged_task_ids, "gate_state": "closed"},
                            created_at=created_at,
                        )
        return first_trip

    def trip_requirement_graph_batch_for_task(
        self, task_id: str, reason: str, *, extra_task_ids: list[str] | tuple[str, ...] = (),
    ) -> bool:
        with self.transaction() as conn:
            rollout_id = self.requirement_graph_batch_rollout_id_for_task(task_id, conn=conn)
            if rollout_id is None:
                return False
            self.trip_requirement_graph_batch_rollout(
                rollout_id, reason, [task_id, *extra_task_ids],
            )
            return True

    def get_requirement_graph_batch_rollout(self, rollout_id: str) -> dict[str, Any]:
        with self._lock:
            state_row = self._conn.execute(
                "SELECT * FROM requirement_graph_batch_rollouts WHERE rollout_id=?",
                (rollout_id,),
            ).fetchone()
            member_rows = self._conn.execute(
                "SELECT batch.task_id,tasks.status,batch.admitted_at "
                "FROM requirement_graph_batch_tasks AS batch "
                "JOIN tasks ON tasks.id=batch.task_id "
                "WHERE batch.rollout_id=? ORDER BY batch.admitted_at,batch.task_id",
                (rollout_id,),
            ).fetchall()
            event_rows = self._conn.execute(
                "SELECT trigger_reason,affected_task_ids_json,created_at "
                "FROM requirement_graph_batch_events WHERE rollout_id=? ORDER BY id DESC LIMIT 20",
                (rollout_id,),
            ).fetchall()
        state = dict(state_row) if state_row else {
            "rollout_id": rollout_id,
            "tripped_at": None,
            "trigger_reason": None,
            "affected_task_ids_json": "[]",
        }
        state["affected_task_ids"] = json.loads(state.pop("affected_task_ids_json") or "[]")
        members = [dict(row) for row in member_rows]
        state["tasks"] = members
        state["admitted_count"] = len(members)
        state["active_task_ids"] = [
            row["task_id"] for row in members
            if row["status"] not in {"done", "failed", "cancelled"}
        ]
        state["events"] = [
            {**dict(row), "affected_task_ids": json.loads(row["affected_task_ids_json"])}
            for row in event_rows
        ]
        for event in state["events"]:
            event.pop("affected_task_ids_json", None)
        state["tripped"] = bool(state["tripped_at"])
        return state

    def insert_outbox(self, row: dict[str, Any]) -> int | None:
        """Insert; returns id, or None when ``dedup_key`` already exists."""
        with self.transaction() as c:
            try:
                cur = c.execute(
                    "INSERT INTO notifications_outbox(task_id, trigger_event, recipient,"
                    " subject, body, message_id, in_reply_to, status, dedup_key,"
                    " scheduled_for, created_at, cooldown_exempt, state_bound_status, state_revision) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        row["task_id"],
                        row["trigger_event"],
                        row["recipient"],
                        row["subject"],
                        row["body"],
                        row.get("message_id"),
                        row.get("in_reply_to"),
                        row.get("status", "pending"),
                        row.get("dedup_key"),
                        row["scheduled_for"],
                        now_iso(),
                        int(row.get("cooldown_exempt", False)),
                        row.get("state_bound_status"),
                        row.get("state_revision"),
                    ),
                )
            except sqlite3.IntegrityError:
                return None
            return cur.lastrowid

    def due_outbox(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM notifications_outbox WHERE status='pending' "
                "AND scheduled_for <= ? ORDER BY id",
                (now_iso(),),
            ).fetchall()
        return [dict(r) for r in rows]

    def update_outbox(self, outbox_id: int, **fields: Any) -> None:
        sets = ", ".join(f"{k}=?" for k in fields)
        with self.transaction() as c:
            c.execute(
                f"UPDATE notifications_outbox SET {sets} WHERE id=?",
                (*fields.values(), outbox_id),
            )

    def claim_outbox(self, outbox_id: int, *, lease_seconds: int = 120) -> dict[str, Any] | None:
        """Atomically fence one due delivery across connections/processes.

        Keep status=pending while in flight so existing outbox readers and old
        rows retain their meaning. A crashed owner can be replaced after expiry.
        """
        now = now_dt()
        token = uuid4().hex
        with self.transaction() as c:
            changed = c.execute(
                "UPDATE notifications_outbox SET claim_token=?, claim_expires_at=? "
                "WHERE id=? AND status='pending' AND scheduled_for<=? "
                "AND (claim_expires_at IS NULL OR claim_expires_at<=?)",
                (token, iso(now + timedelta(seconds=lease_seconds)), outbox_id, iso(now), iso(now)),
            ).rowcount
            if not changed:
                return None
            return dict(c.execute("SELECT * FROM notifications_outbox WHERE id=?", (outbox_id,)).fetchone())

    def update_outbox_claim(
        self, outbox_id: int, claim_token: str, *, release: bool = True, **fields: Any,
    ) -> bool:
        """Only the unexpired owner may update a delivery; release after settling."""
        if release:
            fields = {**fields, "claim_token": None, "claim_expires_at": None}
        sets = ", ".join(f"{key}=?" for key in fields)
        with self.transaction() as c:
            return bool(c.execute(
                f"UPDATE notifications_outbox SET {sets} "
                "WHERE id=? AND status='pending' AND claim_token=? AND claim_expires_at>?",
                (*fields.values(), outbox_id, claim_token, now_iso()),
            ).rowcount)

    def list_outbox(self, limit: int = 50, *, space_id: str | None = None) -> list[dict[str, Any]]:
        join, scope, arguments = _space_task_filter(space_id, "outbox")
        where = f" WHERE {scope}" if scope else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT outbox.* FROM notifications_outbox AS outbox{join}{where} "
                "ORDER BY outbox.id DESC LIMIT ?",
                (*arguments, limit),
            ).fetchall()
        # Delivery fencing tokens are strictly dispatcher-private; never send
        # them to an authenticated dashboard/API caller.
        return [{k: v for k, v in dict(r).items()
                 if k not in {"claim_token", "claim_expires_at"}} for r in rows]

    def list_notification_outbox(
        self, *, status: str | None = None, limit: int = 25, offset: int = 0,
        space_id: str | None = None,
    ) -> dict[str, Any]:
        """Page authenticated email and Dot delivery history in one view."""
        if space_id is not None and not is_space_id(space_id):
            raise ValueError(f"unknown space id: {space_id}")
        cte = """WITH notification_rows AS (
            SELECT 'email' AS channel, printf('email:%d',o.id) AS id, o.id AS row_id,
                   o.task_id, o.trigger_event, o.subject, o.recipient,
                   o.status, o.created_at, o.sent_at AS delivered_at, o.error,
                   NULL AS attempt_count, o.state_bound_status, o.superseded_reason
            FROM notifications_outbox o
            UNION ALL
            SELECT 'dot' AS channel, printf('dot:%d',o.id) AS id, o.id AS row_id,
                   o.task_id, o.event_name AS trigger_event,
                   'Dot · ' || o.event_name AS subject, 'Dot' AS recipient,
                   o.status, o.created_at, o.accepted_at AS delivered_at,
                   o.last_error AS error, o.attempt_count,
                   NULL AS state_bound_status, NULL AS superseded_reason
            FROM dot_event_outbox o
        )"""
        scope_args: list[Any] = []
        scope_clauses: list[str] = []
        if space_id == "inbox":
            known_repos = [space["source"] for space in SPACES if space["id"] != "inbox"]
            placeholders = ", ".join("?" for _ in known_repos)
            scope_clauses.append(f"(scoped_task.repo IS NULL OR scoped_task.repo NOT IN ({placeholders}))")
            scope_args.extend(known_repos)
        elif space_id is not None:
            source = next(space["source"] for space in SPACES if space["id"] == space_id)
            scope_clauses.append("scoped_task.repo=?")
            scope_args.append(source)
        scope_where = " WHERE " + " AND ".join(scope_clauses) if scope_clauses else ""
        clauses = list(scope_clauses)
        args = list(scope_args)
        if status is not None:
            clauses.append("n.status=?")
            args.append(status)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        scope = " JOIN tasks AS scoped_task ON scoped_task.id=n.task_id"
        with self._lock:
            counts = self._conn.execute(
                cte + " SELECT n.status,COUNT(*) AS total FROM notification_rows n "
                + scope + scope_where + " GROUP BY n.status", tuple(scope_args),
            ).fetchall()
            count_map = {row["status"]: row["total"] for row in counts}
            total = (sum(count_map.values()) if status is None else count_map.get(status, 0))
            rows = self._conn.execute(
                cte + " SELECT n.* FROM notification_rows n " + scope + where +
                " ORDER BY n.created_at DESC,n.channel,n.row_id DESC LIMIT ? OFFSET ?",
                (*args, limit, offset),
            ).fetchall()
        return {"outbox": [dict(row) for row in rows], "total": total,
                "status_counts": count_map}

    def count_outbox_for_task(self, task_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM notifications_outbox WHERE task_id=?",
                (task_id,),
            ).fetchone()
        return row["n"]

    def count_sent_since(self, task_id: str, since_iso: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM notifications_outbox WHERE task_id=? "
                "AND status='sent' AND sent_at > ?",
                (task_id, since_iso),
            ).fetchone()
        return row["n"]
