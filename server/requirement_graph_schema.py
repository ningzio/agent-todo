"""Additive SQLite schema for the shadow Requirement/Node graph contract."""

from __future__ import annotations

import sqlite3


_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS requirements (
        requirement_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(id),
        parent_requirement_id TEXT REFERENCES requirements(requirement_id),
        parent_node_id TEXT,
        depth INTEGER NOT NULL CHECK(depth IN (0, 1)),
        template_key TEXT,
        template_revision INTEGER CHECK(template_revision IS NULL OR template_revision >= 1),
        schema_version INTEGER NOT NULL DEFAULT 2 CHECK(schema_version >= 2),
        manifest_json TEXT NOT NULL,
        manifest_sha256 TEXT NOT NULL CHECK(length(manifest_sha256) = 64),
        revision INTEGER NOT NULL DEFAULT 0 CHECK(revision >= 0),
        status TEXT NOT NULL CHECK(status IN (
            'draft','sealed','running','waiting_children','awaiting_acceptance',
            'needs_review','succeeded','failed','cancelled'
        )),
        sealed_at TEXT,
        permission_ceiling_snapshot_json TEXT NOT NULL DEFAULT '[]',
        created_by TEXT,
        created_at TEXT NOT NULL,
        UNIQUE(task_id, requirement_id),
        CHECK(
            (depth = 0 AND parent_requirement_id IS NULL AND parent_node_id IS NULL)
            OR (depth = 1 AND parent_requirement_id IS NOT NULL AND parent_node_id IS NOT NULL)
        ),
        FOREIGN KEY(parent_requirement_id, parent_node_id)
            REFERENCES nodes(requirement_id, node_id)
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_requirements_one_root "
    "ON requirements(task_id) WHERE depth=0",
    "CREATE INDEX IF NOT EXISTS idx_requirements_parent "
    "ON requirements(parent_requirement_id, parent_node_id)",
    """
    CREATE TABLE IF NOT EXISTS requirement_graph_runtime (
        task_id TEXT PRIMARY KEY REFERENCES tasks(id),
        root_requirement_id TEXT NOT NULL,
        plan_sha256 TEXT NOT NULL CHECK(length(plan_sha256) = 64 AND plan_sha256 NOT GLOB '*[^0-9a-f]*'),
        activated_status_revision INTEGER NOT NULL CHECK(activated_status_revision >= 0),
        activated_at TEXT NOT NULL,
        activated_by TEXT NOT NULL,
        FOREIGN KEY(task_id, root_requirement_id)
            REFERENCES requirements(task_id, requirement_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS requirement_graph_batch_rollouts (
        rollout_id TEXT PRIMARY KEY,
        tripped_at TEXT,
        trigger_reason TEXT,
        affected_task_ids_json TEXT NOT NULL DEFAULT '[]',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS requirement_graph_batch_tasks (
        rollout_id TEXT NOT NULL REFERENCES requirement_graph_batch_rollouts(rollout_id),
        task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
        admitted_at TEXT NOT NULL,
        PRIMARY KEY(rollout_id, task_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS requirement_graph_batch_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        rollout_id TEXT NOT NULL REFERENCES requirement_graph_batch_rollouts(rollout_id),
        trigger_reason TEXT NOT NULL,
        affected_task_ids_json TEXT NOT NULL DEFAULT '[]',
        dedup_key TEXT NOT NULL UNIQUE,
        created_at TEXT NOT NULL
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_requirements_one_child_per_node "
    "ON requirements(task_id, parent_node_id) WHERE depth=1",
    """
    CREATE TRIGGER IF NOT EXISTS requirements_validate_expandable_parent
    BEFORE INSERT ON requirements
    WHEN NEW.depth = 1 AND NOT EXISTS (
        SELECT 1
        FROM requirements AS parent_requirement
        JOIN nodes AS parent_node
          ON parent_node.requirement_id = parent_requirement.requirement_id
         AND parent_node.node_id = NEW.parent_node_id
        WHERE parent_requirement.requirement_id = NEW.parent_requirement_id
          AND parent_requirement.task_id = NEW.task_id
          AND parent_requirement.depth = 0
          AND parent_node.task_id = NEW.task_id
          AND parent_node.kind = 'agent'
          AND parent_node.can_expand = 1
    )
    BEGIN
        SELECT RAISE(ABORT, 'child Requirement requires a root expandable agent Node');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS requirements_validate_expandable_parent_update
    BEFORE UPDATE OF task_id, parent_requirement_id, parent_node_id, depth ON requirements
    WHEN NEW.depth = 1 AND NOT EXISTS (
        SELECT 1
        FROM requirements AS parent_requirement
        JOIN nodes AS parent_node
          ON parent_node.requirement_id = parent_requirement.requirement_id
         AND parent_node.node_id = NEW.parent_node_id
        WHERE parent_requirement.requirement_id = NEW.parent_requirement_id
          AND parent_requirement.task_id = NEW.task_id
          AND parent_requirement.depth = 0
          AND parent_node.task_id = NEW.task_id
          AND parent_node.kind = 'agent'
          AND parent_node.can_expand = 1
    )
    BEGIN
        SELECT RAISE(ABORT, 'child Requirement requires a root expandable agent Node');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS requirements_validate_depth_update
    BEFORE UPDATE OF task_id, parent_requirement_id, parent_node_id, depth ON requirements
    BEGIN
        SELECT CASE WHEN NEW.depth = 1 AND EXISTS (
            SELECT 1 FROM nodes
            WHERE requirement_id = NEW.requirement_id AND can_expand = 1
        )
            THEN RAISE(ABORT, 'depth-1 Nodes cannot expand another Requirement') END;
        SELECT CASE WHEN NEW.depth = 1 AND (
            SELECT COUNT(*) FROM nodes WHERE requirement_id = NEW.requirement_id
        ) > 8
            THEN RAISE(ABORT, 'a child Requirement may contain at most 8 Nodes') END;
    END
    """,
    """
    CREATE TABLE IF NOT EXISTS nodes (
        node_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        requirement_id TEXT NOT NULL,
        node_key TEXT NOT NULL,
        instruction TEXT NOT NULL DEFAULT '',
        acceptance TEXT NOT NULL DEFAULT '',
        kind TEXT NOT NULL CHECK(kind IN ('agent','approval')),
        execution_mode TEXT NOT NULL CHECK(execution_mode IN ('auto','interactive')),
        status TEXT NOT NULL CHECK(status IN (
            'pending','ready','running','waiting_children','in_review','blocked',
            'succeeded','failed','cancelled','skipped'
        )),
        can_expand INTEGER NOT NULL DEFAULT 0 CHECK(can_expand IN (0,1)),
        permission_mode TEXT NOT NULL CHECK(permission_mode IN ('readonly','workspace-write')),
        required_permissions_json TEXT NOT NULL DEFAULT '[]',
        required_capabilities_json TEXT NOT NULL DEFAULT '[]',
        session_permissions_max_json TEXT NOT NULL DEFAULT '[]',
        require_code_delivery INTEGER NOT NULL DEFAULT 0 CHECK(require_code_delivery IN (0,1)),
        require_verdict INTEGER NOT NULL DEFAULT 0 CHECK(require_verdict IN (0,1)),
        required_gate INTEGER NOT NULL DEFAULT 0 CHECK(required_gate IN (0,1)),
        on_reject TEXT,
        max_reject_rounds INTEGER NOT NULL DEFAULT 2 CHECK(max_reject_rounds BETWEEN 0 AND 2),
        split_retry_policy INTEGER NOT NULL DEFAULT 0 CHECK(split_retry_policy IN (0,1)),
        legacy_stage_config_json TEXT NOT NULL DEFAULT '{}',
        UNIQUE(requirement_id, node_key),
        UNIQUE(requirement_id, node_id),
        FOREIGN KEY(task_id, requirement_id) REFERENCES requirements(task_id, requirement_id),
        CHECK(kind != 'approval' OR (execution_mode = 'interactive' AND can_expand = 0 AND required_gate = 1)),
        CHECK(require_verdict = 1 OR on_reject IS NULL)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_nodes_task_requirement ON nodes(task_id, requirement_id)",
    "CREATE INDEX IF NOT EXISTS idx_nodes_status ON nodes(status)",
    """
    CREATE TRIGGER IF NOT EXISTS nodes_validate_depth_and_limits
    BEFORE INSERT ON nodes
    BEGIN
        SELECT CASE WHEN (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 1
            AND NEW.can_expand = 1
            THEN RAISE(ABORT, 'depth-1 Nodes cannot expand another Requirement') END;
        SELECT CASE WHEN NEW.can_expand = 1
            AND NOT (NEW.kind = 'agent' AND (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 0)
            THEN RAISE(ABORT, 'only root agent Nodes can expand a child Requirement') END;
        SELECT CASE WHEN (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 1
            AND (SELECT COUNT(*) FROM nodes WHERE requirement_id = NEW.requirement_id) >= 8
            THEN RAISE(ABORT, 'a child Requirement may contain at most 8 Nodes') END;
        SELECT CASE WHEN (SELECT COUNT(*) FROM nodes WHERE task_id = NEW.task_id) >= 60
            THEN RAISE(ABORT, 'a task may contain at most 60 Nodes') END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS nodes_validate_depth_and_limits_update
    BEFORE UPDATE OF task_id, requirement_id, kind, can_expand ON nodes
    BEGIN
        SELECT CASE WHEN (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 1
            AND NEW.can_expand = 1
            THEN RAISE(ABORT, 'depth-1 Nodes cannot expand another Requirement') END;
        SELECT CASE WHEN NEW.can_expand = 1
            AND NOT (NEW.kind = 'agent' AND (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 0)
            THEN RAISE(ABORT, 'only root agent Nodes can expand a child Requirement') END;
        SELECT CASE WHEN (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 1
            AND (
                SELECT COUNT(*) FROM nodes
                WHERE requirement_id = NEW.requirement_id AND node_id != OLD.node_id
            ) >= 8
            THEN RAISE(ABORT, 'a child Requirement may contain at most 8 Nodes') END;
        SELECT CASE WHEN (
            SELECT COUNT(*) FROM nodes
            WHERE task_id = NEW.task_id AND node_id != OLD.node_id
        ) >= 60
            THEN RAISE(ABORT, 'a task may contain at most 60 Nodes') END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS nodes_keep_expandable_parent_update
    BEFORE UPDATE OF task_id, requirement_id, kind, can_expand ON nodes
    WHEN EXISTS (
        SELECT 1 FROM requirements AS child
        WHERE child.depth = 1
          AND child.parent_node_id = OLD.node_id
    ) AND NOT (
        NEW.kind = 'agent'
        AND NEW.can_expand = 1
        AND (SELECT depth FROM requirements WHERE requirement_id = NEW.requirement_id) = 0
        AND EXISTS (
            SELECT 1 FROM requirements AS child
            WHERE child.depth = 1
              AND child.parent_node_id = OLD.node_id
              AND child.parent_requirement_id = NEW.requirement_id
              AND child.task_id = NEW.task_id
        )
    )
    BEGIN
        SELECT RAISE(ABORT, 'cannot invalidate an expandable parent Node with a child Requirement');
    END
    """,
    """
    CREATE TABLE IF NOT EXISTS node_dependencies (
        requirement_id TEXT NOT NULL,
        node_id TEXT NOT NULL,
        depends_on_node_id TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY(requirement_id, node_id, depends_on_node_id),
        CHECK(node_id != depends_on_node_id),
        FOREIGN KEY(requirement_id, node_id) REFERENCES nodes(requirement_id, node_id),
        FOREIGN KEY(requirement_id, depends_on_node_id) REFERENCES nodes(requirement_id, node_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_node_dependencies_predecessor "
    "ON node_dependencies(requirement_id, depends_on_node_id)",
    """
    CREATE TRIGGER IF NOT EXISTS node_dependencies_reject_cycles_insert
    BEFORE INSERT ON node_dependencies
    WHEN EXISTS (
        WITH RECURSIVE reachable(node_id) AS (
            SELECT NEW.depends_on_node_id
            UNION
            SELECT edge.depends_on_node_id
            FROM node_dependencies AS edge
            JOIN reachable ON edge.node_id = reachable.node_id
            WHERE edge.requirement_id = NEW.requirement_id
        )
        SELECT 1 FROM reachable WHERE node_id = NEW.node_id
    )
    BEGIN
        SELECT RAISE(ABORT, 'dependency cycle detected in Requirement');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS node_dependencies_reject_cycles_update
    BEFORE UPDATE ON node_dependencies
    WHEN EXISTS (
        WITH RECURSIVE reachable(node_id) AS (
            SELECT NEW.depends_on_node_id
            UNION
            SELECT edge.depends_on_node_id
            FROM node_dependencies AS edge
            JOIN reachable ON edge.node_id = reachable.node_id
            WHERE edge.requirement_id = NEW.requirement_id
              AND NOT (
                  edge.requirement_id = OLD.requirement_id
                  AND edge.node_id = OLD.node_id
                  AND edge.depends_on_node_id = OLD.depends_on_node_id
              )
        )
        SELECT 1 FROM reachable WHERE node_id = NEW.node_id
    )
    BEGIN
        SELECT RAISE(ABORT, 'dependency cycle detected in Requirement');
    END
    """,
    """
    CREATE TABLE IF NOT EXISTS attempt_history (
        attempt_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        requirement_id TEXT NOT NULL,
        node_id TEXT NOT NULL,
        ordinal INTEGER NOT NULL CHECK(ordinal >= 1),
        owner_kind TEXT NOT NULL CHECK(owner_kind IN ('worker','agent','human','orchestrator','unknown')),
        owner_id TEXT,
        executor TEXT,
        started_at TEXT,
        lease_expires_at TEXT,
        finished_at TEXT,
        outcome TEXT NOT NULL,
        verdict TEXT,
        permissions_snapshot_json TEXT NOT NULL DEFAULT '[]',
        capabilities_snapshot_json TEXT NOT NULL DEFAULT '[]',
        input_digest TEXT CHECK(input_digest IS NULL OR (
            length(input_digest) = 64 AND input_digest NOT GLOB '*[^0-9a-f]*'
        )),
        previous_attempt_id TEXT,
        session_ref_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL,
        UNIQUE(node_id, ordinal),
        UNIQUE(attempt_id, node_id),
        FOREIGN KEY(task_id, requirement_id) REFERENCES requirements(task_id, requirement_id),
        FOREIGN KEY(requirement_id, node_id) REFERENCES nodes(requirement_id, node_id),
        FOREIGN KEY(previous_attempt_id, node_id) REFERENCES attempt_history(attempt_id, node_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_attempt_history_node ON attempt_history(node_id, ordinal)",
    "CREATE INDEX IF NOT EXISTS idx_attempt_history_task ON attempt_history(task_id, created_at)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_attempt_history_one_live_per_node "
    "ON attempt_history(node_id) WHERE outcome='running'",
    """
    CREATE TRIGGER IF NOT EXISTS attempt_history_validate_sequence_insert
    BEFORE INSERT ON attempt_history
    BEGIN
        SELECT CASE WHEN NEW.ordinal = 1 AND NEW.previous_attempt_id IS NOT NULL
            THEN RAISE(ABORT, 'first AttemptHistory entry cannot have a previous attempt') END;
        SELECT CASE WHEN NEW.ordinal > 1 AND (
            NEW.previous_attempt_id IS NULL
            OR NOT EXISTS (
                SELECT 1 FROM attempt_history AS previous
                WHERE previous.attempt_id = NEW.previous_attempt_id
                  AND previous.node_id = NEW.node_id
                  AND previous.ordinal = NEW.ordinal - 1
            )
        )
            THEN RAISE(ABORT, 'AttemptHistory must link its prior Node attempt') END;
    END
    """,
    """
    CREATE TABLE IF NOT EXISTS result_summaries (
        summary_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        requirement_id TEXT NOT NULL,
        node_id TEXT,
        source_attempt_id TEXT,
        input_version TEXT NOT NULL,
        outcome TEXT NOT NULL,
        verdict TEXT,
        summary TEXT NOT NULL,
        created_at TEXT,
        FOREIGN KEY(task_id, requirement_id) REFERENCES requirements(task_id, requirement_id),
        FOREIGN KEY(requirement_id, node_id) REFERENCES nodes(requirement_id, node_id),
        FOREIGN KEY(source_attempt_id, node_id) REFERENCES attempt_history(attempt_id, node_id),
        CHECK(source_attempt_id IS NULL OR node_id IS NOT NULL)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_result_summaries_node ON result_summaries(node_id, created_at)",
    """
    CREATE TABLE IF NOT EXISTS deliverables (
        deliverable_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        requirement_id TEXT NOT NULL,
        node_id TEXT,
        code_attempt_id TEXT REFERENCES attempt_history(attempt_id),
        deliverable_key TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        required INTEGER NOT NULL DEFAULT 1 CHECK(required IN (0,1)),
        status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','satisfied','waived','blocked')),
        created_at TEXT NOT NULL,
        UNIQUE(requirement_id, deliverable_key),
        FOREIGN KEY(task_id, requirement_id) REFERENCES requirements(task_id, requirement_id),
        FOREIGN KEY(requirement_id, node_id) REFERENCES nodes(requirement_id, node_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_deliverables_task ON deliverables(task_id, requirement_id)",
    """
    CREATE TABLE IF NOT EXISTS artifacts (
        artifact_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(id),
        requirement_id TEXT,
        node_id TEXT,
        attempt_id TEXT,
        name TEXT NOT NULL,
        media_type TEXT,
        size_bytes INTEGER CHECK(size_bytes IS NULL OR size_bytes >= 0),
        sha256 TEXT CHECK(sha256 IS NULL OR (
            length(sha256) = 64 AND sha256 NOT GLOB '*[^0-9a-f]*'
        )),
        uri TEXT,
        legacy INTEGER NOT NULL DEFAULT 0 CHECK(legacy IN (0,1)),
        legacy_payload_json TEXT,
        created_at TEXT,
        FOREIGN KEY(task_id, requirement_id) REFERENCES requirements(task_id, requirement_id),
        FOREIGN KEY(requirement_id, node_id) REFERENCES nodes(requirement_id, node_id),
        FOREIGN KEY(attempt_id, node_id) REFERENCES attempt_history(attempt_id, node_id),
        CHECK(node_id IS NULL OR requirement_id IS NOT NULL),
        CHECK(attempt_id IS NULL OR node_id IS NOT NULL),
        CHECK(legacy = 1 OR (media_type IS NOT NULL AND size_bytes IS NOT NULL AND sha256 IS NOT NULL AND uri IS NOT NULL)),
        CHECK(legacy = 0 OR legacy_payload_json IS NOT NULL)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_artifacts_task ON artifacts(task_id, requirement_id)",
    "CREATE INDEX IF NOT EXISTS idx_artifacts_node_attempt ON artifacts(node_id, attempt_id)",
    "DROP TRIGGER IF EXISTS attempt_history_no_update",
    """
    CREATE TRIGGER IF NOT EXISTS attempt_history_no_update
    BEFORE UPDATE ON attempt_history
    WHEN OLD.outcome != 'running'
      OR NEW.attempt_id != OLD.attempt_id
      OR NEW.task_id != OLD.task_id
      OR NEW.requirement_id != OLD.requirement_id
      OR NEW.node_id != OLD.node_id
      OR NEW.ordinal != OLD.ordinal
      OR NEW.owner_kind != OLD.owner_kind
      OR NEW.owner_id IS NOT OLD.owner_id
      OR NEW.executor IS NOT OLD.executor
      OR NEW.started_at IS NOT OLD.started_at
      OR NEW.permissions_snapshot_json != OLD.permissions_snapshot_json
      OR NEW.capabilities_snapshot_json != OLD.capabilities_snapshot_json
      OR NEW.input_digest IS NOT OLD.input_digest
      OR NEW.previous_attempt_id IS NOT OLD.previous_attempt_id
      OR (
          NEW.session_ref_json != OLD.session_ref_json
          AND (
              NEW.outcome = 'running'
              OR json_type(NEW.session_ref_json, '$.execution_session_ref') IS NULL
              OR json_remove(NEW.session_ref_json, '$.execution_session_ref')
                 != json_remove(OLD.session_ref_json, '$.execution_session_ref')
          )
      )
      OR NEW.created_at != OLD.created_at
      OR (
          NEW.outcome = 'running'
          AND (
              NEW.lease_expires_at IS OLD.lease_expires_at
              OR NEW.finished_at IS NOT OLD.finished_at
              OR NEW.verdict IS NOT OLD.verdict
          )
      )
      OR (
          NEW.outcome != 'running'
          AND (
              NEW.lease_expires_at IS NOT OLD.lease_expires_at
              OR NEW.finished_at IS NULL
          )
      )
    BEGIN
        SELECT RAISE(ABORT, 'attempt_history only permits lease renewal and one running-to-finished update');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS attempt_history_no_delete
    BEFORE DELETE ON attempt_history
    BEGIN
        SELECT RAISE(ABORT, 'attempt_history is append-only');
    END
    """,
)


def initialize_requirement_graph_schema(conn: sqlite3.Connection) -> None:
    """Install additive v2 graph tables without reading or rewriting task rows."""
    # Refresh these bounded admission triggers on upgraded databases. Their
    # checks apply to new writes and leave already persisted graph snapshots
    # readable under the broader compatibility model limits.
    for trigger in (
        "requirements_validate_depth_update",
        "nodes_validate_depth_and_limits",
        "nodes_validate_depth_and_limits_update",
    ):
        conn.execute(f"DROP TRIGGER IF EXISTS {trigger}")
    for statement in _STATEMENTS:
        conn.execute(statement)
    # Old sealed graphs retain their manifests and attempt history. Auto infers
    # the input from the dependency graph for future claims, including old rows.
    node_columns = {row[1] for row in conn.execute("PRAGMA table_info(nodes)")}
    if "split_retry_policy" not in node_columns:
        conn.execute(
            "ALTER TABLE nodes ADD COLUMN split_retry_policy INTEGER NOT NULL DEFAULT 0 "
            "CHECK(split_retry_policy IN (0,1))"
        )
    if "workspace_policy" not in node_columns:
        conn.execute("ALTER TABLE nodes ADD COLUMN workspace_policy TEXT NOT NULL DEFAULT 'auto' "
                     "CHECK(workspace_policy IN ('auto','isolated_checkout','none'))")
    if "code_input_json" not in node_columns:
        conn.execute("""ALTER TABLE nodes ADD COLUMN code_input_json TEXT NOT NULL DEFAULT '"auto"'
                     CHECK(json_valid(code_input_json))""")
    if "code_output" not in node_columns:
        conn.execute("ALTER TABLE nodes ADD COLUMN code_output TEXT NOT NULL DEFAULT 'auto' "
                     "CHECK(code_output IN ('auto','none'))")
    if "code_attempt_id" not in {row[1] for row in conn.execute("PRAGMA table_info(deliverables)")}:
        conn.execute("ALTER TABLE deliverables ADD COLUMN code_attempt_id TEXT "
                     "REFERENCES attempt_history(attempt_id)")
