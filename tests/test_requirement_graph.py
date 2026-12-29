from __future__ import annotations

import copy
import json
import sqlite3
from pathlib import Path

import pytest
from pydantic import ValidationError

from server.db import Database
from server.requirement_graph_shadow import (
    map_legacy_task_to_requirement_graph,
    project_task_status,
)
from shared.models import TaskCreate
from shared.requirement_graph import (
    Artifact,
    DependencyEdge,
    Node,
    Requirement,
    RequirementGraph,
    RequirementNodeSpec,
    canonical_json,
    manifest_digest,
)
from shared.requirement_templates import (
    LEGACY_WORKFLOW_TEMPLATE_MAP,
    REQUIREMENT_TEMPLATES,
)


FIXTURE = Path(__file__).parent / "fixtures" / "requirement_graph_v2_legacy_parity.json"
GRAPH_TABLES = {
    "requirements",
    "nodes",
    "node_dependencies",
    "attempt_history",
    "result_summaries",
    "deliverables",
    "artifacts",
}


def _fixture() -> dict:
    return json.loads(FIXTURE.read_text())


def _task_from_case(data: dict, case: dict) -> dict:
    task = {
        key: value
        for key, value in case.items()
        if key not in {"case_id", "workflow", "plan_ref", "expected", "task_id"}
    }
    task["id"] = case["task_id"]
    task["plan"] = data["workflows"][case["plan_ref"]]
    return task


def _graph_parity_snapshot(graph: RequirementGraph) -> dict:
    node_keys = {node.node_id: node.node_key for node in graph.nodes}
    return {
        "projected_status": project_task_status(graph).value,
        "requirement_status": graph.requirements[0].status,
        "manifest_sha256": graph.requirements[0].manifest_sha256,
        "permission_ceiling_snapshot": graph.requirements[0].permission_ceiling_snapshot,
        "nodes": [
            {
                "node_key": node.node_key,
                "status": node.status,
                "kind": node.kind,
                "execution_mode": node.execution_mode,
                "depends_on": [node_keys.get(item, item) for item in node.depends_on],
                "permission_mode": node.permission_mode,
                "required_gate": node.required_gate,
                "required_permissions": node.required_permissions,
                "required_capabilities": node.required_capabilities,
                "session_permissions_max": node.session_permissions_max,
                "on_reject": (
                    "needs_human" if node.on_reject == "needs_human"
                    else node_keys.get(node.on_reject, node.on_reject)
                ),
                "legacy_on_reject": node.legacy_stage_config.get("on_reject"),
            }
            for node in graph.nodes
        ],
        "attempts": [
            {
                "attempt_id": attempt.attempt_id,
                "node_key": node_keys[attempt.node_id],
                "ordinal": attempt.ordinal,
                "previous_attempt_id": attempt.previous_attempt_id,
                "outcome": attempt.outcome,
                "verdict": attempt.verdict,
                "input_digest": attempt.input_digest,
            }
            for attempt in graph.attempt_history
        ],
        "summaries": [
            {
                "summary_id": summary.summary_id,
                "attempt_id": summary.source_attempt_id,
                "summary": summary.summary,
                "outcome": summary.outcome,
                "verdict": summary.verdict,
            }
            for summary in graph.result_summaries
        ],
        "artifacts": [
            {
                "artifact_id": artifact.artifact_id,
                "name": artifact.name,
                "owner": "root" if artifact.node_id is None else node_keys[artifact.node_id],
                "attempt_id": artifact.attempt_id,
                "legacy_payload": artifact.legacy_payload,
            }
            for artifact in graph.artifacts
        ],
        "mapping_warnings": graph.mapping_warnings,
    }


@pytest.mark.parametrize("model", [Node, RequirementNodeSpec])
def test_non_code_output_cannot_promise_a_code_delivery(model):
    fields = {
        "node_key": "report", "permission_mode": "workspace-write",
        "required_permissions": ["code.write"], "session_permissions_max": ["code.write"],
        "code_output": "none", "require_code_delivery": True,
    }
    if model is Node:
        fields.update(node_id="report", task_id="T-1", requirement_id="req:T-1")
    with pytest.raises(ValidationError, match="code_output=none cannot require code delivery"):
        model.model_validate(fields)


@pytest.mark.parametrize("case_index", range(14))
def test_frozen_legacy_workflow_status_and_artifact_parity(case_index: int) -> None:
    data = _fixture()
    case = data["cases"][case_index]
    task = _task_from_case(data, case)
    original = copy.deepcopy(task)

    graph = map_legacy_task_to_requirement_graph(task)

    assert task == original
    assert _graph_parity_snapshot(graph) == case["expected"]
    assert project_task_status(graph).value == case["status"]


def test_frozen_fixtures_cover_every_legacy_workflow_and_task_status() -> None:
    data = _fixture()
    assert data["source_baseline"] == "cdddac47414beb14a88a4d728904806e0cd00daa"
    assert set(data["workflows"]) == {
        "simple", "research", "adviser", "dev_review", "design_first", "bug_ui",
    }
    assert {case["status"] for case in data["cases"]} == {
        "draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled",
    }
    assert len(data["cases"]) == 14


def test_legacy_workflows_map_to_versioned_v2_templates_without_rewriting_plans() -> None:
    expected = {
        "simple": "quick_fix",
        "bug_ui": "quick_fix",
        "dev_review": "feature",
        "design_first": "feature",
        "research": "research",
        "adviser": "research",
    }
    assert dict(LEGACY_WORKFLOW_TEMPLATE_MAP) == expected
    assert set(REQUIREMENT_TEMPLATES) == {"quick_fix", "feature", "release", "research"}
    assert REQUIREMENT_TEMPLATES["release"].legacy_workflows == ()

    data = _fixture()
    for workflow, template_key in expected.items():
        case = next(case for case in data["cases"] if case["workflow"] == workflow)
        task = _task_from_case(data, case)
        original_plan = copy.deepcopy(task["plan"])
        graph = map_legacy_task_to_requirement_graph(task)
        assert graph.requirements[0].template_key == template_key
        assert graph.requirements[0].template_revision == 1
        assert graph.requirements[0].manifest["plan"] == original_plan
        assert task["plan"] == original_plan


def test_unknown_legacy_workflow_fails_closed_instead_of_guessing_a_template() -> None:
    data = _fixture()
    task = _task_from_case(data, data["cases"][0])
    task["workflow_type"] = "unreviewed_workflow"
    with pytest.raises(ValueError, match="has no v2 template mapping"):
        map_legacy_task_to_requirement_graph(task)


def test_mapper_supports_frozen_legacy_plan_fallback_without_persisting() -> None:
    data = _fixture()
    case = next(case for case in data["cases"] if case["case_id"] == "simple-queued-root-artifact")
    task = _task_from_case(data, case)
    task.pop("plan")
    task.update(required_capabilities=[], include_review=False, stage_executor="codex", model=None, effort=None)

    graph = map_legacy_task_to_requirement_graph(task)

    assert graph.requirements[0].manifest["plan"]["legacy"] is True
    assert project_task_status(graph).value == "queued"
    assert graph.artifacts[0].node_id is None


def test_mapper_rejects_unmapped_current_stage_instead_of_guessing() -> None:
    data = _fixture()
    task = _task_from_case(data, data["cases"][0])
    task["current_stage"] = "not-in-plan"
    with pytest.raises(ValueError, match="absent from the frozen plan"):
        map_legacy_task_to_requirement_graph(task)


def _requirement(task_id: str, requirement_id: str, *, depth: int = 0,
                 parent_requirement_id: str | None = None,
                 parent_node_id: str | None = None) -> Requirement:
    manifest = {"task_id": task_id, "requirement_id": requirement_id}
    return Requirement(
        requirement_id=requirement_id,
        task_id=task_id,
        parent_requirement_id=parent_requirement_id,
        parent_node_id=parent_node_id,
        depth=depth,
        manifest=manifest,
        manifest_sha256=manifest_digest(manifest),
        created_at="2026-12-17T00:00:00+00:00",
    )


def _node(task_id: str, requirement_id: str, key: str, *, depends_on=(),
          can_expand: bool = False, permissions=()) -> Node:
    return Node(
        node_id=f"node:{requirement_id}:{key}",
        task_id=task_id,
        requirement_id=requirement_id,
        node_key=key,
        kind="agent",
        execution_mode="auto",
        status="pending",
        depends_on=list(depends_on),
        can_expand=can_expand,
        permission_mode="readonly",
        required_permissions=list(permissions),
        session_permissions_max=list(permissions),
    )


def _graph_with_counts(root_count: int, child_count: int, *, stored=False) -> RequirementGraph:
    task_id = "T-counts"
    root_id = "requirement:root"
    parent = _node(task_id, root_id, "expand", can_expand=True)
    root_nodes = [parent, *[
        _node(task_id, root_id, f"root-{index}")
        for index in range(root_count - 1)
    ]]
    requirements = [_requirement(task_id, root_id)]
    nodes = list(root_nodes)
    if child_count:
        child_id = "requirement:child"
        requirements.append(_requirement(
            task_id,
            child_id,
            depth=1,
            parent_requirement_id=root_id,
            parent_node_id=parent.node_id,
        ))
        nodes.extend(_node(task_id, child_id, f"child-{index}") for index in range(child_count))
    dependencies = [
        DependencyEdge(
            requirement_id=node.requirement_id,
            node_id=node.node_id,
            depends_on_node_id=dependency,
        )
        for node in nodes
        for dependency in node.depends_on
    ]
    return RequirementGraph.model_validate(
        dict(requirements=requirements, nodes=nodes, dependencies=dependencies),
        context={"stored_graph": stored},
    )


def test_permission_mode_requires_matching_node_permissions() -> None:
    with pytest.raises(ValidationError, match="readonly Nodes cannot require code.write or code.push"):
        RequirementNodeSpec(
            node_key="readonly-write",
            permission_mode="readonly",
            required_permissions=["code.write"],
            session_permissions_max=["code.write"],
        )
    with pytest.raises(ValidationError, match="workspace-write Nodes must require code.write"):
        RequirementNodeSpec(
            node_key="write-without-grant",
            permission_mode="workspace-write",
            required_permissions=["code.read"],
            session_permissions_max=["code.read"],
        )
    with pytest.raises(ValidationError, match="workspace-write Nodes must require code.write"):
        Node(
            node_id="node:T-1:write-without-grant",
            task_id="T-1",
            requirement_id="req:T-1",
            node_key="write-without-grant",
            permission_mode="workspace-write",
            required_permissions=["code.read"],
            session_permissions_max=["code.read"],
        )


def test_depth_zero_one_child_limit_and_total_node_limit() -> None:
    assert len(_graph_with_counts(80, 20, stored=True).nodes) == 100
    assert len(_graph_with_counts(52, 8).nodes) == 60
    with pytest.raises(ValidationError, match="at most 8 Nodes"):
        _graph_with_counts(1, 9)
    with pytest.raises(ValidationError, match="at most 60 Nodes"):
        _graph_with_counts(53, 8)


def test_cycle_detection_is_scoped_to_sibling_nodes() -> None:
    task_id = "T-cycle"
    requirement_id = "requirement:root"
    first_id = f"node:{requirement_id}:first"
    second_id = f"node:{requirement_id}:second"
    first_fields = _node(task_id, requirement_id, "first").model_dump()
    first_fields["depends_on"] = [second_id]
    first = Node(**first_fields)
    second_fields = _node(task_id, requirement_id, "second").model_dump()
    second_fields["depends_on"] = [first_id]
    second = Node(**second_fields)
    edges = [
        DependencyEdge(requirement_id=requirement_id, node_id=first_id, depends_on_node_id=second_id),
        DependencyEdge(requirement_id=requirement_id, node_id=second_id, depends_on_node_id=first_id),
    ]
    with pytest.raises(ValidationError, match="dependency cycle detected"):
        RequirementGraph(
            requirements=[_requirement(task_id, requirement_id)],
            nodes=[first, second],
            dependencies=edges,
        )


def test_expansion_is_root_agent_only_and_child_dependencies_cannot_cross_layers() -> None:
    task_id = "T-layer"
    root_id = "requirement:root"
    child_id = "requirement:child"
    parent = _node(task_id, root_id, "expand", can_expand=True)
    child_node = _node(task_id, child_id, "child")
    child_req = _requirement(
        task_id, child_id, depth=1, parent_requirement_id=root_id, parent_node_id=parent.node_id,
    )
    root_req = _requirement(task_id, root_id)

    child_expand_fields = child_node.model_dump()
    child_expand_fields["can_expand"] = True
    child_expand = Node(**child_expand_fields)
    with pytest.raises(ValidationError, match="depth-1 Nodes cannot expand"):
        RequirementGraph(
            requirements=[root_req, child_req],
            nodes=[parent, child_expand],
            dependencies=[],
        )
    cross_parent_fields = parent.model_dump()
    cross_parent_fields["depends_on"] = [child_node.node_id]
    cross_parent = Node(**cross_parent_fields)
    with pytest.raises(ValidationError, match="same Requirement"):
        RequirementGraph(
            requirements=[root_req, child_req],
            nodes=[cross_parent, child_node],
            dependencies=[DependencyEdge(
                requirement_id=root_id,
                node_id=cross_parent.node_id,
                depends_on_node_id=child_node.node_id,
            )],
        )
    with pytest.raises(ValidationError):
        Requirement(
            requirement_id="depth-two",
            task_id=task_id,
            parent_requirement_id=child_id,
            parent_node_id=child_node.node_id,
            depth=2,
            manifest={},
            manifest_sha256=manifest_digest({}),
            created_at="2026-12-17T00:00:00+00:00",
        )


def test_one_expandable_node_owns_at_most_one_child_requirement() -> None:
    graph = _graph_with_counts(1, 1)
    child = graph.requirements[1]
    duplicate_child = child.model_copy(update={"requirement_id": "requirement:second-child"})
    extra_node = _node("T-counts", "requirement:second-child", "extra-child")
    with pytest.raises(ValidationError, match="at most one child Requirement"):
        RequirementGraph(
            requirements=[*graph.requirements, duplicate_child],
            nodes=[*graph.nodes, extra_node],
            dependencies=[],
        )


def test_artifact_contract_distinguishes_verified_and_legacy_metadata() -> None:
    with pytest.raises(ValidationError, match="non-legacy Artifact requires"):
        Artifact(artifact_id="bad", task_id="T", name="report.pdf")
    legacy = Artifact(
        artifact_id="legacy",
        task_id="T",
        name="branch_name",
        legacy=True,
        legacy_payload="agent/T",
    )
    assert legacy.sha256 is None


def test_sqlite_schema_is_additive_and_does_not_claim_legacy_tasks(stack) -> None:
    task = stack.engine.create_task(TaskCreate(title="shadow only", draft=True))
    before = stack.db.get_task(task["id"])
    names = {
        row["name"]
        for row in stack.db.query_all("SELECT name FROM sqlite_master WHERE type='table'")
    }
    assert GRAPH_TABLES <= names
    assert stack.db.query_all("SELECT * FROM requirements") == []
    assert stack.db.query_all("SELECT * FROM nodes") == []
    assert stack.db.get_task(task["id"]) == before


def test_existing_database_upgrade_adds_graph_tables_without_changing_tasks(settings) -> None:
    from server.notifier.console import ConsoleEmailProvider
    from server.notifier.dispatcher import NotificationDispatcher
    from server.engine import TaskEngine

    db = Database(settings.db_path)
    notifier = NotificationDispatcher(db, settings, ConsoleEmailProvider())
    task = TaskEngine(db, settings, notifier).create_task(TaskCreate(title="pre-v2 task", draft=True))
    before = db.get_task(task["id"])
    with db.transaction() as conn:
        for table in (
            "artifacts", "deliverables", "result_summaries", "attempt_history",
            "node_dependencies", "nodes", "requirements",
        ):
            conn.execute(f"DROP TABLE {table}")
    db.close()

    upgraded = Database(settings.db_path)
    try:
        names = {
            row["name"]
            for row in upgraded.query_all("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert GRAPH_TABLES <= names
        assert upgraded.get_task(task["id"]) == before
        assert upgraded.query_all("SELECT * FROM requirements") == []
    finally:
        upgraded.close()


def test_attempt_history_rows_are_append_only(stack) -> None:
    task = stack.engine.create_task(TaskCreate(title="attempt audit", draft=True))
    graph = map_legacy_task_to_requirement_graph(task)
    requirement = graph.requirements[0]
    node = graph.nodes[0]
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements (requirement_id, task_id, depth, schema_version, manifest_json, "
            "manifest_sha256, status, permission_ceiling_snapshot_json, created_at) "
            "VALUES (?, ?, 0, 2, ?, ?, 'draft', ?, ?)",
            (requirement.requirement_id, task["id"], canonical_json(requirement.manifest),
             requirement.manifest_sha256, canonical_json(requirement.permission_ceiling_snapshot),
             requirement.created_at),
        )
        conn.execute(
            "INSERT INTO nodes (node_id, task_id, requirement_id, node_key, instruction, acceptance, "
            "kind, execution_mode, status, can_expand, permission_mode, required_permissions_json, "
            "required_capabilities_json, session_permissions_max_json, require_code_delivery, "
            "require_verdict, required_gate, on_reject, max_reject_rounds, legacy_stage_config_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (node.node_id, node.task_id, node.requirement_id, node.node_key, node.instruction, node.acceptance,
             node.kind, node.execution_mode, node.status, int(node.can_expand), node.permission_mode,
             canonical_json(node.required_permissions), canonical_json(node.required_capabilities),
             canonical_json(node.session_permissions_max), int(node.require_code_delivery),
             int(node.require_verdict), int(node.required_gate), node.on_reject,
             node.max_reject_rounds, canonical_json(node.legacy_stage_config)),
        )
        conn.execute(
            "INSERT INTO attempt_history (attempt_id, task_id, requirement_id, node_id, ordinal, owner_kind, "
            "outcome, lease_expires_at, created_at) VALUES (?, ?, ?, ?, 1, 'unknown', 'running', ?, ?)",
            ("append-only-attempt", task["id"], requirement.requirement_id, node.node_id,
             "2026-12-17T00:01:00+00:00", requirement.created_at),
        )

    # A running attempt receives one terminal result update. Later attempts use
    # new rows, and finished history cannot be revised or removed.
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE attempt_history SET lease_expires_at=? WHERE attempt_id='append-only-attempt'",
            ("2026-12-17T00:02:00+00:00",),
        )
    with pytest.raises(sqlite3.IntegrityError, match="lease renewal"):
        with stack.db.transaction() as conn:
            conn.execute(
                "UPDATE attempt_history SET lease_expires_at=? WHERE attempt_id='append-only-attempt'",
                ("2026-12-17T00:02:00+00:00",),
            )
    with pytest.raises(sqlite3.IntegrityError, match="lease renewal"):
        with stack.db.transaction() as conn:
            conn.execute(
                "UPDATE attempt_history SET permissions_snapshot_json='[\"code.read\"]' "
                "WHERE attempt_id='append-only-attempt'",
            )
    with stack.db.transaction() as conn:
        conn.execute(
            "UPDATE attempt_history SET outcome='completed', finished_at=? "
            "WHERE attempt_id='append-only-attempt'",
            (requirement.created_at,),
        )
    with pytest.raises(sqlite3.IntegrityError, match="running-to-finished"):
        with stack.db.transaction() as conn:
            conn.execute("UPDATE attempt_history SET outcome='failed' WHERE attempt_id='append-only-attempt'")
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        with stack.db.transaction() as conn:
            conn.execute("DELETE FROM attempt_history WHERE attempt_id='append-only-attempt'")
    assert stack.db.query_one(
        "SELECT outcome FROM attempt_history WHERE attempt_id='append-only-attempt'"
    )["outcome"] == "completed"
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO attempt_history (attempt_id, task_id, requirement_id, node_id, ordinal, owner_kind, "
            "outcome, previous_attempt_id, created_at) VALUES (?, ?, ?, ?, 2, 'unknown', 'running', ?, ?)",
            ("append-only-attempt-2", task["id"], requirement.requirement_id,
             node.node_id, "append-only-attempt", requirement.created_at),
        )
    with pytest.raises(sqlite3.IntegrityError, match="prior Node attempt"):
        with stack.db.transaction() as conn:
            conn.execute(
                "INSERT INTO attempt_history (attempt_id, task_id, requirement_id, node_id, ordinal, owner_kind, "
                "outcome, previous_attempt_id, created_at) VALUES (?, ?, ?, ?, 3, 'unknown', 'running', ?, ?)",
                ("append-only-attempt-3", task["id"], requirement.requirement_id,
                 node.node_id, "append-only-attempt", requirement.created_at),
            )


def _insert_requirement(stack, *, task_id: str, requirement_id: str,
                        parent_requirement_id: str | None = None,
                        parent_node_id: str | None = None, depth: int = 0) -> None:
    manifest = {"task_id": task_id, "requirement_id": requirement_id}
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO requirements (requirement_id, task_id, parent_requirement_id, parent_node_id, "
            "depth, schema_version, manifest_json, manifest_sha256, status, "
            "permission_ceiling_snapshot_json, created_at) VALUES (?, ?, ?, ?, ?, 2, ?, ?, 'draft', '[]', ?)",
            (requirement_id, task_id, parent_requirement_id, parent_node_id, depth,
             canonical_json(manifest), manifest_digest(manifest), "2026-12-17T00:00:00+00:00"),
        )


def _insert_node(stack, *, task_id: str, requirement_id: str, node_id: str,
                 node_key: str, can_expand: bool = False, depth: int = 0) -> None:
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO nodes (node_id, task_id, requirement_id, node_key, kind, execution_mode, status, "
            "can_expand, permission_mode, required_permissions_json, required_capabilities_json, "
            "session_permissions_max_json, require_code_delivery, require_verdict, required_gate, "
            "max_reject_rounds, legacy_stage_config_json) VALUES (?, ?, ?, ?, 'agent', 'auto', 'pending', "
            "?, 'readonly', '[]', '[]', '[]', 0, 0, 0, 2, '{}')",
            (node_id, task_id, requirement_id, node_key, int(can_expand)),
        )


def test_sqlite_sibling_cycle_trigger_and_shared_node_limit(stack) -> None:
    task = stack.engine.create_task(TaskCreate(title="sql graph guards", draft=True))
    root_id = "sql-requirement-root"
    _insert_requirement(stack, task_id=task["id"], requirement_id=root_id)
    node_ids = [f"sql-node-{index}" for index in range(60)]
    for index, node_id in enumerate(node_ids):
        _insert_node(
            stack,
            task_id=task["id"],
            requirement_id=root_id,
            node_id=node_id,
            node_key=f"node-{index}",
            can_expand=index == 0,
        )
    with stack.db.transaction() as conn:
        conn.execute(
            "INSERT INTO node_dependencies (requirement_id, node_id, depends_on_node_id, created_at) "
            "VALUES (?, ?, ?, ?)",
            (root_id, node_ids[1], node_ids[0], "2026-12-17T00:00:00+00:00"),
        )
        conn.execute(
            "INSERT INTO node_dependencies (requirement_id, node_id, depends_on_node_id, created_at) "
            "VALUES (?, ?, ?, ?)",
            (root_id, node_ids[2], node_ids[1], "2026-12-17T00:00:00+00:00"),
        )
    with pytest.raises(sqlite3.IntegrityError, match="dependency cycle detected"):
        with stack.db.transaction() as conn:
            conn.execute(
                "INSERT INTO node_dependencies (requirement_id, node_id, depends_on_node_id, created_at) "
                "VALUES (?, ?, ?, ?)",
                (root_id, node_ids[0], node_ids[2], "2026-12-17T00:00:00+00:00"),
            )
    with pytest.raises(sqlite3.IntegrityError, match="at most 60 Nodes"):
        _insert_node(
            stack, task_id=task["id"], requirement_id=root_id,
            node_id="sql-node-over-limit", node_key="over-limit",
        )
    other_task = stack.engine.create_task(TaskCreate(title="independent graph", draft=True))
    other_root = "sql-independent-root"
    _insert_requirement(stack, task_id=other_task["id"], requirement_id=other_root)
    _insert_node(
        stack,
        task_id=other_task["id"],
        requirement_id=other_root,
        node_id="sql-independent-node",
        node_key="independent",
    )


def test_sqlite_child_requirement_limit_and_parent_guards(stack) -> None:
    task = stack.engine.create_task(TaskCreate(title="sql child graph guards", draft=True))
    root_id, child_id = "sql-child-root", "sql-child-requirement"
    _insert_requirement(stack, task_id=task["id"], requirement_id=root_id)
    parent_id = "sql-child-parent"
    _insert_node(
        stack,
        task_id=task["id"],
        requirement_id=root_id,
        node_id=parent_id,
        node_key="expand",
        can_expand=True,
    )
    _insert_requirement(
        stack,
        task_id=task["id"],
        requirement_id=child_id,
        parent_requirement_id=root_id,
        parent_node_id=parent_id,
        depth=1,
    )
    for index in range(8):
        _insert_node(
            stack,
            task_id=task["id"],
            requirement_id=child_id,
            node_id=f"sql-child-{index}",
            node_key=f"child-{index}",
            depth=1,
        )
    with pytest.raises(sqlite3.IntegrityError, match="at most 8 Nodes"):
        _insert_node(
            stack,
            task_id=task["id"],
            requirement_id=child_id,
            node_id="sql-child-over-limit",
            node_key="child-over-limit",
            depth=1,
        )

    second_task = stack.engine.create_task(TaskCreate(title="sql parent rejection", draft=True))
    second_root = "sql-parent-rejection-root"
    _insert_requirement(stack, task_id=second_task["id"], requirement_id=second_root)
    _insert_node(
        stack,
        task_id=second_task["id"],
        requirement_id=second_root,
        node_id="sql-parent-not-expandable",
        node_key="regular",
    )
    with pytest.raises(sqlite3.IntegrityError, match="expandable agent Node"):
        _insert_requirement(
            stack,
            task_id=second_task["id"],
            requirement_id="sql-parent-rejection-child",
            parent_requirement_id=second_root,
            parent_node_id="sql-parent-not-expandable",
            depth=1,
        )
    with pytest.raises(sqlite3.IntegrityError, match="invalidate an expandable parent"):
        with stack.db.transaction() as conn:
            conn.execute(
                "UPDATE nodes SET can_expand=0 WHERE node_id=?",
                (parent_id,),
            )
