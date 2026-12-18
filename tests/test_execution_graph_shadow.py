"""Versioned graph schema and read-only legacy parity tests."""

from __future__ import annotations

import json
import sqlite3
from copy import deepcopy
from pathlib import Path

import pytest
from pydantic import ValidationError

from server.db import Database
from server.execution_graph_shadow import observe_task_shadow
from shared.execution_graph import (
    DependencyEdge,
    ExecutionGraphSnapshot,
    ExecutionNodeStatus,
    ExecutionPlan,
    ExecutionPlanStatus,
    NodeAttemptOutcome,
    topological_order,
)
from shared.legacy_graph import (
    canonical_json_sha256,
    map_legacy_task_to_graph,
    observe_legacy_task,
    project_task_status,
)
from shared.models import TaskCreate, TaskStatus


FIXTURE_PATH = Path(__file__).parent / "fixtures" / "execution_graph" / "frozen_workflows.json"
FROZEN_WORKFLOWS = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def _node_key_map(graph: ExecutionGraphSnapshot) -> dict[str, str]:
    return {node.node_id: node.node_key for node in graph.nodes}


def _edge_keys(graph: ExecutionGraphSnapshot) -> list[tuple[str, str]]:
    keys = _node_key_map(graph)
    return [(keys[edge.from_node_id], keys[edge.to_node_id]) for edge in graph.edges]


@pytest.mark.parametrize("workflow", sorted(FROZEN_WORKFLOWS))
def test_every_frozen_workflow_maps_to_the_recorded_stage_chain(workflow):
    frozen = FROZEN_WORKFLOWS[workflow]
    task = deepcopy(frozen["task"])
    before = deepcopy(task)

    observation = observe_legacy_task(task)
    graph = observation.graph
    expected = frozen["expected"]

    assert task == before
    assert graph.schema_version == 1
    assert graph.plan.schema_version == 1
    assert graph.plan.source_preset == workflow
    assert graph.plan.manifest_sha256 == expected["manifest_sha256"]
    assert [node.node_key for node in graph.nodes] == expected["node_keys"]
    assert _edge_keys(graph) == [tuple(edge) for edge in expected["edge_keys"]]
    assert [
        _node_key_map(graph)[node_id]
        for node_id in topological_order(graph.nodes, graph.edges)
    ] == expected["topological_order"]
    assert [node.source_stage_snapshot for node in graph.nodes] == task["plan"]["stages"]
    assert observation.source_task_status == expected["source_status"]
    assert observation.projected_task_status == expected["projected_status"]
    assert observation.status_parity is expected["status_parity"]
    assert observation.task_artifact_parity is expected["task_artifact_parity"]
    assert observation.stage_artifact_parity is expected["stage_artifact_parity"]
    assert observation.artifact_parity is expected["artifact_parity"]
    assert graph.artifact_refs[0].owner_attribution == "root_aggregate"
    assert graph.artifact_refs[0].node_id is None
    assert graph.artifact_refs[0].attempt_id is None
    assert "task_artifact_node_attribution_unknown" in {item.code for item in graph.unknowns}
    assert observation.mode == "shadow_only"
    assert observation.execution_authority == "legacy_task_stage"
    assert observe_legacy_task(task).model_dump(mode="json") == observation.model_dump(mode="json")


@pytest.mark.parametrize(
    ("status", "history", "expected"),
    [
        ("draft", [], "draft"),
        ("queued", [], "queued"),
        ("running", [{"stage": "execute", "attempt_id": "a-running", "outcome": "running"}], "running"),
        ("blocked", [{"stage": "execute", "attempt_id": "a-blocked", "outcome": "blocked"}], "blocked"),
        ("in_review", [{"stage": "execute", "attempt_id": "a-done", "outcome": "completed"}], "in_review"),
        ("done", [{"stage": "execute", "attempt_id": "a-done", "outcome": "completed"}], "done"),
        ("failed", [{"stage": "execute", "attempt_id": "a-failed", "outcome": "failed"}], "failed"),
        ("cancelled", [{"stage": "execute", "attempt_id": "a-cancelled", "outcome": "cancelled"}], "cancelled"),
    ],
)
def test_status_projector_matches_legacy_root_status(status, history, expected):
    task = deepcopy(FROZEN_WORKFLOWS["simple"]["task"])
    task.update(status=status, stage_history=history)
    if status == "running":
        task["stage_history"][0].update(worker_id="worker-1", executor="codex")
        task["session_refs"] = {"execute": {"claim_id": "a-running", "worker_id": "worker-1", "executor": "codex"}}
        task["locked_by_worker_id"] = "worker-1"
        task["lease_expires_at"] = "2026-12-18T01:00:00+00:00"

    observation = observe_legacy_task(task)
    assert observation.projected_task_status == expected
    assert observation.status_parity is True
    assert project_task_status(observation.graph) == TaskStatus(expected)
    if history:
        assert len(observation.graph.attempts) == 1
        assert observation.graph.attempts[0].legacy_outcome == history[0]["outcome"]
    if status == "running":
        assert observation.graph.attempts[0].lease_expires_at == task["lease_expires_at"]


def test_human_gate_and_running_session_refs_preserve_safe_ownership():
    gate_task = deepcopy(FROZEN_WORKFLOWS["design_first"]["task"])
    gate_task.update(
        status="in_review",
        current_stage="design_review",
        stage_history=[{"stage": "design", "attempt_id": "design-1", "outcome": "completed"}],
    )
    gate = observe_legacy_task(gate_task)
    gate_nodes = {node.node_key: node for node in gate.graph.nodes}
    assert gate.status_parity is True
    assert gate_nodes["design"].status == ExecutionNodeStatus.SUCCEEDED
    assert gate_nodes["design_review"].status == ExecutionNodeStatus.IN_REVIEW

    running_task = deepcopy(FROZEN_WORKFLOWS["simple"]["task"])
    running_task.update(
        status="running",
        current_stage="execute",
        stage_history=[],
        session_refs={"execute": {"claim_id": "session-claim", "worker_id": "worker-9", "executor": "codex"}},
        locked_by_worker_id="worker-9",
        lease_expires_at="2026-12-18T01:30:00+00:00",
    )
    running = observe_legacy_task(running_task)
    assert running.status_parity is True
    assert len(running.graph.attempts) == 1
    assert running.graph.attempts[0].attempt_id == "session-claim"
    assert running.graph.attempts[0].synthetic is True
    assert running.graph.attempts[0].lease_expires_at == running_task["lease_expires_at"]
    assert "active_attempt_synthesized_from_session_ref" in {item.code for item in running.graph.unknowns}


def test_review_rework_keeps_chain_acyclic_and_artifacts_attributed_to_attempts():
    task = deepcopy(FROZEN_WORKFLOWS["dev_review"]["task"])
    task.update(
        status="queued",
        current_stage="dev",
        stage_history=[
            {
                "stage": "dev",
                "attempt_id": "attempt-dev-1",
                "outcome": "completed",
                "artifacts": {"commit_sha": "abc123"},
            },
            {
                "stage": "review",
                "attempt_id": "attempt-review-1",
                "outcome": "rejected",
                "verdict": "changes_requested",
                "artifacts": {"review_notes": "revise implementation"},
            },
        ],
        artifacts={"commit_sha": "abc123", "review_notes": "revise implementation"},
    )

    observation = observe_legacy_task(task)
    graph = observation.graph
    nodes = {node.node_key: node for node in graph.nodes}

    assert observation.status_parity is True
    assert observation.artifact_parity is True
    assert len(graph.edges) == 1
    assert _edge_keys(graph) == [("dev", "review")]
    assert nodes["dev"].status == ExecutionNodeStatus.READY
    assert nodes["review"].status == ExecutionNodeStatus.STALE
    assert [attempt.attempt_id for attempt in graph.attempts] == ["attempt-dev-1", "attempt-review-1"]
    assert graph.attempts[0].outcome == NodeAttemptOutcome.SUCCEEDED
    assert graph.attempts[1].outcome == NodeAttemptOutcome.REJECTED
    attributed = [ref for ref in graph.artifact_refs if ref.source_kind == "stage_attempt"]
    assert [(ref.node_id, ref.attempt_id, ref.payload) for ref in attributed] == [
        (nodes["dev"].node_id, "attempt-dev-1", {"commit_sha": "abc123"}),
        (nodes["review"].node_id, "attempt-review-1", {"review_notes": "revise implementation"}),
    ]


def test_stage_routes_are_projected_without_expanding_frozen_permissions():
    task = deepcopy(FROZEN_WORKFLOWS["dev_review"]["task"])
    task.update(
        current_stage="review",
        stage_routes={
            "review": {
                "executor": "codex",
                "model": "review-model",
                "effort": "high",
                "required_capabilities": ["codex", "linux"],
                "pinned_agent_id": "agent-reviewer",
            }
        },
    )

    graph = map_legacy_task_to_graph(task)
    review = next(node for node in graph.nodes if node.node_key == "review")
    original = next(stage for stage in task["plan"]["stages"] if stage["name"] == "review")

    assert review.executor == "codex"
    assert review.model == "review-model"
    assert review.effort == "high"
    assert review.pinned_agent_id == "agent-reviewer"
    assert review.required_capabilities == ["codex", "linux"]
    assert review.required_permissions == original["required_permissions"]
    assert review.session_permissions_max == original["session_permissions_max"]
    assert review.source_stage_snapshot == original
    assert review.effective_route == task["stage_routes"]["review"]


def test_unknown_stage_routes_are_classified_and_never_applied_to_another_node():
    task = deepcopy(FROZEN_WORKFLOWS["simple"]["task"])
    task["stage_routes"] = {
        "removed_stage": {"executor": "codex", "session_permissions_max": ["code.push"]}
    }

    graph = map_legacy_task_to_graph(task)
    execute = graph.nodes[0]
    assert execute.executor == task["plan"]["stages"][0]["default_executor"]
    assert execute.effective_route == {}
    assert "stage_route_stage_not_in_plan" in {item.code for item in graph.unknowns}


def test_topology_validator_rejects_cycles_cross_plan_edges_and_invalid_depth():
    graph = map_legacy_task_to_graph(deepcopy(FROZEN_WORKFLOWS["dev_review"]["task"]))
    by_key = {node.node_key: node.node_id for node in graph.nodes}
    cycle = DependencyEdge(
        edge_id="cycle",
        plan_id=graph.plan.plan_id,
        from_node_id=by_key["review"],
        to_node_id=by_key["dev"],
    )
    with pytest.raises(ValidationError, match="cycle"):
        ExecutionGraphSnapshot.model_validate({
            **graph.model_dump(),
            "edges": [*graph.edges, cycle.model_dump()],
        })

    cross_plan_edge = DependencyEdge(
        edge_id="cross-plan",
        plan_id="another-plan",
        from_node_id=by_key["dev"],
        to_node_id=by_key["review"],
    )
    with pytest.raises(ValidationError, match="cross-plan"):
        ExecutionGraphSnapshot.model_validate({
            **graph.model_dump(),
            "edges": [cross_plan_edge.model_dump()],
        })

    with pytest.raises(ValidationError, match="parent"):
        ExecutionPlan(
            plan_id="child-without-parent",
            task_id="task",
            depth=1,
            status=ExecutionPlanStatus.DRAFT,
            manifest_sha256=canonical_json_sha256({}),
        )


def test_unmappable_legacy_records_are_classified_without_fake_node_ownership():
    task = deepcopy(FROZEN_WORKFLOWS["simple"]["task"])
    task.update(
        stage_history=[
            {
                "stage": "execute",
                "outcome": "completed",
                "artifacts": {"commit_sha": "abc123"},
            },
            {
                "stage": "removed_stage",
                "attempt_id": "orphan-attempt",
                "outcome": "brand_new_outcome",
                "artifacts": {"unowned": "opaque"},
            },
        ],
        session_refs={"execute": {"claim_id": "unknown-claim", "secret": "do-not-copy"}},
        artifacts={"output_files": ["/private/local/path"]},
    )

    observation = observe_legacy_task(task)
    graph = observation.graph
    codes = {item.code for item in graph.unknowns}
    assert {"attempt_id_missing", "attempt_stage_not_in_plan", "session_ref_owner_unknown",
            "session_ref_fields_unmapped", "task_artifact_node_attribution_unknown"} <= codes
    assert "attempt_outcome_unknown" in codes
    # The unrecognized attempt stage has no graph node or attempt owner.
    orphan = next(ref for ref in graph.artifact_refs if ref.source_path == "stage_history[1].artifacts")
    assert orphan.owner_attribution == "unknown"
    assert orphan.node_id is None and orphan.attempt_id is None
    # The recognized attempt keeps its generated id and stage attribution.
    mapped = next(ref for ref in graph.artifact_refs if ref.source_path == "stage_history[0].artifacts")
    assert mapped.owner_attribution == "stage_attempt"
    assert mapped.attempt_id == graph.attempts[0].attempt_id
    encoded = json.dumps(graph.model_dump(mode="json"), sort_keys=True)
    assert "do-not-copy" not in encoded
    assert observation.stage_artifact_parity is True


def test_missing_or_unsupported_plan_and_unknown_status_require_review():
    task = deepcopy(FROZEN_WORKFLOWS["simple"]["task"])
    task["plan"] = {}
    observation = observe_legacy_task(task)
    assert observation.projected_task_status is None
    assert observation.status_parity is None
    assert {"plan_snapshot_missing", "plan_source_version_unsupported", "plan_stages_missing"} <= {
        item.code for item in observation.graph.unknowns
    }

    task = deepcopy(FROZEN_WORKFLOWS["simple"]["task"])
    task["status"] = "future_status"
    observation = observe_legacy_task(task)
    assert observation.projected_task_status is None
    assert observation.status_parity is None
    assert "task_status_unknown" in {item.code for item in observation.graph.unknowns}


def test_shadow_db_entrypoint_is_read_only_and_graph_schema_is_additive(stack):
    task = stack.engine.create_task(TaskCreate(title="graph schema shadow"))
    before = stack.db.get_task(task["id"])
    graph_tables = ("execution_plans", "execution_nodes", "execution_edges", "node_attempts")
    counts_before = {
        table: stack.db.query_one(f"SELECT COUNT(*) AS count FROM {table}")["count"]
        for table in graph_tables
    }
    assert set(counts_before.values()) == {0}

    observation = observe_task_shadow(stack.db, task["id"])

    assert observation.status_parity is True
    assert stack.db.get_task(task["id"]) == before
    counts_after = {
        table: stack.db.query_one(f"SELECT COUNT(*) AS count FROM {table}")["count"]
        for table in graph_tables
    }
    assert counts_after == counts_before
    assert stack.db.query_all("PRAGMA foreign_key_check") == []
    indexes = {row["name"] for row in stack.db.query_all(
        "SELECT name FROM sqlite_master WHERE type='index'"
    )}
    assert "idx_execution_plans_one_root_per_task" in indexes
    assert "idx_node_attempts_one_running_per_node" in indexes


def test_sql_schema_enforces_root_plan_node_edge_and_attempt_constraints(stack):
    task = stack.engine.create_task(TaskCreate(title="graph constraints"))
    plan_id = "plan-constraints"
    node_id = "node-constraints"
    timestamp = "2026-12-18T00:00:00+00:00"
    with stack.db.transaction() as connection:
        connection.execute(
            "INSERT INTO execution_plans(plan_id,task_id,depth,schema_version,revision,status,"
            "source_preset,manifest_json,manifest_sha256,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (plan_id, task["id"], 0, 1, 1, "sealed", "simple", "{}", "a" * 64, timestamp),
        )
        connection.execute(
            "INSERT INTO execution_nodes(node_id,plan_id,node_key,position,node_type,title,status,created_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (node_id, plan_id, "execute", 0, "agent", "execute", "ready", timestamp, timestamp),
        )

    with pytest.raises(sqlite3.IntegrityError):
        with stack.db.transaction() as connection:
            connection.execute(
                "INSERT INTO execution_plans(plan_id,task_id,depth,schema_version,revision,status,"
                "source_preset,manifest_json,manifest_sha256,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                ("duplicate-root", task["id"], 0, 1, 1, "sealed", "simple", "{}", "b" * 64, timestamp),
            )

    with pytest.raises(sqlite3.IntegrityError):
        with stack.db.transaction() as connection:
            connection.execute(
                "INSERT INTO execution_edges(edge_id,plan_id,from_node_id,to_node_id,created_at) VALUES(?,?,?,?,?)",
                ("self-edge", plan_id, node_id, node_id, timestamp),
            )

    attempt = ("attempt-1", plan_id, node_id, 1, "worker", "running", timestamp)
    with stack.db.transaction() as connection:
        connection.execute(
            "INSERT INTO node_attempts(attempt_id,plan_id,node_id,ordinal,worker_id,outcome,created_at) "
            "VALUES(?,?,?,?,?,?,?)", attempt,
        )
    with pytest.raises(sqlite3.IntegrityError):
        with stack.db.transaction() as connection:
            connection.execute(
                "INSERT INTO node_attempts(attempt_id,plan_id,node_id,ordinal,worker_id,outcome,created_at) "
                "VALUES(?,?,?,?,?,?,?)",
                ("attempt-2", plan_id, node_id, 2, "worker-2", "running", timestamp),
            )

