"""Versioned execution-graph contracts used by the shadow migration path.

These models describe graph data without giving it execution authority. The
legacy task-stage engine remains the only writer and scheduler in this unit.
"""

from __future__ import annotations

import heapq
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


EXECUTION_GRAPH_SCHEMA_VERSION = 1


class ExecutionPlanStatus(StrEnum):
    DRAFT = "draft"
    SEALED = "sealed"
    RUNNING = "running"
    BLOCKED = "blocked"
    IN_REVIEW = "in_review"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"
    NEEDS_REVIEW = "needs_review"


class ExecutionNodeStatus(StrEnum):
    PENDING = "pending"
    READY = "ready"
    ASSIGNED = "assigned"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    BLOCKED = "blocked"
    IN_REVIEW = "in_review"
    SKIPPED = "skipped"
    STALE = "stale"
    CANCELLED = "cancelled"
    NEEDS_REVIEW = "needs_review"


class NodeAttemptOutcome(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    REJECTED = "rejected"
    BLOCKED = "blocked"
    FAILED = "failed"
    CANCELLED = "cancelled"
    UNKNOWN = "unknown"


class ExecutionPlan(BaseModel):
    """A versioned root or child plan and its immutable source manifest."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    plan_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    parent_plan_id: str | None = None
    parent_node_id: str | None = None
    depth: int = Field(ge=0, le=1)
    schema_version: Literal[1] = EXECUTION_GRAPH_SCHEMA_VERSION
    revision: int = Field(default=1, ge=1)
    status: ExecutionPlanStatus
    source_preset: str | None = None
    manifest_json: dict[str, Any] = Field(default_factory=dict)
    manifest_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    sealed_at: str | None = None
    created_by_agent_id: str | None = None
    permission_ceiling_snapshot: list[str] = Field(default_factory=list)
    created_at: str | None = None

    @model_validator(mode="after")
    def validate_parent(self) -> "ExecutionPlan":
        if self.depth == 0 and (self.parent_plan_id is not None or self.parent_node_id is not None):
            raise ValueError("root plans cannot have parent references")
        if self.depth == 1 and (not self.parent_plan_id or not self.parent_node_id):
            raise ValueError("child plans require parent plan and node references")
        return self


class ExecutionNode(BaseModel):
    """A stage-derived node contract in one plan."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    node_id: str = Field(min_length=1)
    plan_id: str = Field(min_length=1)
    node_key: str = Field(min_length=1)
    position: int = Field(ge=0)
    node_type: Literal["agent", "human_gate", "unknown"] = "agent"
    title: str
    instruction: str = ""
    acceptance: str | None = None
    role: str = ""
    executor: str = ""
    model: str | None = None
    effort: str | None = None
    required_permissions: list[str] = Field(default_factory=list)
    required_capabilities: list[str] = Field(default_factory=list)
    session_permissions_max: list[str] = Field(default_factory=list)
    pinned_agent_id: str | None = None
    effective_route: dict[str, Any] = Field(default_factory=dict)
    workspace_ref: str = "base"
    repo: str | None = None
    resource_key: str | None = None
    human_gate: bool = False
    requires_verdict: bool = False
    allow_subplans: bool = False
    retry_policy: dict[str, Any] = Field(default_factory=dict)
    status: ExecutionNodeStatus = ExecutionNodeStatus.PENDING
    permission_contract_status: Literal["declared", "legacy_inferred", "needs_review", "unknown"] = "unknown"
    source_stage_snapshot: dict[str, Any] = Field(default_factory=dict)


class DependencyEdge(BaseModel):
    """A same-plan success dependency. Edges are AND-joined by definition."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    edge_id: str = Field(min_length=1)
    plan_id: str = Field(min_length=1)
    from_node_id: str = Field(min_length=1)
    to_node_id: str = Field(min_length=1)
    condition: Literal["on_success"] = "on_success"


class NodeAttempt(BaseModel):
    """One immutable claim/attempt record with no plaintext lease token."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    attempt_id: str = Field(min_length=1)
    legacy_attempt_id: str | None = None
    plan_id: str = Field(min_length=1)
    node_id: str = Field(min_length=1)
    ordinal: int = Field(ge=1)
    worker_id: str | None = None
    agent_id: str | None = None
    instance_id: str | None = None
    executor: str | None = None
    lease_token_hash: str | None = None
    lease_expires_at: str | None = None
    outcome: NodeAttemptOutcome
    legacy_outcome: str | None = None
    verdict: str | None = None
    permission_snapshot: dict[str, Any] = Field(default_factory=dict)
    capability_snapshot: dict[str, Any] = Field(default_factory=dict)
    stage_config_snapshot: dict[str, Any] = Field(default_factory=dict)
    started_at: str | None = None
    finished_at: str | None = None
    session_ref: dict[str, Any] = Field(default_factory=dict)
    result_summary: str | None = None
    input_manifest_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    source_history_index: int | None = Field(default=None, ge=0)
    synthetic: bool = False


class ExecutionArtifactRef(BaseModel):
    """A legacy artifact payload and the strongest source attribution available."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    artifact_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    plan_id: str = Field(min_length=1)
    node_id: str | None = None
    attempt_id: str | None = None
    source_kind: Literal[
        "task_aggregate",
        "stage_attempt",
        "stage_attachment_ids",
        "unmapped_stage_attempt",
    ]
    source_path: str
    owner_attribution: Literal["root_aggregate", "stage_attempt", "unknown"]
    payload: Any


class UnknownLegacyData(BaseModel):
    """A classified old-data gap without copying its potentially sensitive value."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    code: str = Field(min_length=1)
    source_path: str = Field(min_length=1)
    severity: Literal["info", "review"] = "review"
    fingerprint_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")


class ExecutionGraphSnapshot(BaseModel):
    """Read-only in-memory graph projection for validation and parity checks."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1] = EXECUTION_GRAPH_SCHEMA_VERSION
    plan: ExecutionPlan
    nodes: list[ExecutionNode] = Field(default_factory=list)
    edges: list[DependencyEdge] = Field(default_factory=list)
    attempts: list[NodeAttempt] = Field(default_factory=list)
    artifact_refs: list[ExecutionArtifactRef] = Field(default_factory=list)
    unknowns: list[UnknownLegacyData] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_graph(self) -> "ExecutionGraphSnapshot":
        if self.plan.schema_version != self.schema_version:
            raise ValueError("snapshot and plan schema versions must match")

        node_ids = [node.node_id for node in self.nodes]
        node_keys = [node.node_key for node in self.nodes]
        if len(node_ids) != len(set(node_ids)):
            raise ValueError("node ids must be unique within a plan")
        if len(node_keys) != len(set(node_keys)):
            raise ValueError("node keys must be unique within a plan")
        if any(node.plan_id != self.plan.plan_id for node in self.nodes):
            raise ValueError("all nodes must belong to the snapshot plan")

        edge_pairs: set[tuple[str, str]] = set()
        for edge in self.edges:
            if edge.plan_id != self.plan.plan_id:
                raise ValueError("cross-plan dependency edges are not allowed")
            if edge.from_node_id not in node_ids or edge.to_node_id not in node_ids:
                raise ValueError("dependency edges must refer to nodes in the same plan")
            if edge.from_node_id == edge.to_node_id:
                raise ValueError("self-dependency is not allowed")
            pair = (edge.from_node_id, edge.to_node_id)
            if pair in edge_pairs:
                raise ValueError("duplicate dependency edges are not allowed")
            edge_pairs.add(pair)

        attempt_ids: set[str] = set()
        ordinals: set[tuple[str, int]] = set()
        active_by_node: set[str] = set()
        for attempt in self.attempts:
            if attempt.plan_id != self.plan.plan_id:
                raise ValueError("all attempts must belong to the snapshot plan")
            if attempt.node_id not in node_ids:
                raise ValueError("attempts must refer to nodes in the same plan")
            if attempt.attempt_id in attempt_ids:
                raise ValueError("attempt ids must be unique within a plan")
            attempt_ids.add(attempt.attempt_id)
            ordinal_key = (attempt.node_id, attempt.ordinal)
            if ordinal_key in ordinals:
                raise ValueError("attempt ordinals must be unique per node")
            ordinals.add(ordinal_key)
            if attempt.outcome == NodeAttemptOutcome.RUNNING:
                if attempt.node_id in active_by_node:
                    raise ValueError("a node can have at most one running attempt")
                active_by_node.add(attempt.node_id)

        for ref in self.artifact_refs:
            if ref.plan_id != self.plan.plan_id or ref.task_id != self.plan.task_id:
                raise ValueError("artifact references must belong to the root task and plan")
            if ref.node_id is not None and ref.node_id not in node_ids:
                raise ValueError("artifact reference node is outside the plan")
            if ref.attempt_id is not None and ref.attempt_id not in attempt_ids:
                raise ValueError("artifact reference attempt is outside the plan")

        topological_order(self.nodes, self.edges)
        return self


def topological_order(
    nodes: list[ExecutionNode] | tuple[ExecutionNode, ...],
    edges: list[DependencyEdge] | tuple[DependencyEdge, ...],
) -> tuple[str, ...]:
    """Return a deterministic topological order or raise for an invalid graph."""

    positions = {node.node_id: node.position for node in nodes}
    indegree = {node.node_id: 0 for node in nodes}
    successors: dict[str, list[str]] = {node.node_id: [] for node in nodes}
    for edge in edges:
        if edge.from_node_id not in indegree or edge.to_node_id not in indegree:
            raise ValueError("dependency edges must refer to nodes in the same plan")
        if edge.from_node_id == edge.to_node_id:
            raise ValueError("self-dependency is not allowed")
        successors[edge.from_node_id].append(edge.to_node_id)
        indegree[edge.to_node_id] += 1

    ready = [(positions[node_id], node_id) for node_id, count in indegree.items() if count == 0]
    heapq.heapify(ready)
    ordered: list[str] = []
    while ready:
        _, node_id = heapq.heappop(ready)
        ordered.append(node_id)
        for successor in sorted(successors[node_id], key=lambda item: (positions[item], item)):
            indegree[successor] -= 1
            if indegree[successor] == 0:
                heapq.heappush(ready, (positions[successor], successor))

    if len(ordered) != len(nodes):
        raise ValueError("dependency graph contains a cycle")
    return tuple(ordered)
