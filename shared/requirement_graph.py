"""Shadow v2 Requirement/Node contracts for the legacy stage mapper.

These models describe the future execution graph. They do not participate in
TaskEngine state transitions. Graph validation is deliberately performed before
any caller persists a graph so same-layer cycles and cross-requirement edges
cannot enter the normalized SQLite tables.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationInfo, model_validator

from shared.permissions import validate_permissions
from shared.requirement_templates import RequirementTemplateKey


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def manifest_digest(manifest: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(manifest).encode("utf-8")).hexdigest()


def _validate_permission_mode(permission_mode: str, required_permissions: list[str]) -> None:
    permissions = set(required_permissions)
    if permission_mode == "readonly" and permissions & {"code.write", "code.push"}:
        raise ValueError("readonly Nodes cannot require code.write or code.push")
    if permission_mode == "workspace-write" and "code.write" not in permissions:
        raise ValueError("workspace-write Nodes must require code.write")


class FromNode(BaseModel):
    """Name the code producer by sibling key, even across intervening gates."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    from_node: str = Field(min_length=1)


WorkspacePolicy = Literal["auto", "isolated_checkout", "none"]
CodeInput = Literal["auto", "task_base", "none", "inherit"] | FromNode
CodeOutput = Literal["auto", "none"]


def _validate_workspace_contract(kind: str, policy: WorkspacePolicy, source: CodeInput) -> None:
    if policy == "isolated_checkout" and (kind == "approval" or source == "none"):
        raise ValueError("isolated_checkout requires an agent with a code input")
    if policy == "none" and source == "task_base":
        raise ValueError("task_base requires a checkout")


def graph_node_slug(node_id: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9_-]+", "-", node_id).strip("-")[:40] or "node"
    return slug + "-" + hashlib.sha256(node_id.encode("utf-8")).hexdigest()[:8]


def graph_attempt_branch(task_id: str, node_id: str, attempt_id: str) -> str:
    return f"agent/{task_id}/nodes/{graph_node_slug(node_id)}/{attempt_id}"


class GraphCodeDelivery(BaseModel):
    """Git identity frozen by the Hub and verified against origin by the worker."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    repo: str = Field(min_length=1)
    node_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    fence: int = Field(gt=0)
    branch_name: str = Field(min_length=1)
    commit_sha: str = Field(pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")

    @classmethod
    def from_attempt(
        cls, task_id: str, repo: str | None, node_id: str, attempt_id: str,
        ordinal: int, ref: dict[str, Any],
    ) -> "GraphCodeDelivery":
        """Bind worker publication proof to the Hub's immutable claim identity."""
        execution = ref.get("execution_session_ref")
        if not isinstance(execution, dict) or ref.get("fence") != ordinal:
            raise ValueError("missing publication proof or mismatched attempt fence")
        delivery = cls(
            repo=ref.get("repo", repo), node_id=node_id, attempt_id=attempt_id, fence=ordinal,
            branch_name=execution.get("published_branch"), commit_sha=execution.get("commit_sha"),
        )
        delivery.check_owner(task_id, repo)
        if not delivery.commit_sha.strip("0"):
            raise ValueError("a null Git object ID cannot identify a delivery")
        return delivery

    def check_owner(self, task_id: str, repo: str | None) -> None:
        if self.repo != repo or self.branch_name != graph_attempt_branch(
            task_id, self.node_id, self.attempt_id,
        ):
            raise ValueError("delivery does not belong to this repository and producer attempt")


RequirementState = Literal[
    "draft", "sealed", "running", "waiting_children", "awaiting_acceptance",
    "needs_review", "succeeded", "failed", "cancelled",
]
NodeState = Literal[
    "pending", "ready", "running", "waiting_children", "in_review", "blocked",
    "succeeded", "failed", "cancelled", "skipped",
]

MAX_CHILD_REQUIREMENT_NODES = 8
MAX_REQUIREMENT_GRAPH_NODES = 60


class Requirement(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    requirement_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    parent_requirement_id: str | None = None
    parent_node_id: str | None = None
    depth: int = Field(ge=0, le=1)
    template_key: RequirementTemplateKey | None = None
    template_revision: int | None = Field(default=None, ge=1)
    schema_version: int = Field(default=2, ge=2)
    manifest: dict[str, Any]
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    revision: int = Field(default=0, ge=0)
    status: RequirementState = "draft"
    sealed_at: str | None = None
    permission_ceiling_snapshot: list[str] = Field(default_factory=list)
    created_by: str | None = None
    created_at: str

    @model_validator(mode="after")
    def validate_manifest(self) -> "Requirement":
        if self.manifest_sha256 != manifest_digest(self.manifest):
            raise ValueError("manifest_sha256 does not match canonical manifest JSON")
        validate_permissions(self.permission_ceiling_snapshot)
        if self.depth == 0 and (self.parent_requirement_id or self.parent_node_id):
            raise ValueError("root Requirement cannot have a parent")
        if self.depth == 1 and (not self.parent_requirement_id or not self.parent_node_id):
            raise ValueError("child Requirement requires parent Requirement and Node IDs")
        return self


class Node(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    node_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    requirement_id: str = Field(min_length=1)
    node_key: str = Field(min_length=1)
    instruction: str = ""
    acceptance: str = ""
    kind: Literal["agent", "approval"] = "agent"
    execution_mode: Literal["auto", "interactive"] = "auto"
    status: NodeState = "pending"
    depends_on: list[str] = Field(default_factory=list)
    can_expand: bool = False
    permission_mode: Literal["readonly", "workspace-write"] = "readonly"
    workspace_policy: WorkspacePolicy = "auto"
    code_input: CodeInput = "auto"
    code_output: CodeOutput = "auto"
    required_permissions: list[str] = Field(default_factory=list)
    required_capabilities: list[str] = Field(default_factory=list)
    session_permissions_max: list[str] = Field(default_factory=list)
    require_code_delivery: bool = False
    require_verdict: bool = False
    required_gate: bool = False
    # Either the target sibling Node ID or the special needs_human action.
    on_reject: str | None = None
    max_reject_rounds: int = Field(default=2, ge=0, le=2)
    # False preserves the retry and rejection limits of pre-expansion sealed graphs.
    split_retry_policy: bool = False
    legacy_stage_config: dict[str, Any] = Field(default_factory=dict)

    @property
    def publishes_code(self) -> bool:
        return (self.kind == "agent" and self.permission_mode == "workspace-write"
                and self.workspace_policy != "none" and self.code_input != "none"
                and self.code_output != "none")

    def code_ancestors(self, siblings: dict[str, "Node"]) -> list["Node"]:
        """Walk through relays once, stopping at the first writer on each path."""
        pending = list(self.depends_on)
        visited: dict[str, Node] = {}
        while pending:
            predecessor = siblings[pending.pop()]
            if predecessor.node_id not in visited:
                visited[predecessor.node_id] = predecessor
                if not predecessor.publishes_code:
                    pending.extend(predecessor.depends_on)
        return list(visited.values())

    @model_validator(mode="after")
    def validate_node_contract(self) -> "Node":
        validate_permissions(self.required_permissions)
        validate_permissions(self.session_permissions_max)
        if not set(self.required_permissions) <= set(self.session_permissions_max):
            raise ValueError("required_permissions must be included in session_permissions_max")
        _validate_permission_mode(self.permission_mode, self.required_permissions)
        _validate_workspace_contract(self.kind, self.workspace_policy, self.code_input)
        if self.code_output == "none" and self.require_code_delivery:
            raise ValueError("code_output=none cannot require code delivery")
        if len(self.depends_on) != len(set(self.depends_on)):
            raise ValueError("depends_on cannot contain duplicate Node IDs")
        if self.node_id in self.depends_on:
            raise ValueError("a Node cannot depend on itself")
        if self.kind == "approval":
            if self.execution_mode != "interactive":
                raise ValueError("approval Nodes must use interactive execution")
            if self.can_expand:
                raise ValueError("approval Nodes cannot expand a child Requirement")
            if not self.required_gate:
                raise ValueError("approval Nodes must be marked required_gate")
        if not self.require_verdict and self.on_reject is not None:
            raise ValueError("on_reject requires require_verdict")
        if self.on_reject is not None and not self.on_reject.strip():
            raise ValueError("on_reject cannot be blank")
        if not self.require_verdict and self.max_reject_rounds != 2:
            raise ValueError("max_reject_rounds is only configurable for verdict Nodes")
        return self


class RequirementNodeSpec(BaseModel):
    """Editable Node contract accepted by the Requirement MCP tools.

    Dependencies and rejection targets use sibling ``node_key`` values at the
    tool boundary. The engine resolves them to stable Node IDs in one write
    transaction. Auto inputs inherit the nearest published writer(s) through
    non-code steps, using the task base only when there is no code producer.
    Use "inherit" to require a delivery or {"from_node": "<key>"} to name it.
    "none" skips checkout. ``code_output=none`` keeps report/test work transparent
    to downstream code inputs; the worker must verify an unchanged checkout and
    never publishes a code branch for such a Node. Approval Nodes never create a workspace.
    """

    model_config = ConfigDict(extra="forbid")

    node_key: str = Field(min_length=1)
    instruction: str = ""
    acceptance: str = ""
    kind: Literal["agent", "approval"] = "agent"
    execution_mode: Literal["auto", "interactive"] = "auto"
    depends_on: list[str] = Field(default_factory=list)
    can_expand: bool | None = None
    permission_mode: Literal["readonly", "workspace-write"] = "readonly"
    workspace_policy: WorkspacePolicy = "auto"
    code_input: CodeInput = "auto"
    code_output: CodeOutput = "auto"
    required_permissions: list[str] = Field(default_factory=list)
    required_capabilities: list[str] = Field(default_factory=list)
    session_permissions_max: list[str] | None = None
    require_code_delivery: bool = False
    require_verdict: bool = False
    required_gate: bool = False
    on_reject: str | None = None
    max_reject_rounds: int = Field(default=2, ge=0, le=2)
    legacy_stage_config: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def default_session_ceiling(cls, value: Any) -> Any:
        if isinstance(value, dict) and value.get("session_permissions_max") is None:
            value = dict(value)
            value["session_permissions_max"] = value.get("required_permissions") or []
        return value

    @model_validator(mode="after")
    def validate_node_spec(self) -> "RequirementNodeSpec":
        validate_permissions(self.required_permissions)
        validate_permissions(self.session_permissions_max or [])
        if not set(self.required_permissions) <= set(self.session_permissions_max or []):
            raise ValueError("required_permissions must be included in session_permissions_max")
        _validate_permission_mode(self.permission_mode, self.required_permissions)
        _validate_workspace_contract(self.kind, self.workspace_policy, self.code_input)
        if self.code_output == "none" and self.require_code_delivery:
            raise ValueError("code_output=none cannot require code delivery")
        if len(self.depends_on) != len(set(self.depends_on)):
            raise ValueError("depends_on cannot contain duplicate Node keys")
        if self.node_key in self.depends_on:
            raise ValueError("a Node cannot depend on itself")
        if self.kind == "approval":
            if self.execution_mode != "interactive":
                raise ValueError("approval Nodes must use interactive execution")
            if self.can_expand:
                raise ValueError("approval Nodes cannot expand a child Requirement")
            if not self.required_gate:
                raise ValueError("approval Nodes must be marked required_gate")
        if not self.require_verdict and self.on_reject is not None:
            raise ValueError("on_reject requires require_verdict")
        if self.on_reject is not None and not self.on_reject.strip():
            raise ValueError("on_reject cannot be blank")
        if not self.require_verdict and self.max_reject_rounds != 2:
            raise ValueError("max_reject_rounds is only configurable for verdict Nodes")
        return self


class RequirementGraphNodeCodeInputUpdate(BaseModel):
    """Small, revision-fenced change to an unstarted Node's code contract."""

    model_config = ConfigDict(extra="forbid")

    node_key: str = Field(min_length=1)
    code_input: CodeInput
    code_output: CodeOutput | None = None
    permission_mode: Literal["readonly", "workspace-write"] | None = None
    workspace_policy: WorkspacePolicy | None = None
    require_code_delivery: bool | None = None
    required_permissions: list[str] | None = None
    session_permissions_max: list[str] | None = None

    @model_validator(mode="after")
    def validate_permission_lists(self) -> "RequirementGraphNodeCodeInputUpdate":
        if self.required_permissions is not None:
            validate_permissions(self.required_permissions)
        if self.session_permissions_max is not None:
            validate_permissions(self.session_permissions_max)
        if (self.required_permissions is not None and self.session_permissions_max is not None
                and not set(self.required_permissions) <= set(self.session_permissions_max)):
            raise ValueError("required_permissions must be included in session_permissions_max")
        if self.permission_mode == "readonly" and self.required_permissions is not None:
            if set(self.required_permissions) & {"code.write", "code.push"}:
                raise ValueError("readonly Nodes cannot require code.write or code.push")
        if self.permission_mode == "workspace-write" and self.required_permissions is not None:
            if "code.write" not in self.required_permissions:
                raise ValueError("workspace-write Nodes must require code.write")
        if self.workspace_policy is not None:
            _validate_workspace_contract(
                "agent", self.workspace_policy, self.code_input,
            )
        return self


class DependencyEdge(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    requirement_id: str = Field(min_length=1)
    node_id: str = Field(min_length=1)
    depends_on_node_id: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_not_self_edge(self) -> "DependencyEdge":
        if self.node_id == self.depends_on_node_id:
            raise ValueError("a Node cannot depend on itself")
        return self


class AttemptHistory(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    attempt_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    requirement_id: str = Field(min_length=1)
    node_id: str = Field(min_length=1)
    ordinal: int = Field(ge=1)
    owner_kind: Literal["worker", "agent", "human", "orchestrator", "unknown"] = "unknown"
    owner_id: str | None = None
    executor: str | None = None
    started_at: str | None = None
    lease_expires_at: str | None = None
    finished_at: str | None = None
    outcome: str = Field(min_length=1)
    verdict: str | None = None
    permissions_snapshot: list[str] = Field(default_factory=list)
    capabilities_snapshot: list[str] = Field(default_factory=list)
    input_digest: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    previous_attempt_id: str | None = None
    session_ref: dict[str, Any] = Field(default_factory=dict)


class ResultSummary(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    summary_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    requirement_id: str = Field(min_length=1)
    node_id: str | None = None
    source_attempt_id: str | None = None
    input_version: str = Field(min_length=1)
    outcome: str = Field(min_length=1)
    verdict: str | None = None
    summary: str
    created_at: str | None = None

    @model_validator(mode="after")
    def validate_attempt_owner(self) -> "ResultSummary":
        if self.source_attempt_id is not None and self.node_id is None:
            raise ValueError("attempt-scoped ResultSummary requires a Node ID")
        return self


class Deliverable(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    deliverable_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    requirement_id: str = Field(min_length=1)
    node_id: str | None = None
    deliverable_key: str = Field(min_length=1)
    description: str = ""
    code_delivery: GraphCodeDelivery | None = None
    required: bool = True
    status: Literal["pending", "satisfied", "waived", "blocked"] = "pending"
    created_at: str


class Artifact(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    artifact_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    requirement_id: str | None = None
    node_id: str | None = None
    attempt_id: str | None = None
    name: str = Field(min_length=1)
    media_type: str | None = None
    size_bytes: int | None = Field(default=None, ge=0)
    sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    uri: str | None = None
    legacy: bool = False
    legacy_payload: Any | None = None
    created_at: str | None = None

    @model_validator(mode="after")
    def validate_artifact_contract(self) -> "Artifact":
        if self.node_id is not None and self.requirement_id is None:
            raise ValueError("Node-owned Artifact requires a Requirement ID")
        if self.attempt_id is not None and self.node_id is None:
            raise ValueError("Attempt-owned Artifact requires a Node ID")
        if not self.legacy and any(value is None for value in (
            self.media_type, self.size_bytes, self.sha256, self.uri,
        )):
            raise ValueError("non-legacy Artifact requires media type, size, digest, and URI")
        return self


class RequirementGraph(BaseModel):
    """One root Requirement and its optional, one-level child Requirements."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    requirements: list[Requirement] = Field(min_length=1)
    nodes: list[Node] = Field(min_length=1)
    dependencies: list[DependencyEdge] = Field(default_factory=list)
    attempt_history: list[AttemptHistory] = Field(default_factory=list)
    result_summaries: list[ResultSummary] = Field(default_factory=list)
    deliverables: list[Deliverable] = Field(default_factory=list)
    artifacts: list[Artifact] = Field(default_factory=list)
    mapping_warnings: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_graph(self, info: ValidationInfo) -> "RequirementGraph":
        # Previously sealed snapshots remain readable, without widening admission.
        stored = (info.context or {}).get("stored_graph", False)
        total_limit = 100 if stored else MAX_REQUIREMENT_GRAPH_NODES
        child_limit = 20 if stored else MAX_CHILD_REQUIREMENT_NODES
        requirements = {item.requirement_id: item for item in self.requirements}
        if len(requirements) != len(self.requirements):
            raise ValueError("Requirement IDs must be unique")
        task_ids = {item.task_id for item in self.requirements}
        if len(task_ids) != 1:
            raise ValueError("a RequirementGraph must belong to exactly one task")
        task_id = next(iter(task_ids))
        roots = [item for item in self.requirements if item.depth == 0]
        if len(roots) != 1:
            raise ValueError("a RequirementGraph must contain exactly one root Requirement")
        root = roots[0]
        child_parent_nodes = [
            item.parent_node_id for item in self.requirements if item.depth == 1
        ]
        if len(child_parent_nodes) != len(set(child_parent_nodes)):
            raise ValueError("an expandable Node may own at most one child Requirement")
        if root.task_id != task_id:
            raise ValueError("root task ID mismatch")

        nodes_by_id = {item.node_id: item for item in self.nodes}
        if len(nodes_by_id) != len(self.nodes):
            raise ValueError("Node IDs must be unique")
        nodes_by_requirement: dict[str, list[Node]] = {rid: [] for rid in requirements}
        keys_by_requirement: dict[str, set[str]] = {rid: set() for rid in requirements}
        for node in self.nodes:
            requirement = requirements.get(node.requirement_id)
            if requirement is None:
                raise ValueError(f"Node {node.node_id!r} references an unknown Requirement")
            if node.task_id != requirement.task_id:
                raise ValueError(f"Node {node.node_id!r} task does not match its Requirement")
            if node.node_key in keys_by_requirement[node.requirement_id]:
                raise ValueError(f"duplicate node_key {node.node_key!r} in Requirement")
            keys_by_requirement[node.requirement_id].add(node.node_key)
            nodes_by_requirement[node.requirement_id].append(node)
            if requirement.depth == 1 and node.can_expand:
                raise ValueError("depth-1 Nodes cannot expand another Requirement")
            if node.can_expand and (requirement.depth != 0 or node.kind != "agent"):
                raise ValueError("only a root-level agent Node can expand a child Requirement")

        if len(self.nodes) > total_limit:
            raise ValueError(f"a task may contain at most {total_limit} Nodes")
        for requirement in self.requirements:
            scoped_nodes = nodes_by_requirement[requirement.requirement_id]
            if not scoped_nodes:
                raise ValueError(f"Requirement {requirement.requirement_id!r} must contain a Node")
            if requirement.depth == 1:
                if requirement.parent_requirement_id != root.requirement_id:
                    raise ValueError("child Requirements must point directly to the root")
                parent = nodes_by_id.get(requirement.parent_node_id or "")
                if parent is None or parent.requirement_id != root.requirement_id:
                    raise ValueError("child Requirement parent Node must belong to the root")
                if parent.kind != "agent" or not parent.can_expand:
                    raise ValueError("child Requirement parent must be an expandable agent Node")
                if len(scoped_nodes) > child_limit:
                    raise ValueError(f"a child Requirement may contain at most {child_limit} Nodes")
                parent_ceiling = set(parent.session_permissions_max)
                if not set(requirement.permission_ceiling_snapshot) <= parent_ceiling:
                    raise ValueError("child Requirement cannot exceed its parent Node permission ceiling")
                child_ceiling = set(requirement.permission_ceiling_snapshot)
                for child_node in scoped_nodes:
                    if not set(child_node.session_permissions_max) <= child_ceiling:
                        raise ValueError(
                            "child Node session permissions cannot exceed its Requirement ceiling"
                        )

        expected_edges: set[tuple[str, str, str]] = set()
        for node in self.nodes:
            if node.on_reject and node.on_reject != "needs_human":
                target = nodes_by_id.get(node.on_reject)
                if target is None or target.requirement_id != node.requirement_id:
                    raise ValueError("on_reject must target a sibling Node or needs_human")
            for dependency_id in node.depends_on:
                dependency = nodes_by_id.get(dependency_id)
                if dependency is None:
                    raise ValueError(f"Node {node.node_id!r} depends on an unknown Node")
                if dependency.requirement_id != node.requirement_id:
                    raise ValueError("depends_on may only reference sibling Nodes in the same Requirement")
                expected_edges.add((node.requirement_id, node.node_id, dependency_id))
        actual_edges = {
            (edge.requirement_id, edge.node_id, edge.depends_on_node_id)
            for edge in self.dependencies
        }
        if len(actual_edges) != len(self.dependencies):
            raise ValueError("dependency edges must be unique")
        if actual_edges != expected_edges:
            raise ValueError("normalized dependency edges must match Node.depends_on")

        # Kahn's algorithm independently validates each Requirement's sibling DAG.
        for requirement_id, scoped_nodes in nodes_by_requirement.items():
            indegree = {node.node_id: 0 for node in scoped_nodes}
            outgoing: dict[str, list[str]] = {node.node_id: [] for node in scoped_nodes}
            for node in scoped_nodes:
                for dependency_id in node.depends_on:
                    indegree[node.node_id] += 1
                    outgoing[dependency_id].append(node.node_id)
            ready = [node_id for node_id, degree in indegree.items() if degree == 0]
            visited = 0
            while ready:
                node_id = ready.pop()
                visited += 1
                for child_id in outgoing[node_id]:
                    indegree[child_id] -= 1
                    if indegree[child_id] == 0:
                        ready.append(child_id)
            if visited != len(scoped_nodes):
                raise ValueError(f"dependency cycle detected in Requirement {requirement_id!r}")

        for node in self.nodes:
            if not isinstance(node.code_input, FromNode):
                continue
            if not any(ancestor.publishes_code and ancestor.node_key == node.code_input.from_node
                       for ancestor in node.code_ancestors(nodes_by_id)):
                raise ValueError("code_input.from_node must name an upstream code producer")

        self._validate_owned_records(task_id, requirements, nodes_by_id)
        return self

    def _validate_owned_records(
        self,
        task_id: str,
        requirements: dict[str, Requirement],
        nodes: dict[str, Node],
    ) -> None:
        attempt_ids = {attempt.attempt_id for attempt in self.attempt_history}
        if len(attempt_ids) != len(self.attempt_history):
            raise ValueError("AttemptHistory IDs must be unique")
        for attempt in self.attempt_history:
            node = nodes.get(attempt.node_id)
            if attempt.task_id != task_id or node is None:
                raise ValueError("AttemptHistory must belong to a Node in this task")
            if (node.requirement_id != attempt.requirement_id
                    or node.task_id != attempt.task_id):
                raise ValueError("AttemptHistory owner tuple does not match its Node")
            if attempt.ordinal == 1 and attempt.previous_attempt_id is not None:
                raise ValueError("first AttemptHistory entry cannot have a previous attempt")
            if attempt.ordinal > 1 and attempt.previous_attempt_id is None:
                raise ValueError("later AttemptHistory entries must link the prior attempt")
            if attempt.previous_attempt_id is not None:
                previous = next((
                    item for item in self.attempt_history
                    if item.attempt_id == attempt.previous_attempt_id
                ), None)
                if (previous is None or previous.node_id != attempt.node_id
                        or previous.ordinal != attempt.ordinal - 1):
                    raise ValueError("AttemptHistory previous attempt must be the prior entry for the same Node")
        for summary in self.result_summaries:
            requirement = requirements.get(summary.requirement_id)
            if (summary.task_id != task_id or requirement is None
                    or requirement.task_id != summary.task_id):
                raise ValueError("ResultSummary must belong to a Requirement in this task")
            if summary.node_id is not None:
                node = nodes.get(summary.node_id)
                if node is None or node.requirement_id != summary.requirement_id:
                    raise ValueError("ResultSummary Node owner does not match its Requirement")
            if summary.source_attempt_id is not None:
                attempt = next((item for item in self.attempt_history
                                if item.attempt_id == summary.source_attempt_id), None)
                if attempt is None or attempt.node_id != summary.node_id:
                    raise ValueError("ResultSummary source attempt must belong to its Node")
        for deliverable in self.deliverables:
            requirement = requirements.get(deliverable.requirement_id)
            if (deliverable.task_id != task_id or requirement is None
                    or requirement.task_id != deliverable.task_id):
                raise ValueError("Deliverable must belong to a Requirement in this task")
            if deliverable.node_id is not None:
                node = nodes.get(deliverable.node_id)
                if node is None or node.requirement_id != deliverable.requirement_id:
                    raise ValueError("Deliverable Node owner does not match its Requirement")
        for artifact in self.artifacts:
            if artifact.task_id != task_id:
                raise ValueError("Artifact task owner does not match this RequirementGraph")
            if artifact.requirement_id is not None:
                requirement = requirements.get(artifact.requirement_id)
                if requirement is None:
                    raise ValueError("Artifact references an unknown Requirement")
            if artifact.node_id is not None:
                node = nodes.get(artifact.node_id)
                if node is None or node.requirement_id != artifact.requirement_id:
                    raise ValueError("Artifact Node owner does not match its Requirement")
            if artifact.attempt_id is not None:
                attempt = next((item for item in self.attempt_history
                                if item.attempt_id == artifact.attempt_id), None)
                if attempt is None or attempt.node_id != artifact.node_id:
                    raise ValueError("Artifact Attempt owner does not match its Node")


__all__ = [
    "Artifact", "AttemptHistory", "Deliverable", "DependencyEdge", "Node",
    "RequirementGraphNodeCodeInputUpdate",
    "Requirement", "RequirementGraph", "ResultSummary", "canonical_json",
    "manifest_digest",
]
