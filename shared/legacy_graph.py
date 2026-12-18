"""Read-only stage-chain mapping and status projection for DAG shadow work."""

from __future__ import annotations

import hashlib
import json
import re
from copy import deepcopy
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from shared.execution_graph import (
    EXECUTION_GRAPH_SCHEMA_VERSION,
    DependencyEdge,
    ExecutionArtifactRef,
    ExecutionGraphSnapshot,
    ExecutionNode,
    ExecutionNodeStatus,
    ExecutionPlan,
    ExecutionPlanStatus,
    NodeAttempt,
    NodeAttemptOutcome,
    UnknownLegacyData,
)
from shared.models import StageRouteOverride, TaskStatus
from shared.workflows import StageDef, route_stage


_STAGE_KEY = re.compile(r"^[a-z][a-z0-9_]*$")
_SESSION_REF_FIELDS = {
    "claim_id",
    "worker_id",
    "executor",
    "session_id",
    "session_ref",
    "thread_id",
    "summary",
    "branch_name",
    "commit_sha",
    "attachment_ids",
    "attachment_ids_before",
    "approved_at",
    "approved_by",
    "verdict",
    "profile",
    "principal_id",
    "subscription_id",
    "pending_submission",
    "push_check_required",
    "model",
    "effort",
    "agent_seen_at",
    "last_agent_activity_at",
}
_PERMISSION_SNAPSHOT_FIELDS = {
    "required_permissions",
    "session_permissions_max",
    "agent_permissions_snapshot",
    "project_permissions_snapshot",
    "effective_session_permissions",
    "identity_source",
    "identity_mapping_status",
    "project_agent_grant_id",
    "project_id",
}
_CAPABILITY_SNAPSHOT_FIELDS = {
    "required_capabilities",
    "agent_capabilities_snapshot",
    "worker_capabilities_snapshot",
}
_TASK_TO_PLAN_STATUS = {
    TaskStatus.DRAFT.value: ExecutionPlanStatus.DRAFT,
    TaskStatus.QUEUED.value: ExecutionPlanStatus.SEALED,
    TaskStatus.RUNNING.value: ExecutionPlanStatus.RUNNING,
    TaskStatus.BLOCKED.value: ExecutionPlanStatus.BLOCKED,
    TaskStatus.IN_REVIEW.value: ExecutionPlanStatus.IN_REVIEW,
    TaskStatus.DONE.value: ExecutionPlanStatus.DONE,
    TaskStatus.FAILED.value: ExecutionPlanStatus.FAILED,
    TaskStatus.CANCELLED.value: ExecutionPlanStatus.CANCELLED,
}
_LEGACY_OUTCOMES = {
    "running": NodeAttemptOutcome.RUNNING,
    "completed": NodeAttemptOutcome.SUCCEEDED,
    "succeeded": NodeAttemptOutcome.SUCCEEDED,
    "rejected": NodeAttemptOutcome.REJECTED,
    "blocked": NodeAttemptOutcome.BLOCKED,
    "failed": NodeAttemptOutcome.FAILED,
    "cancelled": NodeAttemptOutcome.CANCELLED,
}
_TERMINAL_TASK_TO_STATUS = {
    ExecutionPlanStatus.DONE: TaskStatus.DONE,
    ExecutionPlanStatus.FAILED: TaskStatus.FAILED,
    ExecutionPlanStatus.CANCELLED: TaskStatus.CANCELLED,
}


class GraphShadowObservation(BaseModel):
    """Parity report that explicitly leaves the legacy task as authority."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: str = "shadow_only"
    execution_authority: str = "legacy_task_stage"
    graph: ExecutionGraphSnapshot
    source_task_status: str
    projected_task_status: str | None = None
    status_parity: bool | None = None
    task_artifact_parity: bool
    stage_artifact_parity: bool
    artifact_parity: bool


def canonical_json_sha256(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _unknown(
    unknowns: list[UnknownLegacyData],
    code: str,
    path: str,
    value: Any = None,
    *,
    severity: str = "review",
) -> None:
    fingerprint = canonical_json_sha256(value) if value is not None else None
    record = UnknownLegacyData(
        code=code,
        source_path=path,
        severity=severity,
        fingerprint_sha256=fingerprint,
    )
    identity = (record.code, record.source_path, record.fingerprint_sha256)
    if all((item.code, item.source_path, item.fingerprint_sha256) != identity for item in unknowns):
        unknowns.append(record)


def _list_of_strings(value: Any) -> tuple[list[str], bool]:
    if not isinstance(value, list):
        return [], False
    if any(not isinstance(item, str) for item in value):
        return [item for item in value if isinstance(item, str)], False
    return list(value), True


def _safe_session_ref(
    value: Any,
    unknowns: list[UnknownLegacyData],
    path: str,
) -> dict[str, Any]:
    if not isinstance(value, dict):
        if value is not None:
            _unknown(unknowns, "session_ref_not_object", path, value)
        return {}
    safe = {key: deepcopy(value[key]) for key in _SESSION_REF_FIELDS if key in value}
    unknown_keys = sorted(str(key) for key in value if key not in _SESSION_REF_FIELDS)
    if unknown_keys:
        _unknown(unknowns, "session_ref_fields_unmapped", path, unknown_keys)
    return safe


def _attempt_outcome(value: Any) -> NodeAttemptOutcome:
    if isinstance(value, str):
        return _LEGACY_OUTCOMES.get(value, NodeAttemptOutcome.UNKNOWN)
    return NodeAttemptOutcome.UNKNOWN


def _node_status(
    task_status: str,
    current_stage: str | None,
    stage: dict[str, Any],
    attempts: list[NodeAttempt],
    unknowns: list[UnknownLegacyData],
) -> ExecutionNodeStatus:
    stage_name = stage["source_name"]
    is_current = stage_name is not None and stage_name == current_stage
    ordered = sorted(attempts, key=lambda attempt: (attempt.ordinal, attempt.source_history_index or -1))
    latest = ordered[-1] if ordered else None

    if task_status == TaskStatus.DRAFT.value:
        return ExecutionNodeStatus.PENDING
    if is_current:
        if task_status == TaskStatus.QUEUED.value:
            return ExecutionNodeStatus.READY
        if task_status == TaskStatus.RUNNING.value:
            if not latest or latest.outcome != NodeAttemptOutcome.RUNNING:
                _unknown(unknowns, "active_attempt_missing_history", f"current_stage:{stage_name}")
            return ExecutionNodeStatus.RUNNING
        if task_status == TaskStatus.BLOCKED.value:
            return ExecutionNodeStatus.BLOCKED
        if task_status == TaskStatus.IN_REVIEW.value:
            if stage["human_gate"] or stage["executor"] == "human":
                return ExecutionNodeStatus.IN_REVIEW
            if latest and latest.outcome == NodeAttemptOutcome.SUCCEEDED:
                return ExecutionNodeStatus.SUCCEEDED
            return ExecutionNodeStatus.IN_REVIEW
        if task_status == TaskStatus.DONE.value:
            if latest and latest.outcome == NodeAttemptOutcome.SUCCEEDED:
                return ExecutionNodeStatus.SUCCEEDED
            _unknown(unknowns, "terminal_stage_attempt_missing", f"stage_history:{stage_name}")
            return ExecutionNodeStatus.NEEDS_REVIEW
        if task_status == TaskStatus.FAILED.value:
            if latest and latest.outcome == NodeAttemptOutcome.FAILED:
                return ExecutionNodeStatus.FAILED
            _unknown(unknowns, "failed_stage_attempt_missing", f"stage_history:{stage_name}")
            return ExecutionNodeStatus.FAILED
        if task_status == TaskStatus.CANCELLED.value:
            return ExecutionNodeStatus.CANCELLED

    if latest and latest.outcome == NodeAttemptOutcome.SUCCEEDED:
        return ExecutionNodeStatus.SUCCEEDED
    if latest and latest.outcome == NodeAttemptOutcome.REJECTED:
        on_reject = stage["retry_policy"].get("on_reject")
        if on_reject and on_reject == current_stage:
            return ExecutionNodeStatus.STALE
    if latest and latest.outcome == NodeAttemptOutcome.FAILED:
        if task_status == TaskStatus.DONE.value:
            _unknown(unknowns, "terminal_task_has_failed_stage", f"stage_history:{stage_name}")
            return ExecutionNodeStatus.NEEDS_REVIEW
    if latest and latest.outcome == NodeAttemptOutcome.RUNNING:
        _unknown(unknowns, "non_current_stage_has_running_attempt", f"stage_history:{stage_name}")
        return ExecutionNodeStatus.NEEDS_REVIEW
    if task_status == TaskStatus.DONE.value:
        _unknown(unknowns, "terminal_stage_attempt_missing", f"stage_history:{stage_name}")
        return ExecutionNodeStatus.NEEDS_REVIEW
    if task_status == TaskStatus.CANCELLED.value and latest:
        return ExecutionNodeStatus.CANCELLED
    return ExecutionNodeStatus.PENDING


def map_legacy_task_to_graph(task: dict[str, Any]) -> ExecutionGraphSnapshot:
    """Project a frozen legacy plan to a sequential graph without reading presets.

    The projection is deterministic and side-effect free. It does not persist a
    plan, update a task, or produce a scheduler claim candidate.
    """

    task_id = task.get("id") if isinstance(task.get("id"), str) and task.get("id") else "unknown-task"
    plan_id = f"legacy-shadow:{task_id}"
    unknowns: list[UnknownLegacyData] = []
    source_plan = task.get("plan")
    if not isinstance(source_plan, dict) or not source_plan:
        source_plan = {}
        _unknown(unknowns, "plan_snapshot_missing", "plan", task.get("plan"))
    elif source_plan.get("legacy") is True:
        _unknown(unknowns, "plan_from_legacy_inference", "plan.legacy", True, severity="info")
    source_version = source_plan.get("version")
    source_version_supported = (
        isinstance(source_version, int)
        and not isinstance(source_version, bool)
        and source_version == 1
    )
    if not source_version_supported:
        _unknown(unknowns, "plan_source_version_unsupported", "plan.version", source_version)

    source_status = task.get("status")
    source_status = source_status.value if isinstance(source_status, TaskStatus) else source_status
    if not isinstance(source_status, str) or source_status not in _TASK_TO_PLAN_STATUS:
        _unknown(unknowns, "task_status_unknown", "status", source_status)
        plan_status = ExecutionPlanStatus.NEEDS_REVIEW
    else:
        plan_status = _TASK_TO_PLAN_STATUS[source_status]

    source_stages = source_plan.get("stages")
    if not isinstance(source_stages, list) or not source_stages:
        _unknown(unknowns, "plan_stages_missing", "plan.stages", source_stages)
        source_stages = []
        plan_status = ExecutionPlanStatus.NEEDS_REVIEW
    if not source_version_supported:
        plan_status = ExecutionPlanStatus.NEEDS_REVIEW

    stage_records: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    name_to_node_ids: dict[str, list[str]] = {}
    nodes: list[ExecutionNode] = []
    raw_stage_routes = task.get("stage_routes", {})
    if not isinstance(raw_stage_routes, dict):
        _unknown(unknowns, "stage_routes_not_object", "stage_routes", raw_stage_routes)
        raw_stage_routes = {}
    legacy_permission_contracts = source_plan.get("legacy_permission_contracts", {})
    if not isinstance(legacy_permission_contracts, dict):
        legacy_permission_contracts = {}
        _unknown(unknowns, "legacy_permission_contracts_invalid", "plan.legacy_permission_contracts")

    for position, raw_stage in enumerate(source_stages):
        if not isinstance(raw_stage, dict):
            _unknown(unknowns, "stage_snapshot_not_object", f"plan.stages[{position}]", raw_stage)
            continue

        raw_name = raw_stage.get("name")
        source_name = raw_name if isinstance(raw_name, str) and raw_name else None
        if source_name is None or not _STAGE_KEY.fullmatch(source_name):
            _unknown(unknowns, "stage_key_invalid", f"plan.stages[{position}].name", raw_name)
            base_key = f"legacy_stage_{position + 1}"
            source_name = None
        else:
            base_key = source_name
        node_key = base_key
        if node_key in seen_keys:
            node_key = f"{base_key}__duplicate_{position + 1}"
            _unknown(unknowns, "duplicate_stage_key", f"plan.stages[{position}].name", base_key)
        seen_keys.add(node_key)
        node_id = f"{plan_id}:node:{position:04d}"

        permission_status = "declared"
        old_contract = legacy_permission_contracts.get(base_key)
        if isinstance(old_contract, dict):
            old_status = old_contract.get("status")
            if old_status == "needs_review":
                permission_status = "needs_review"
                _unknown(unknowns, "legacy_permission_contract_needs_review", f"plan.legacy_permission_contracts.{base_key}")
            elif old_status == "legacy_inferred":
                permission_status = "legacy_inferred"
                _unknown(
                    unknowns,
                    "legacy_permission_contract_inferred",
                    f"plan.legacy_permission_contracts.{base_key}",
                    severity="info",
                )

        contract_lists: dict[str, list[str]] = {}
        for field in ("required_permissions", "required_capabilities", "session_permissions_max"):
            values, valid = _list_of_strings(raw_stage.get(field))
            if field not in raw_stage or not valid:
                if permission_status != "needs_review":
                    permission_status = "unknown"
                _unknown(unknowns, "stage_permission_contract_missing_or_invalid", f"plan.stages[{position}].{field}", raw_stage.get(field))
            contract_lists[field] = values

        role = raw_stage.get("role") if isinstance(raw_stage.get("role"), str) else ""
        executor = raw_stage.get("default_executor") if isinstance(raw_stage.get("default_executor"), str) else ""
        if not role:
            _unknown(unknowns, "stage_role_unknown", f"plan.stages[{position}].role", raw_stage.get("role"))
        if not executor:
            _unknown(unknowns, "stage_executor_unknown", f"plan.stages[{position}].default_executor", raw_stage.get("default_executor"))
        human_gate = raw_stage.get("human_gate", False)
        if not isinstance(human_gate, bool):
            _unknown(unknowns, "stage_human_gate_invalid", f"plan.stages[{position}].human_gate", human_gate)
            human_gate = False
        label = raw_stage.get("label") if isinstance(raw_stage.get("label"), str) and raw_stage.get("label") else base_key
        instruction = raw_stage.get("prompt_contract") if isinstance(raw_stage.get("prompt_contract"), str) else ""
        acceptance = raw_stage.get("acceptance") if isinstance(raw_stage.get("acceptance"), str) else None
        if "acceptance" in raw_stage and not isinstance(raw_stage.get("acceptance"), str):
            _unknown(unknowns, "stage_acceptance_invalid", f"plan.stages[{position}].acceptance", raw_stage.get("acceptance"))
        allow_subplans = raw_stage.get("allow_subplans", False)
        if not isinstance(allow_subplans, bool):
            _unknown(unknowns, "stage_allow_subplans_invalid", f"plan.stages[{position}].allow_subplans", allow_subplans)
            allow_subplans = False
        for field in ("model", "effort", "pinned_agent_id", "workspace_ref"):
            value = raw_stage.get(field)
            if value is not None and not isinstance(value, str):
                _unknown(unknowns, "stage_contract_field_invalid", f"plan.stages[{position}].{field}", value)

        model = raw_stage.get("model") if isinstance(raw_stage.get("model"), str) else None
        effort = raw_stage.get("effort") if isinstance(raw_stage.get("effort"), str) else None
        pinned_agent_id = raw_stage.get("pinned_agent_id") if isinstance(raw_stage.get("pinned_agent_id"), str) else None
        effective_route: dict[str, Any] = {}
        if source_name in raw_stage_routes:
            raw_route = raw_stage_routes[source_name]
            try:
                override = StageRouteOverride.model_validate(raw_route)
                effective_route = override.model_dump(exclude_unset=True)
                routed = route_stage(StageDef.model_validate(raw_stage), effective_route)
            except (ValidationError, ValueError) as exc:
                _unknown(
                    unknowns,
                    "stage_route_invalid",
                    f"stage_routes.{source_name}",
                    {"value": raw_route, "error": str(exc)},
                )
                effective_route = {}
            else:
                executor = routed.default_executor
                model = routed.model
                effort = routed.effort
                human_gate = routed.human_gate
                contract_lists["required_capabilities"] = list(routed.required_capabilities)
                pinned_agent_id = routed.pinned_agent_id

        on_reject = raw_stage.get("on_reject")
        retry_policy = {"on_reject": on_reject} if isinstance(on_reject, str) else {}
        node = ExecutionNode(
            node_id=node_id,
            plan_id=plan_id,
            node_key=node_key,
            position=position,
            node_type="human_gate" if human_gate else ("agent" if executor else "unknown"),
            title=label,
            instruction=instruction,
            acceptance=acceptance,
            role=role,
            executor=executor,
            model=model,
            effort=effort,
            required_permissions=contract_lists["required_permissions"],
            required_capabilities=contract_lists["required_capabilities"],
            session_permissions_max=contract_lists["session_permissions_max"],
            pinned_agent_id=pinned_agent_id,
            effective_route=effective_route,
            workspace_ref=(raw_stage.get("workspace_ref")
                           if isinstance(raw_stage.get("workspace_ref"), str) else "base"),
            repo=task.get("repo") if isinstance(task.get("repo"), str) else None,
            resource_key=(task.get("repo") if isinstance(task.get("repo"), str) else None),
            human_gate=human_gate,
            requires_verdict=raw_stage.get("requires_verdict") is True,
            allow_subplans=allow_subplans,
            retry_policy=retry_policy,
            permission_contract_status=permission_status,
            source_stage_snapshot=deepcopy(raw_stage),
        )
        nodes.append(node)
        stage_records.append({
            "source_name": source_name,
            "node_id": node_id,
            "node_key": node_key,
            "human_gate": human_gate,
            "executor": executor,
            "retry_policy": retry_policy,
            "original_index": position,
        })
        if source_name is not None:
            name_to_node_ids.setdefault(source_name, []).append(node_id)

    for route_name, route_value in raw_stage_routes.items():
        if not isinstance(route_name, str) or len(name_to_node_ids.get(route_name, [])) != 1:
            _unknown(unknowns, "stage_route_stage_not_in_plan", f"stage_routes.{route_name}", route_value)

    edges: list[DependencyEdge] = []
    for previous, current in zip(stage_records, stage_records[1:]):
        if current["original_index"] != previous["original_index"] + 1:
            continue
        edge_index = len(edges)
        edges.append(DependencyEdge(
            edge_id=f"{plan_id}:edge:{edge_index:04d}",
            plan_id=plan_id,
            from_node_id=previous["node_id"],
            to_node_id=current["node_id"],
        ))

    stage_history = task.get("stage_history", [])
    if not isinstance(stage_history, list):
        _unknown(unknowns, "stage_history_not_list", "stage_history", stage_history)
        stage_history = []

    attempts: list[NodeAttempt] = []
    attempt_ids: set[str] = set()
    ordinal_by_node: dict[str, int] = {}
    attempt_for_legacy_id: dict[tuple[str, str], list[int]] = {}
    artifact_refs: list[ExecutionArtifactRef] = []
    artifact_refs.append(ExecutionArtifactRef(
        artifact_id=f"{plan_id}:artifact:task-aggregate",
        task_id=task_id,
        plan_id=plan_id,
        source_kind="task_aggregate",
        source_path="artifacts",
        owner_attribution="root_aggregate",
        payload=deepcopy(task.get("artifacts", {})),
    ))
    if task.get("artifacts"):
        _unknown(
            unknowns,
            "task_artifact_node_attribution_unknown",
            "artifacts",
            task.get("artifacts"),
        )

    def add_stage_artifact_refs(
        item: dict[str, Any],
        history_index: int,
        *,
        node_id: str | None,
        attempt_id: str | None,
    ) -> None:
        attribution = "stage_attempt" if node_id and attempt_id else "unknown"
        artifact_id_base = f"{plan_id}:artifact:history:{history_index:04d}"
        if "artifacts" in item:
            artifact_refs.append(ExecutionArtifactRef(
                artifact_id=f"{artifact_id_base}:artifacts",
                task_id=task_id,
                plan_id=plan_id,
                node_id=node_id,
                attempt_id=attempt_id,
                source_kind="stage_attempt" if attribution == "stage_attempt" else "unmapped_stage_attempt",
                source_path=f"stage_history[{history_index}].artifacts",
                owner_attribution=attribution,
                payload=deepcopy(item["artifacts"]),
            ))
        if "attachment_ids" in item:
            artifact_refs.append(ExecutionArtifactRef(
                artifact_id=f"{artifact_id_base}:attachments",
                task_id=task_id,
                plan_id=plan_id,
                node_id=node_id,
                attempt_id=attempt_id,
                source_kind="stage_attachment_ids" if attribution == "stage_attempt" else "unmapped_stage_attempt",
                source_path=f"stage_history[{history_index}].attachment_ids",
                owner_attribution=attribution,
                payload=deepcopy(item["attachment_ids"]),
            ))

    for history_index, item in enumerate(stage_history):
        if not isinstance(item, dict):
            _unknown(unknowns, "stage_attempt_not_object", f"stage_history[{history_index}]", item)
            continue
        stage_name = item.get("stage")
        matching_nodes = name_to_node_ids.get(stage_name, []) if isinstance(stage_name, str) else []
        if len(matching_nodes) != 1:
            code = "attempt_stage_unknown" if not isinstance(stage_name, str) else (
                "attempt_stage_ambiguous" if len(matching_nodes) > 1 else "attempt_stage_not_in_plan"
            )
            _unknown(unknowns, code, f"stage_history[{history_index}].stage", stage_name)
            if _attempt_outcome(item.get("outcome")) == NodeAttemptOutcome.UNKNOWN:
                _unknown(unknowns, "attempt_outcome_unknown", f"stage_history[{history_index}].outcome", item.get("outcome"))
            add_stage_artifact_refs(item, history_index, node_id=None, attempt_id=None)
            continue

        node_id = matching_nodes[0]
        ordinal = ordinal_by_node.get(node_id, 0) + 1
        ordinal_by_node[node_id] = ordinal
        source_attempt_id = item.get("attempt_id")
        legacy_attempt_id = source_attempt_id if isinstance(source_attempt_id, str) and source_attempt_id else None
        if legacy_attempt_id is None:
            attempt_id = f"{plan_id}:attempt:{node_id.rsplit(':', 1)[-1]}:{ordinal:04d}"
            _unknown(unknowns, "attempt_id_missing", f"stage_history[{history_index}].attempt_id")
            synthetic = True
        elif legacy_attempt_id in attempt_ids:
            attempt_id = f"{plan_id}:duplicate-attempt:{history_index:04d}"
            _unknown(unknowns, "attempt_id_duplicate", f"stage_history[{history_index}].attempt_id", legacy_attempt_id)
            synthetic = True
        else:
            attempt_id = legacy_attempt_id
            synthetic = False
        attempt_ids.add(attempt_id)

        raw_outcome = item.get("outcome")
        outcome = _attempt_outcome(raw_outcome)
        if outcome == NodeAttemptOutcome.UNKNOWN:
            _unknown(unknowns, "attempt_outcome_unknown", f"stage_history[{history_index}].outcome", raw_outcome)

        permissions = {key: deepcopy(item[key]) for key in _PERMISSION_SNAPSHOT_FIELDS if key in item}
        capabilities: dict[str, Any] = {}
        for field in _CAPABILITY_SNAPSHOT_FIELDS:
            if field not in item:
                continue
            values, valid = _list_of_strings(item[field])
            if not valid:
                _unknown(unknowns, "attempt_capability_snapshot_invalid", f"stage_history[{history_index}].{field}", item[field])
            capabilities[field] = values
        stage_config = item.get("stage_config") if isinstance(item.get("stage_config"), dict) else {}
        if "stage_config" in item and not isinstance(item.get("stage_config"), dict):
            _unknown(unknowns, "attempt_stage_config_invalid", f"stage_history[{history_index}].stage_config")
        session_ref = _safe_session_ref(item.get("session_ref"), unknowns, f"stage_history[{history_index}].session_ref")
        input_manifest_sha256 = item.get("input_manifest_sha256")
        if input_manifest_sha256 is not None and (
            not isinstance(input_manifest_sha256, str)
            or not re.fullmatch(r"[a-f0-9]{64}", input_manifest_sha256)
        ):
            _unknown(unknowns, "attempt_input_manifest_digest_invalid", f"stage_history[{history_index}].input_manifest_sha256", input_manifest_sha256)
            input_manifest_sha256 = None
        attempt = NodeAttempt(
            attempt_id=attempt_id,
            legacy_attempt_id=legacy_attempt_id,
            plan_id=plan_id,
            node_id=node_id,
            ordinal=ordinal,
            worker_id=item.get("worker_id") if isinstance(item.get("worker_id"), str) else None,
            agent_id=item.get("agent_id") if isinstance(item.get("agent_id"), str) else None,
            instance_id=(item.get("agent_instance_id") if isinstance(item.get("agent_instance_id"), str)
                         else item.get("instance_id") if isinstance(item.get("instance_id"), str) else None),
            executor=item.get("executor") if isinstance(item.get("executor"), str) else None,
            outcome=outcome,
            legacy_outcome=raw_outcome if isinstance(raw_outcome, str) else None,
            verdict=item.get("verdict") if isinstance(item.get("verdict"), str) else None,
            permission_snapshot=permissions,
            capability_snapshot=capabilities,
            stage_config_snapshot=deepcopy(stage_config),
            started_at=item.get("started_at") if isinstance(item.get("started_at"), str) else None,
            finished_at=item.get("finished_at") if isinstance(item.get("finished_at"), str) else None,
            session_ref=session_ref,
            result_summary=item.get("summary") if isinstance(item.get("summary"), str) else None,
            input_manifest_sha256=input_manifest_sha256,
            source_history_index=history_index,
            synthetic=synthetic,
        )
        attempts.append(attempt)
        if legacy_attempt_id:
            attempt_for_legacy_id.setdefault((node_id, legacy_attempt_id), []).append(len(attempts) - 1)
        add_stage_artifact_refs(item, history_index, node_id=node_id, attempt_id=attempt_id)

    session_refs = task.get("session_refs", {})
    if not isinstance(session_refs, dict):
        _unknown(unknowns, "session_refs_not_object", "session_refs", session_refs)
        session_refs = {}
    current_stage = task.get("current_stage") if isinstance(task.get("current_stage"), str) else None

    for stage_name, raw_ref in session_refs.items():
        if not isinstance(stage_name, str) or len(name_to_node_ids.get(stage_name, [])) != 1:
            _unknown(unknowns, "session_ref_stage_unknown", f"session_refs.{stage_name}", raw_ref)
            continue
        node_id = name_to_node_ids[stage_name][0]
        ref = raw_ref if isinstance(raw_ref, dict) else {}
        if not isinstance(raw_ref, dict):
            _unknown(unknowns, "session_ref_not_object", f"session_refs.{stage_name}", raw_ref)
        safe_ref = _safe_session_ref(raw_ref, unknowns, f"session_refs.{stage_name}")
        claim_id = ref.get("claim_id")
        candidates: list[int] = []
        if isinstance(claim_id, str) and claim_id:
            candidates = attempt_for_legacy_id.get((node_id, claim_id), [])

        if len(candidates) == 1:
            index = candidates[0]
            attempts[index] = attempts[index].model_copy(update={
                "session_ref": {**attempts[index].session_ref, **safe_ref},
            })
            continue

        is_active_current = (
            not candidates
            and isinstance(claim_id, str)
            and bool(claim_id)
            and stage_name == current_stage
            and source_status == TaskStatus.RUNNING.value
        )
        if is_active_current:
            ordinal = ordinal_by_node.get(node_id, 0) + 1
            ordinal_by_node[node_id] = ordinal
            synthetic_id = claim_id if claim_id not in attempt_ids else f"{plan_id}:active:{ordinal:04d}"
            if synthetic_id != claim_id:
                _unknown(unknowns, "active_attempt_id_duplicate", f"session_refs.{stage_name}.claim_id", claim_id)
            attempt_ids.add(synthetic_id)
            attempts.append(NodeAttempt(
                attempt_id=synthetic_id,
                legacy_attempt_id=claim_id,
                plan_id=plan_id,
                node_id=node_id,
                ordinal=ordinal,
                worker_id=ref.get("worker_id") if isinstance(ref.get("worker_id"), str) else None,
                executor=ref.get("executor") if isinstance(ref.get("executor"), str) else (
                    task.get("stage_executor") if stage_name == current_stage and isinstance(task.get("stage_executor"), str) else None
                ),
                outcome=NodeAttemptOutcome.RUNNING,
                session_ref=safe_ref,
                source_history_index=None,
                synthetic=True,
            ))
            _unknown(unknowns, "active_attempt_synthesized_from_session_ref", f"session_refs.{stage_name}", severity="info")
            continue

        # With no claim id, a single historical attempt is the only safe owner.
        node_attempt_indexes = [index for index, attempt in enumerate(attempts) if attempt.node_id == node_id]
        if not claim_id and len(node_attempt_indexes) == 1:
            index = node_attempt_indexes[0]
            attempts[index] = attempts[index].model_copy(update={
                "session_ref": {**attempts[index].session_ref, **safe_ref},
            })
            continue

        code = "session_ref_owner_ambiguous" if candidates or len(node_attempt_indexes) > 1 else "session_ref_owner_unknown"
        _unknown(unknowns, code, f"session_refs.{stage_name}", raw_ref)

    task_lease = task.get("lease_expires_at")
    if task_lease is not None:
        current_nodes = name_to_node_ids.get(current_stage, []) if current_stage else []
        running_indexes = [
            index for index, attempt in enumerate(attempts)
            if len(current_nodes) == 1
            and attempt.node_id == current_nodes[0]
            and attempt.outcome == NodeAttemptOutcome.RUNNING
        ]
        locked_worker = task.get("locked_by_worker_id")
        owner_matches = (
            len(running_indexes) == 1
            and (not locked_worker or attempts[running_indexes[0]].worker_id == locked_worker)
        )
        if owner_matches and isinstance(task_lease, str):
            index = running_indexes[0]
            attempts[index] = attempts[index].model_copy(update={"lease_expires_at": task_lease})
        else:
            _unknown(unknowns, "legacy_task_lease_owner_unknown", "lease_expires_at", task_lease)

    # The legacy schema can contain multiple apparently-running attempts. Keep
    # the newest one active in the shadow view and classify earlier ones.
    by_node: dict[str, list[int]] = {}
    for index, attempt in enumerate(attempts):
        if attempt.outcome == NodeAttemptOutcome.RUNNING:
            by_node.setdefault(attempt.node_id, []).append(index)
    for node_id, running_indexes in by_node.items():
        if len(running_indexes) > 1:
            for index in running_indexes[:-1]:
                attempts[index] = attempts[index].model_copy(update={"outcome": NodeAttemptOutcome.UNKNOWN})
            _unknown(unknowns, "multiple_running_attempts_for_node", f"nodes.{node_id}.attempts")

    task_status = source_status if isinstance(source_status, str) else ""
    attempt_groups: dict[str, list[NodeAttempt]] = {}
    for attempt in attempts:
        attempt_groups.setdefault(attempt.node_id, []).append(attempt)

    stage_by_id = {record["node_id"]: record for record in stage_records}
    projected_nodes: list[ExecutionNode] = []
    for node in nodes:
        record = stage_by_id[node.node_id]
        status = _node_status(task_status, current_stage, record, attempt_groups.get(node.node_id, []), unknowns)
        if task_status not in _TASK_TO_PLAN_STATUS:
            status = ExecutionNodeStatus.NEEDS_REVIEW
        projected_nodes.append(node.model_copy(update={"status": status}))

    if source_stages and len(name_to_node_ids.get(current_stage, [])) != 1:
        _unknown(unknowns, "current_stage_not_in_plan", "current_stage", current_stage)
        plan_status = ExecutionPlanStatus.NEEDS_REVIEW
    if not source_plan:
        plan_status = ExecutionPlanStatus.NEEDS_REVIEW

    source_workflow = task.get("workflow_type") if isinstance(task.get("workflow_type"), str) else None
    if source_workflow is None:
        _unknown(unknowns, "workflow_type_missing", "workflow_type", task.get("workflow_type"))
    manifest = {"source": "legacy_task.plan", "plan": deepcopy(source_plan)}
    retry_budget = {
        field: task[field]
        for field in ("max_retries", "max_review_rounds")
        if field in task
    }
    if retry_budget:
        manifest["legacy_task_retry_budget"] = retry_budget
        _unknown(
            unknowns,
            "legacy_retry_budget_is_task_scoped",
            "max_retries/max_review_rounds",
            retry_budget,
            severity="info",
        )
    retry_counters = {
        field: task[field]
        for field in ("retry_count", "review_round")
        if field in task
    }
    if retry_counters:
        _unknown(
            unknowns,
            "legacy_retry_counters_not_node_attributed",
            "retry_count/review_round",
            retry_counters,
        )
    plan = ExecutionPlan(
        plan_id=plan_id,
        task_id=task_id,
        depth=0,
        schema_version=EXECUTION_GRAPH_SCHEMA_VERSION,
        revision=1,
        status=plan_status,
        source_preset=source_workflow,
        manifest_json=manifest,
        manifest_sha256=canonical_json_sha256(manifest),
        sealed_at=None,
        permission_ceiling_snapshot=[],
        created_at=task.get("created_at") if isinstance(task.get("created_at"), str) else None,
    )
    if task.get("allow_subtasks"):
        _unknown(
            unknowns,
            "legacy_task_subtask_permission_not_node_scoped",
            "allow_subtasks",
            task.get("allow_subtasks"),
        )
    if source_status in {TaskStatus.QUEUED.value, TaskStatus.RUNNING.value, TaskStatus.BLOCKED.value,
                         TaskStatus.IN_REVIEW.value, TaskStatus.DONE.value, TaskStatus.FAILED.value,
                         TaskStatus.CANCELLED.value}:
        _unknown(
            unknowns,
            "root_plan_permission_ceiling_not_in_legacy_snapshot",
            "plan.permission_ceiling_snapshot",
            severity="info",
        )

    return ExecutionGraphSnapshot(
        schema_version=EXECUTION_GRAPH_SCHEMA_VERSION,
        plan=plan,
        nodes=projected_nodes,
        edges=edges,
        attempts=attempts,
        artifact_refs=artifact_refs,
        unknowns=unknowns,
    )


def project_task_status(graph: ExecutionGraphSnapshot) -> TaskStatus | None:
    """Project graph execution facts to the legacy root-task status enum."""

    plan_status = graph.plan.status
    if plan_status == ExecutionPlanStatus.NEEDS_REVIEW:
        return None
    if plan_status in _TERMINAL_TASK_TO_STATUS:
        return _TERMINAL_TASK_TO_STATUS[plan_status]

    statuses = {node.status for node in graph.nodes}
    if ExecutionNodeStatus.RUNNING in statuses:
        return TaskStatus.RUNNING
    if statuses & {ExecutionNodeStatus.READY, ExecutionNodeStatus.ASSIGNED}:
        return TaskStatus.QUEUED
    if ExecutionNodeStatus.IN_REVIEW in statuses or plan_status == ExecutionPlanStatus.IN_REVIEW:
        return TaskStatus.IN_REVIEW
    if plan_status == ExecutionPlanStatus.DRAFT:
        return TaskStatus.DRAFT
    if plan_status == ExecutionPlanStatus.BLOCKED or statuses & {
        ExecutionNodeStatus.BLOCKED,
        ExecutionNodeStatus.FAILED,
        ExecutionNodeStatus.STALE,
    }:
        return TaskStatus.BLOCKED
    if plan_status == ExecutionPlanStatus.SEALED:
        return TaskStatus.QUEUED
    if statuses and statuses <= {ExecutionNodeStatus.SUCCEEDED, ExecutionNodeStatus.SKIPPED}:
        return TaskStatus.IN_REVIEW
    if any(status == ExecutionNodeStatus.NEEDS_REVIEW for status in statuses):
        return None
    return None


def _artifact_payloads(task: dict[str, Any], graph: ExecutionGraphSnapshot) -> tuple[bool, bool]:
    root_refs = [ref for ref in graph.artifact_refs if ref.source_kind == "task_aggregate"]
    expected_root = task.get("artifacts", {})
    root_matches = len(root_refs) == 1 and root_refs[0].payload == expected_root

    expected_stage: list[tuple[str, Any]] = []
    history = task.get("stage_history", [])
    if isinstance(history, list):
        for index, item in enumerate(history):
            if isinstance(item, dict):
                if "artifacts" in item:
                    expected_stage.append((f"stage_history[{index}].artifacts", item["artifacts"]))
                if "attachment_ids" in item:
                    expected_stage.append((f"stage_history[{index}].attachment_ids", item["attachment_ids"]))
    actual_stage = [
        (ref.source_path, ref.payload)
        for ref in graph.artifact_refs
        if ref.source_kind != "task_aggregate"
    ]
    return root_matches, expected_stage == actual_stage


def observe_legacy_task(task: dict[str, Any]) -> GraphShadowObservation:
    """Return shadow graph and parity evidence without modifying the task."""

    graph = map_legacy_task_to_graph(task)
    projected = project_task_status(graph)
    raw_status = task.get("status")
    source_status = raw_status.value if isinstance(raw_status, TaskStatus) else str(raw_status or "")
    status_parity = None if projected is None or source_status not in _TASK_TO_PLAN_STATUS else projected.value == source_status
    root_artifact_parity, stage_artifact_parity = _artifact_payloads(task, graph)
    return GraphShadowObservation(
        graph=graph,
        source_task_status=source_status,
        projected_task_status=projected.value if projected else None,
        status_parity=status_parity,
        task_artifact_parity=root_artifact_parity,
        stage_artifact_parity=stage_artifact_parity,
        artifact_parity=root_artifact_parity and stage_artifact_parity,
    )
