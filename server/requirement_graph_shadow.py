"""Pure, side-effect-free mapper from frozen legacy stages into v2 graph rows."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from typing import Any

from shared.models import TaskStatus
from shared.requirement_graph import (
    Artifact,
    AttemptHistory,
    DependencyEdge,
    Node,
    Requirement,
    RequirementGraph,
    ResultSummary,
    canonical_json,
    manifest_digest,
)
from shared.requirement_templates import template_for_legacy_workflow
from shared.workflows import legacy_plan, task_stage


_EPOCH = "1970-01-01T00:00:00+00:00"


def _digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _attempt_owner(attempt: dict[str, Any]) -> tuple[str, str | None]:
    if attempt.get("human_principal_agent_id") or attempt.get("actor") == "admin":
        return "human", (attempt.get("actor") or attempt.get("human_principal_agent_id"))
    if attempt.get("worker_id"):
        return "worker", str(attempt["worker_id"])
    if attempt.get("agent_id"):
        return "agent", str(attempt["agent_id"])
    if attempt.get("executor") == "human":
        return "human", attempt.get("actor")
    return "unknown", None


def _stage_config(task: dict[str, Any], stage: dict[str, Any]) -> dict[str, Any]:
    # Reuse the same frozen-plan and routing resolver as legacy execution,
    # while leaving that execution path untouched.
    return task_stage(task, stage["name"]).model_dump()


def _latest_attempts_by_stage(history: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    for item in history:
        stage = item.get("stage")
        if stage:
            latest[str(stage)] = item
    return latest


def _node_status(
    *,
    task_status: TaskStatus,
    index: int,
    current_index: int,
    stage: dict[str, Any],
    latest_attempt: dict[str, Any] | None,
) -> str:
    if task_status == TaskStatus.DRAFT:
        return "pending"
    if task_status == TaskStatus.DONE:
        return "succeeded"
    if task_status == TaskStatus.CANCELLED:
        if index < current_index:
            return "succeeded"
        return "cancelled" if index == current_index else "pending"
    if index < current_index:
        return "succeeded"
    if index > current_index:
        return "pending"
    if task_status == TaskStatus.QUEUED:
        return "ready"
    if task_status == TaskStatus.RUNNING:
        return "running"
    if task_status == TaskStatus.BLOCKED:
        return "blocked"
    if task_status == TaskStatus.FAILED:
        return "failed"
    if task_status == TaskStatus.IN_REVIEW:
        if stage["kind"] == "approval":
            return "in_review"
        if stage.get("requires_verdict"):
            if latest_attempt and latest_attempt.get("outcome") == "completed" and latest_attempt.get("verdict"):
                return "succeeded"
            return "in_review"
        return "succeeded"
    raise ValueError(f"unsupported legacy task status {task_status.value!r}")


def _map_attempts_and_results(
    task: dict[str, Any],
    *,
    requirement_id: str,
    node_ids_by_stage: dict[str, str],
    manifest_sha256: str,
) -> tuple[list[AttemptHistory], list[ResultSummary], list[Artifact]]:
    attempts: list[AttemptHistory] = []
    summaries: list[ResultSummary] = []
    artifacts: list[Artifact] = []
    ordinal_by_node: defaultdict[str, int] = defaultdict(int)
    prior_attempt_by_node: dict[str, str] = {}
    legacy_history_artifacts: dict[str, list[tuple[str, str]]] = defaultdict(list)
    history = task.get("stage_history") or []
    for index, record in enumerate(history):
        stage_name = str(record.get("stage") or "")
        node_id = node_ids_by_stage.get(stage_name)
        if node_id is None:
            raise ValueError(f"stage_history entry {index} references unmapped stage {stage_name!r}")
        attempt_id = record.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError(f"stage_history entry {index} is missing its attempt_id")
        ordinal_by_node[node_id] += 1
        owner_kind, owner_id = _attempt_owner(record)
        stage_config = record.get("stage_config") or {}
        permissions = (
            record.get("required_permissions")
            or stage_config.get("required_permissions")
            or []
        )
        capabilities = (
            record.get("required_capabilities")
            or stage_config.get("required_capabilities")
            or []
        )
        input_digest = _digest({
            "task_id": task["id"],
            "title": task.get("title", ""),
            "description": task.get("description", ""),
            "acceptance_criteria": task.get("acceptance_criteria", ""),
            "stage": stage_name,
            "stage_config": stage_config,
        })
        attempt = AttemptHistory(
            attempt_id=attempt_id,
            task_id=str(task["id"]),
            requirement_id=requirement_id,
            node_id=node_id,
            ordinal=ordinal_by_node[node_id],
            owner_kind=owner_kind,
            owner_id=owner_id,
            executor=record.get("executor"),
            started_at=record.get("started_at"),
            # Legacy stage history does not retain the lease expiry. Leave it
            # unknown rather than synthesizing a timestamp from the v2 TTL.
            lease_expires_at=record.get("lease_expires_at"),
            finished_at=record.get("finished_at"),
            outcome=str(record.get("outcome") or "unknown"),
            verdict=record.get("verdict"),
            permissions_snapshot=list(permissions),
            capabilities_snapshot=list(capabilities),
            input_digest=input_digest,
            previous_attempt_id=prior_attempt_by_node.get(node_id),
            session_ref=dict(record.get("session_ref") or {}),
        )
        attempts.append(attempt)
        prior_attempt_by_node[node_id] = attempt_id

        summary_text = record.get("summary")
        if isinstance(summary_text, str) and summary_text:
            summaries.append(ResultSummary(
                summary_id=f"summary:{task['id']}:{attempt_id}",
                task_id=str(task["id"]),
                requirement_id=requirement_id,
                node_id=node_id,
                source_attempt_id=attempt_id,
                input_version=input_digest,
                outcome=attempt.outcome,
                verdict=attempt.verdict,
                summary=summary_text,
                created_at=attempt.finished_at or attempt.started_at,
            ))

        for name, payload in (record.get("artifacts") or {}).items():
            artifact_id = f"legacy-artifact:{task['id']}:{attempt_id}:{name}"
            artifacts.append(Artifact(
                artifact_id=artifact_id,
                task_id=str(task["id"]),
                requirement_id=requirement_id,
                node_id=node_id,
                attempt_id=attempt_id,
                name=str(name),
                legacy=True,
                legacy_payload=payload,
                created_at=attempt.finished_at or attempt.started_at,
            ))
            legacy_history_artifacts[str(name)].append((canonical_json(payload), artifact_id))

    # The task-level artifact dict is a merged compatibility projection. Keep
    # only entries that cannot be uniquely attributed to a single historical
    # stage attempt at the task root. A shared value across retries stays
    # root-owned because its originating attempt is ambiguous.
    for name, payload in (task.get("artifacts") or {}).items():
        matching = [
            artifact_id
            for candidate, artifact_id in legacy_history_artifacts.get(str(name), [])
            if candidate == canonical_json(payload)
        ]
        if len(matching) == 1:
            continue
        artifacts.append(Artifact(
            artifact_id=f"legacy-artifact:{task['id']}:root:{name}",
            task_id=str(task["id"]),
            name=str(name),
            legacy=True,
            legacy_payload=payload,
            created_at=task.get("updated_at") or task.get("created_at"),
        ))

    task_summary = task.get("result_summary")
    matching_summaries = [
        item for item in summaries if item.summary == task_summary
    ] if task_summary else []
    if task_summary and len(matching_summaries) != 1:
        summaries.append(ResultSummary(
            summary_id=f"summary:{task['id']}:root",
            task_id=str(task["id"]),
            requirement_id=requirement_id,
            input_version=manifest_sha256,
            outcome=TaskStatus(str(task["status"])).value,
            summary=str(task_summary),
            created_at=task.get("updated_at") or task.get("created_at"),
        ))
    return attempts, summaries, artifacts


def map_legacy_task_to_requirement_graph(task: dict[str, Any]) -> RequirementGraph:
    """Map an existing task into an immutable shadow RequirementGraph.

    The function only reads its input. It never updates SQLite, task status,
    stage history, dispatch state, notifications, or artifact storage.
    """
    if not task.get("id"):
        raise ValueError("legacy task requires an id")
    template = template_for_legacy_workflow(str(task.get("workflow_type") or ""))
    created_at = task.get("created_at") or task.get("updated_at") or _EPOCH
    raw_plan = task.get("plan") or legacy_plan(task)
    raw_stages = raw_plan.get("stages")
    if not isinstance(raw_stages, list) or not raw_stages:
        raise ValueError("legacy plan must contain at least one stage")
    stages = [_stage_config(task, dict(stage)) for stage in raw_stages]
    stage_names = [str(stage.get("name") or "") for stage in stages]
    if any(not name for name in stage_names) or len(stage_names) != len(set(stage_names)):
        raise ValueError("legacy plan stage names must be nonblank and unique")
    current_stage = str(task.get("current_stage") or "")
    if current_stage not in stage_names:
        raise ValueError(f"current_stage {current_stage!r} is absent from the frozen plan")
    task_status = TaskStatus(str(task["status"]))
    history = list(task.get("stage_history") or [])
    latest_attempts = _latest_attempts_by_stage(history)

    requirement_id = f"requirement:{task['id']}"
    node_ids_by_stage = {name: f"node:{task['id']}:{name}" for name in stage_names}
    manifest = {
        "mapper_version": 2,
        "source": "legacy_task_plan",
        "task": {
            "title": task.get("title", ""),
            "description": task.get("description", ""),
            "acceptance_criteria": task.get("acceptance_criteria", ""),
            "repo": task.get("repo"),
            "workflow_type": task.get("workflow_type"),
        },
        "plan": raw_plan,
        "stage_routes": task.get("stage_routes") or {},
    }
    manifest_sha256 = manifest_digest(manifest)
    current_index = stage_names.index(current_stage)
    node_rows: list[Node] = []
    warnings: list[str] = []
    for index, stage in enumerate(stages):
        stage_name = stage["name"]
        executor = stage.get("default_executor", "codex")
        human_gate = bool(stage.get("human_gate")) or executor == "human"
        requires_verdict = bool(stage.get("requires_verdict"))
        kind = "approval" if human_gate else "agent"
        reject_target = stage.get("on_reject")
        if reject_target == "block_human":
            on_reject = "needs_human"
        elif reject_target in node_ids_by_stage:
            on_reject = node_ids_by_stage[reject_target]
        elif reject_target in {None, "needs_human"}:
            on_reject = reject_target
        else:
            on_reject = None
            if reject_target:
                warnings.append(
                    f"legacy on_reject target {reject_target!r} on stage {stage_name!r} "
                    "is preserved in legacy_stage_config and is not activated in the shadow graph"
                )
        required_permissions = list(stage.get("required_permissions") or [])
        session_permissions = list(
            stage.get("session_permissions_max") or required_permissions
        )
        dependencies = [] if index == 0 else [node_ids_by_stage[stage_names[index - 1]]]
        status = _node_status(
            task_status=task_status,
            index=index,
            current_index=current_index,
            stage={
                **stage,
                "kind": kind,
                "requires_verdict": requires_verdict,
            },
            latest_attempt=latest_attempts.get(stage_name),
        )
        node_rows.append(Node(
            node_id=node_ids_by_stage[stage_name],
            task_id=str(task["id"]),
            requirement_id=requirement_id,
            node_key=stage_name,
            instruction=str(stage.get("prompt_contract") or task.get("description") or ""),
            acceptance=str(task.get("acceptance_criteria") or ""),
            kind=kind,
            execution_mode="interactive" if human_gate else "auto",
            status=status,
            depends_on=dependencies,
            can_expand=False,
            permission_mode=stage.get("default_permission", "readonly"),
            required_permissions=required_permissions,
            required_capabilities=list(stage.get("required_capabilities") or []),
            session_permissions_max=session_permissions,
            # Legacy plans do not prove the clean-worktree / remote-SHA / MR
            # contract required by v2, so do not promote that gate implicitly.
            require_code_delivery=False,
            require_verdict=requires_verdict or human_gate,
            required_gate=requires_verdict or human_gate,
            on_reject=on_reject,
            max_reject_rounds=2,
            legacy_stage_config=stage,
        ))

    current_node = next(node for node in node_rows if node.node_key == current_stage)
    if task_status == TaskStatus.DRAFT:
        requirement_status = "draft"
    elif task_status == TaskStatus.QUEUED:
        requirement_status = "sealed"
    elif task_status in {TaskStatus.RUNNING, TaskStatus.BLOCKED}:
        requirement_status = "running"
    elif task_status == TaskStatus.IN_REVIEW:
        requirement_status = "needs_review" if current_node.status == "in_review" else "awaiting_acceptance"
    elif task_status == TaskStatus.DONE:
        requirement_status = "succeeded"
    elif task_status == TaskStatus.FAILED:
        requirement_status = "failed"
    elif task_status == TaskStatus.CANCELLED:
        requirement_status = "cancelled"
    else:
        raise ValueError(f"unsupported legacy task status {task_status.value!r}")

    requirement = Requirement(
        requirement_id=requirement_id,
        task_id=str(task["id"]),
        depth=0,
        template_key=template.key,
        template_revision=template.revision,
        manifest=manifest,
        manifest_sha256=manifest_sha256,
        status=requirement_status,
        # Legacy stage permissions vary per Node. Do not promote their union
        # into a Requirement-wide capability ceiling during a shadow mapping.
        permission_ceiling_snapshot=[],
        created_by=task.get("created_by"),
        created_at=str(created_at),
    )
    dependencies = [
        DependencyEdge(
            requirement_id=requirement_id,
            node_id=node.node_id,
            depends_on_node_id=dependency_id,
        )
        for node in node_rows
        for dependency_id in node.depends_on
    ]
    attempt_history, summaries, artifacts = _map_attempts_and_results(
        task,
        requirement_id=requirement_id,
        node_ids_by_stage=node_ids_by_stage,
        manifest_sha256=manifest_sha256,
    )
    return RequirementGraph(
        requirements=[requirement],
        nodes=node_rows,
        dependencies=dependencies,
        attempt_history=attempt_history,
        result_summaries=summaries,
        artifacts=artifacts,
        mapping_warnings=warnings,
    )


def project_task_status(graph: RequirementGraph) -> TaskStatus:
    """Project shadow graph state into the existing TaskStatus vocabulary."""
    root = next(requirement for requirement in graph.requirements if requirement.depth == 0)
    all_nodes = graph.nodes
    if root.status == "cancelled":
        return TaskStatus.CANCELLED
    if root.status == "draft":
        return TaskStatus.DRAFT
    if root.status == "failed" or any(node.status == "failed" for node in all_nodes):
        return TaskStatus.FAILED
    if any(node.status == "blocked" for node in all_nodes):
        return TaskStatus.BLOCKED
    if root.status in {"running", "waiting_children"} or any(
        node.status in {"running", "waiting_children"} for node in all_nodes
    ):
        return TaskStatus.RUNNING
    if root.status in {"awaiting_acceptance", "needs_review"} or any(
        node.status == "in_review" for node in all_nodes
    ):
        return TaskStatus.IN_REVIEW
    if root.status == "succeeded" and all(
        node.status in {"succeeded", "skipped"} for node in all_nodes
    ):
        return TaskStatus.DONE
    if root.status == "sealed" or any(node.status == "ready" for node in all_nodes):
        return TaskStatus.QUEUED
    if all(node.status in {"cancelled", "skipped"} for node in all_nodes):
        return TaskStatus.CANCELLED
    raise ValueError("RequirementGraph has no unambiguous legacy TaskStatus projection")


__all__ = ["map_legacy_task_to_requirement_graph", "project_task_status"]
