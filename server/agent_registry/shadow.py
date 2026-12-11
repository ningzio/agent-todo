"""Read-only comparison between legacy worker eligibility and registry grants."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from shared.models import TaskStatus, WorkflowType
from shared.permissions import PERMISSION_GROUPS
from shared.workflows import effective_capabilities, pending_human_gate, task_stage

from .catalog import DEFAULT_WORKSPACE_ID, legacy_identity_pair


EXECUTOR_CAPABILITIES = frozenset({"codex", "antigravity", "cue", "dot"})
ACTIVE_DOT_DISPATCH_STATES = frozenset({"assigned", "wake_accepted", "claimed"})


def _worker_key(worker_id: str, executor: str) -> str:
    return f"{worker_id}:{executor}"


def _executor_limit(worker: dict[str, Any], executor: str) -> int | None:
    value = worker.get("executor_concurrency", {}).get(executor)
    return int(value) if value is not None else None


def _executor_running(worker: dict[str, Any], executor: str) -> int:
    return int(worker.get("running_by_executor", {}).get(executor, 0))


def _has_global_capacity(worker: dict[str, Any]) -> bool:
    limit = worker.get("max_concurrency")
    return limit is None or int(worker.get("running_count", 0)) < int(limit)


def _has_executor_capacity(worker: dict[str, Any], executor: str) -> bool:
    limit = _executor_limit(worker, executor)
    return limit is None or _executor_running(worker, executor) < limit


def _has_agent_capacity(
    agent: dict[str, Any], instance: dict[str, Any], worker: dict[str, Any], executor: str,
    agent_running: int,
) -> bool:
    if not _has_global_capacity(worker):
        return False
    agent_limit = agent.get("max_concurrency")
    if agent_limit is not None and agent_running >= agent_limit:
        return False
    executor_limits = [
        value for value in (_executor_limit(worker, executor), instance.get("max_concurrency"))
        if value is not None
    ]
    return not executor_limits or _executor_running(worker, executor) < min(
        int(value) for value in executor_limits
    )


def _available_executors(worker: dict[str, Any]) -> list[str]:
    if not _has_global_capacity(worker):
        return []
    capabilities = set(worker.get("capabilities", []))
    configured = worker.get("executor_concurrency", {})
    candidates = sorted(capabilities & EXECUTOR_CAPABILITIES)
    if configured:
        candidates = sorted(set(candidates) & set(configured))
    return [name for name in candidates if _has_executor_capacity(worker, name)]


def _task_is_legacy_claimable(task: dict[str, Any], stage) -> bool:
    if stage.human_gate or stage.default_executor == "human":
        return False
    if task["workflow_type"] != WorkflowType.DESIGN_FIRST.value:
        return True
    return stage.name == "design" or bool(
        task.get("session_refs", {}).get("design_review", {}).get("approved_at")
    )


def _dependencies_done(task: dict[str, Any], task_statuses: dict[str, str]) -> bool:
    return all(task_statuses.get(dep) == TaskStatus.DONE.value for dep in task.get("depends_on", []))


def _task_rejection(task: dict[str, Any], stage, task_statuses: dict[str, str]) -> str | None:
    if not _task_is_legacy_claimable(task, stage):
        return "workflow_approval_required"
    if not _dependencies_done(task, task_statuses):
        return "dependencies_incomplete"
    return None


def _affinity_online(worker: dict[str, Any], generated_at: str, lease_seconds: int) -> bool:
    if worker.get("node_kind") == "push_mcp":
        return bool(worker.get("liveness_until") and worker["liveness_until"] > generated_at)
    cutoff = (datetime.fromisoformat(generated_at) - timedelta(seconds=lease_seconds)).isoformat()
    return bool(worker.get("last_heartbeat_at") and worker["last_heartbeat_at"] >= cutoff)


def _live_workers(workers: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {worker["id"]: worker for worker in workers}


def _legacy_candidates(
    task: dict[str, Any],
    stage,
    workers: list[dict[str, Any]],
    task_statuses: dict[str, str],
    dot_dispatches: list[dict[str, Any]],
    generated_at: str,
    lease_seconds: int,
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    if task["status"] != TaskStatus.QUEUED.value:
        return [], []
    if not _task_is_legacy_claimable(task, stage):
        return [], []
    if not _dependencies_done(task, task_statuses):
        return [], []

    executor = stage.default_executor
    required = effective_capabilities(
        task.get("required_capabilities", []),
        executor,
        workflow_type=task["workflow_type"],
        current_stage=task["current_stage"],
        plan=task.get("plan"),
        stage_routes=task.get("stage_routes"),
    )
    available_workers = _live_workers(workers)
    preferred = task.get("preferred_worker_id")
    preferred_is_online = bool(preferred and _affinity_online(
        available_workers.get(preferred, {}), generated_at, lease_seconds,
    ))
    old: list[dict[str, str]] = []
    rejected: list[dict[str, str]] = []

    if executor == "dot":
        active = [
            dispatch for dispatch in dot_dispatches
            if dispatch.get("task_id") == task["id"]
            and dispatch.get("stage") == stage.name
            and dispatch.get("status") in ACTIVE_DOT_DISPATCH_STATES
        ]
        active_worker_ids = {dispatch.get("worker_id") for dispatch in active}
        for worker in workers:
            if worker.get("node_kind") != "push_mcp":
                continue
            if worker["id"] not in active_worker_ids:
                rejected.append({
                    "candidate": _worker_key(worker["id"], "dot"),
                    "reason": "no_active_dot_dispatch",
                })
                continue
            if not worker.get("online"):
                rejected.append({"candidate": _worker_key(worker["id"], "dot"), "reason": "offline"})
                continue
            if not set(required) <= set(worker.get("capabilities", [])):
                rejected.append({"candidate": _worker_key(worker["id"], "dot"), "reason": "missing_capabilities"})
                continue
            old.append({"candidate": _worker_key(worker["id"], "dot"), "worker_id": worker["id"], "executor": "dot"})
        return old, rejected

    for worker in workers:
        if worker.get("node_kind") == "push_mcp":
            continue
        actual_executor = executor
        if executor == "auto":
            actual_executor = next((name for name in ("codex", "antigravity")
                                    if name in worker.get("capabilities", [])), "auto")
        candidate_key = _worker_key(worker["id"], actual_executor)
        if not worker.get("online"):
            rejected.append({"candidate": candidate_key, "reason": "offline"})
            continue
        if worker.get("draining"):
            rejected.append({"candidate": candidate_key, "reason": "draining"})
            continue
        if preferred_is_online and worker["id"] != preferred:
            rejected.append({"candidate": candidate_key, "reason": "preferred_worker_online"})
            continue
        if not _has_global_capacity(worker):
            rejected.append({"candidate": candidate_key, "reason": "no_capacity"})
            continue
        if not set(required) <= set(worker.get("capabilities", [])):
            rejected.append({"candidate": candidate_key, "reason": "missing_capabilities"})
            continue

        available = _available_executors(worker)
        if executor == "auto":
            # Match TaskEngine.claim's compatibility choice for auto stages.
            selected = next((name for name in ("codex", "antigravity")
                             if name in worker.get("capabilities", [])), None)
            executors = [selected] if selected in available else []
        else:
            executors = [executor] if executor in available else []
        if not executors:
            rejected.append({"candidate": candidate_key, "reason": "executor_unavailable"})
            continue
        old.extend({
            "candidate": _worker_key(worker["id"], actual_executor),
            "worker_id": worker["id"],
            "executor": actual_executor,
        } for actual_executor in executors)
    return old, rejected


def _project_grant(
    grants: list[dict[str, Any]], project_id: str | None, agent_id: str,
) -> dict[str, Any] | None:
    return next((grant for grant in grants if grant["agent_id"] == agent_id
                 and grant["project_id"] == project_id and grant["enabled"]
                 and grant["workspace_id"] == DEFAULT_WORKSPACE_ID), None)


def _new_candidate_evaluations(
    task: dict[str, Any],
    stage,
    workers_by_id: dict[str, dict[str, Any]],
    agents: list[dict[str, Any]],
    instances: list[dict[str, Any]],
    grants: list[dict[str, Any]],
    pinned_agent_id: str | None,
    task_rejection: str | None,
    agent_running: dict[str, int],
    dot_dispatches: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    executor = stage.default_executor
    project_id = task.get("repo")
    required_permissions = set(stage.required_permissions)
    session_max = set(stage.session_permissions_max)
    required_capabilities = set(stage.required_capabilities)
    agent_by_id = {agent["id"]: agent for agent in agents}
    evaluated: list[dict[str, Any]] = []
    allowed: list[dict[str, Any]] = []

    if executor == "human" or stage.human_gate:
        return allowed, [{"agent_id": "human-ning", "reason": "human_node_not_in_scope"}]

    for instance in instances:
        actual_executor = executor if instance["executor"] == "*" else instance["executor"]
        if executor != "auto" and actual_executor != executor:
            continue
        if executor == "auto" and actual_executor not in EXECUTOR_CAPABILITIES - {"dot"}:
            continue

        agent = agent_by_id.get(instance["agent_id"])
        if agent is None:
            continue
        worker = workers_by_id.get(instance["worker_id"])
        candidate = {
            "candidate": _worker_key(instance["worker_id"], actual_executor),
            "agent_id": agent["id"],
            "agent_instance_id": instance["id"],
            "display_name": agent["display_name"],
            "identity_source": instance["identity_source"],
            "worker_id": instance["worker_id"],
            "executor": actual_executor,
        }
        grant = _project_grant(grants, project_id, agent["id"])
        if grant is None:
            candidate.update(reason="no_project_grant", missing_permissions=sorted(required_permissions))
        else:
            available_permissions = set(agent["permissions"]) & set(grant["permissions"])
            missing_permissions = sorted(required_permissions - available_permissions)
            if missing_permissions:
                candidate.update(reason="missing_permissions", missing_permissions=missing_permissions)
            elif not required_permissions <= session_max:
                candidate.update(
                    reason="session_permissions_max_excludes_required",
                    missing_permissions=sorted(required_permissions - session_max),
                )
            else:
                needed_capabilities = required_capabilities | {actual_executor}
                missing_capabilities = sorted(needed_capabilities - set(agent["capabilities"]))
                missing_live_capabilities = sorted(
                    needed_capabilities - set(worker["capabilities"])
                ) if worker else []
                if missing_capabilities:
                    candidate.update(reason="missing_capabilities", missing_capabilities=missing_capabilities)
                elif missing_live_capabilities:
                    candidate.update(reason="missing_live_capabilities",
                                     missing_capabilities=missing_live_capabilities)
                elif agent["status"] != "active" or instance["status"] != "active":
                    candidate.update(reason="agent_paused")
                elif pinned_agent_id and agent["id"] != pinned_agent_id:
                    candidate.update(reason="pin_mismatch", pinned_agent_id=pinned_agent_id)
                elif task_rejection:
                    candidate.update(reason=task_rejection)
                elif worker is None or not worker.get("online") or worker.get("draining"):
                    candidate.update(reason="offline")
                else:
                    reserved_dispatches = sum(
                        1 for dispatch in dot_dispatches
                        if actual_executor == "dot"
                        and dispatch.get("worker_id") == instance["worker_id"]
                        and dispatch.get("task_id") != task["id"]
                        and dispatch.get("status") in {"assigned", "wake_accepted"}
                    )
                    current_agent_running = agent_running.get(agent["id"], 0) + reserved_dispatches
                    if not _has_agent_capacity(
                        agent, instance, worker, actual_executor, current_agent_running,
                    ):
                        candidate.update(
                            reason="no_capacity",
                            agent_running=current_agent_running,
                            reserved_dispatches=reserved_dispatches,
                        )
                    else:
                        candidate.update(
                            allowed=True,
                            permissions_snapshot=sorted(available_permissions),
                            effective_session_permissions=sorted(available_permissions & session_max),
                            required_capabilities=sorted(needed_capabilities),
                            agent_running=current_agent_running,
                            reserved_dispatches=reserved_dispatches,
                            capacity_limits={
                                "agent": agent.get("max_concurrency"),
                                "instance": instance.get("max_concurrency"),
                                "worker": worker.get("max_concurrency"),
                                "executor": _executor_limit(worker, actual_executor),
                            },
                        )
                        allowed.append(candidate)
        evaluated.append(candidate)

    if pinned_agent_id and not any(item["agent_id"] == pinned_agent_id for item in evaluated):
        evaluated.append({
            "agent_id": pinned_agent_id,
            "reason": "pinned_agent_not_registered_for_executor",
            "pinned_agent_id": pinned_agent_id,
        })
    return allowed, evaluated


def _candidate_differences(
    old: list[dict[str, str]], new: list[dict[str, Any]], evaluations: list[dict[str, Any]],
    old_rejections: list[dict[str, str]],
) -> dict[str, list[dict[str, Any]]]:
    old_by_key = {item["candidate"]: item for item in old}
    new_by_key = {item["candidate"]: item for item in new}
    evaluated_by_key = {item["candidate"]: item for item in evaluations if item.get("candidate")}
    old_reasons = {item["candidate"]: item["reason"] for item in old_rejections}
    denied_by_new = []
    for key in sorted(old_by_key.keys() - new_by_key.keys()):
        result = evaluated_by_key.get(key, {})
        reason = result.get("reason", "agent_instance_not_registered")
        intentional = reason in {
            "no_project_grant", "missing_permissions", "session_permissions_max_excludes_required",
            "agent_paused", "pin_mismatch",
        }
        denied_by_new.append({
            **old_by_key[key],
            "new_reason": reason,
            "missing_permissions": result.get("missing_permissions", []),
            "missing_capabilities": result.get("missing_capabilities", []),
            "classification": "intentional_tightening" if intentional else "possible_false_block",
            "classification_basis": "declared_permission_grant_status_or_pin_policy" if intentional
                                    else "registry_mapping_capability_or_capacity_needs_review",
            "review_status": "policy_explained" if intentional else "needs_review",
        })
    allowed_by_new = []
    for key in sorted(new_by_key.keys() - old_by_key.keys()):
        allowed_by_new.append({
            **new_by_key[key],
            "legacy_reason": old_reasons.get(key, "legacy_auto_executor_selection"),
            "risk": "high",
            "classification": "high_risk_expansion",
        })
    return {
        "old_allowed_new_denied": denied_by_new,
        "old_denied_new_allowed": allowed_by_new,
    }


def _unmapped_attempts(
    tasks: list[dict[str, Any]], instances: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    mapped_pairs = {(instance["worker_id"], instance["executor"]) for instance in instances}
    reports = []
    for task in tasks:
        for attempt in task.get("stage_history", []):
            if attempt.get("agent_id") and attempt.get("agent_instance_id"):
                continue
            worker_id, executor = legacy_identity_pair(attempt)
            mapped = bool(worker_id and executor and (
                (worker_id, executor) in mapped_pairs or (worker_id, "*") in mapped_pairs
            ))
            partial = bool(attempt.get("agent_id") or attempt.get("agent_instance_id"))
            if mapped and not partial:
                continue
            reports.append({
                "task_id": task["id"],
                "attempt_id": attempt.get("attempt_id"),
                "stage": attempt.get("stage"),
                "worker_id": worker_id,
                "executor": executor,
                "agent_id": attempt.get("agent_id"),
                "agent_instance_id": attempt.get("agent_instance_id"),
                "reason": (
                    "partial_agent_ownership" if partial else
                    "missing_worker_or_executor" if not worker_id or not executor else
                    "no_seed_mapping"
                ),
            })
    return reports


def build_shadow_report(
    *,
    tasks: list[dict[str, Any]],
    workers: list[dict[str, Any]],
    registry: dict[str, list[dict[str, Any]]],
    dot_dispatches: list[dict[str, Any]],
    generated_at: str | None = None,
    lease_seconds: int = 90,
) -> dict[str, Any]:
    """Evaluate queued work without claiming, sending notifications, or issuing credentials."""
    generated_at = generated_at or datetime.now(timezone.utc).isoformat()
    worker_by_id = _live_workers(workers)
    agents = registry["agents"]
    instances = registry["instances"]
    grants = registry["grants"]
    task_statuses = {task["id"]: task["status"] for task in tasks}
    agent_running: dict[str, int] = {}
    for instance in instances:
        worker = worker_by_id.get(instance["worker_id"], {})
        running = (int(worker.get("running_count", 0)) if instance["executor"] == "*"
                   else _executor_running(worker, instance["executor"]))
        agent_id = instance["agent_id"]
        agent_running[agent_id] = agent_running.get(agent_id, 0) + running
    unmapped_attempts = _unmapped_attempts(tasks, instances)
    evaluations: list[dict[str, Any]] = []
    old_denied_new_allowed_count = 0
    old_allowed_new_denied_count = 0
    human_gates_preserved = 0
    unmapped_old_candidates = 0
    intentional_tightenings = 0
    possible_false_blocks = 0

    for task in tasks:
        status = task["status"]
        if status not in {TaskStatus.QUEUED.value, TaskStatus.IN_REVIEW.value}:
            continue
        stage = task_stage(task)
        if pending_human_gate(task):
            human_gates_preserved += 1
            evaluations.append({
                "task_id": task["id"],
                "project_id": task.get("repo"),
                "status": status,
                "stage": stage.name,
                "executor": stage.default_executor,
                "comparison": "human_gate_baseline",
                "legacy_decision": "await_human_decision",
                "shadow_decision": "not_evaluated_human_nodes_out_of_scope",
                "difference_types": [],
            })
            continue

        if status != TaskStatus.QUEUED.value:
            continue
        stage_route = task.get("stage_routes", {}).get(stage.name, {})
        route_pin = stage_route.get("pinned_agent_id") if isinstance(stage_route, dict) else None
        pinned_agent_id = stage.pinned_agent_id or route_pin
        old, old_rejected = _legacy_candidates(
            task, stage, workers, task_statuses, dot_dispatches, generated_at, lease_seconds,
        )
        task_rejection = _task_rejection(task, stage, task_statuses)
        new, rejected = _new_candidate_evaluations(
            task, stage, worker_by_id, agents, instances, grants, pinned_agent_id,
            task_rejection, agent_running,
            dot_dispatches,
        )
        differences = _candidate_differences(old, new, rejected, old_rejected)
        intentional_tightenings += sum(
            item["classification"] == "intentional_tightening"
            for item in differences["old_allowed_new_denied"]
        )
        possible_false_blocks += sum(
            item["classification"] == "possible_false_block"
            for item in differences["old_allowed_new_denied"]
        )
        old_allowed_new_denied_count += len(differences["old_allowed_new_denied"])
        old_denied_new_allowed_count += len(differences["old_denied_new_allowed"])
        mapped = {(instance["worker_id"], instance["executor"]) for instance in instances}
        unmapped_old_candidates += sum(
            1 for item in old
            if (item["worker_id"], item["executor"]) not in mapped
            and (item["worker_id"], "*") not in mapped
        )
        difference_types = [name for name, items in differences.items() if items]
        evaluations.append({
            "task_id": task["id"],
            "project_id": task.get("repo"),
            "status": status,
            "stage": stage.name,
            "executor": stage.default_executor,
            "pinned_agent_id": pinned_agent_id,
            "required_permissions": sorted(stage.required_permissions),
            "session_permissions_max": sorted(stage.session_permissions_max),
            "required_capabilities": sorted(stage.required_capabilities),
            "task_rejection": task_rejection,
            "legacy_candidates": old,
            "legacy_rejections": old_rejected,
            "shadow_candidates": new,
            "shadow_rejections": [item for item in rejected if not item.get("allowed")],
            "difference_types": difference_types,
            "differences": differences,
        })

    return {
        "report_version": 1,
        "generated_at": generated_at,
        "mode": "shadow_only",
        "dispatch_authority": "legacy_worker_and_dot_routes",
        "registry_mapping_trust": "legacy_self_reported",
        "registry_mapping_used_for_authorization": False,
        "policy_version": "agent_registry_v1_legacy_baseline_v1",
        "permission_groups": PERMISSION_GROUPS,
        "registry_snapshot": registry,
        "worker_snapshots": [{key: worker.get(key) for key in (
            "id", "node_kind", "online", "draining", "capabilities", "max_concurrency",
            "running_count", "executor_concurrency", "running_by_executor",
            "last_heartbeat_at", "liveness_until",
        )} for worker in workers],
        "legacy_capacity_source": "latest_worker_heartbeat_estimate",
        "legacy_affinity_seconds": lease_seconds,
        "side_effects": {"claims": 0, "notifications": 0, "credentials": 0},
        "summary": {
            "tasks_evaluated": len(evaluations),
            "old_allowed_new_denied_candidates": old_allowed_new_denied_count,
            "old_denied_new_allowed_candidates": old_denied_new_allowed_count,
            "high_risk_expansions": old_denied_new_allowed_count,
            "intentional_tightenings": intentional_tightenings,
            "possible_false_blocks": possible_false_blocks,
            "unmapped_legacy_candidates": unmapped_old_candidates,
            "unmapped_attempts": len(unmapped_attempts),
            "human_gates_preserved": human_gates_preserved,
        },
        "unmapped_attempts": unmapped_attempts,
        "tasks": evaluations,
    }
