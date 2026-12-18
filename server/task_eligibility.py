"""Advisory pull-worker matching from the Hub's current, reported inputs."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from shared.workflows import effective_capabilities, task_stage


_PUBLIC_REASON_MESSAGES = {
    "missing_permissions": "No eligible worker has the permissions required by this stage.",
    "missing_capabilities": "No eligible worker advertises all capabilities required by this stage.",
    "offline": "Matching workers are offline.",
    "no_capacity": "Matching workers are at their concurrency limit.",
    "executor_capacity": "Matching executors are at their concurrency limit.",
    "draining": "Matching workers are draining and will not accept new tasks.",
    "preferred_worker_online": "The preferred worker is online; other workers are deferred.",
    "agent_paused": "The registered agent is paused.",
    "agent_unregistered": "The worker has no active registered agent instance for this project.",
    "pinned_agent_unavailable": "The pinned agent is unavailable for this stage.",
    "registry_candidate_unavailable": "No registered agent is currently eligible for this stage.",
}

_REGISTRY_REASON_MAP = {
    "no_project_grant": "missing_permissions",
    "missing_permissions": "missing_permissions",
    "session_permissions_max_excludes_required": "missing_permissions",
    "missing_capabilities": "missing_capabilities",
    "missing_live_capabilities": "missing_capabilities",
    "offline": "offline",
    "no_capacity": "no_capacity",
    "agent_paused": "agent_paused",
    "pin_mismatch": "pinned_agent_unavailable",
    "pinned_agent_not_registered_for_executor": "pinned_agent_unavailable",
    "sensitive_permission_requires_human_agent": "missing_permissions",
    "executor_unavailable": "missing_capabilities",
}


def _registry_candidate_diagnostics(
    task: dict[str, Any], workers: list[dict[str, Any]], dependencies: dict[str, str | None],
    registry: dict[str, list[dict[str, Any]]], *, generated_at: str, lease_seconds: int,
    claimable_stage: bool, dot_dispatches: list[dict[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return registry authorization results grouped by live worker.

    The legacy eligibility view intentionally accepts unregistered workers when
    automatic assignment is disabled.  Callers only provide ``registry`` when
    the project is using the grant-backed assignment path, so this helper can
    share the exact candidate checks used by that dispatcher without changing
    the legacy claim contract.
    """
    from .agent_registry.shadow import _new_candidate_evaluations

    stage = task_stage(task)
    workers_by_id = {worker["id"]: worker for worker in workers}
    agents = registry.get("agents", [])
    instances = registry.get("instances", [])
    grants = registry.get("grants", [])
    agent_running: dict[str, int] = {}
    for instance in instances:
        worker = workers_by_id.get(instance["worker_id"], {})
        if instance["executor"] == "*":
            running = int(worker.get("running_count", 0))
        else:
            running = int(worker.get("running_by_executor", {}).get(instance["executor"], 0))
        agent_id = instance["agent_id"]
        agent_running[agent_id] = agent_running.get(agent_id, 0) + running

    incomplete = [dep for dep in task["depends_on"] if dependencies.get(dep) != "done"]
    task_rejection = (
        "workflow_approval_required" if not claimable_stage else
        "dependencies_incomplete" if incomplete else None
    )
    stage_route = task.get("stage_routes", {}).get(stage.name, {})
    route_pin = stage_route.get("pinned_agent_id") if isinstance(stage_route, dict) else None
    pinned_agent_id = stage.pinned_agent_id or route_pin
    preferred_worker_id = task.get("preferred_worker_id")
    preferred_worker = workers_by_id.get(preferred_worker_id, {})
    cutoff = (datetime.fromisoformat(generated_at) - timedelta(seconds=lease_seconds)).isoformat()
    preferred_worker_online = bool(preferred_worker_id and (
        preferred_worker.get("liveness_until") and preferred_worker["liveness_until"] > generated_at
        if preferred_worker.get("node_kind") == "push_mcp" else
        preferred_worker.get("last_heartbeat_at") and preferred_worker["last_heartbeat_at"] >= cutoff
    ))
    _, evaluated = _new_candidate_evaluations(
        task, stage, workers_by_id, agents, instances, grants, pinned_agent_id,
        task_rejection, agent_running, dot_dispatches or [], preferred_worker_id,
        preferred_worker_online,
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for candidate in evaluated:
        worker_id = candidate.get("worker_id")
        if worker_id:
            grouped.setdefault(worker_id, []).append(candidate)
    return grouped


def _append_public_reason(
    info: dict[str, Any], code: str, *, worker_ids: list[str] | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    if any(reason.get("code") == code for reason in info["reasons"]):
        return
    reason: dict[str, Any] = {
        "code": code,
        "message": _PUBLIC_REASON_MESSAGES.get(code, "No eligible worker is currently available."),
    }
    if worker_ids:
        reason["worker_ids"] = sorted(set(worker_ids))
    if details:
        reason.update(details)
    info["reasons"].append(reason)


def _set_primary_claim_reason(info: dict[str, Any]) -> None:
    """Expose one stable, actionable reason for compact dashboard clients."""
    generic = {"workers_temporarily_unavailable", "no_matching_worker"}
    selected = next((reason for reason in info["reasons"] if reason.get("code") not in generic), None)
    info["claim_reason"] = selected


def eligibility_snapshot(
    task: dict[str, Any], workers: list[dict[str, Any]], dependencies: dict[str, str | None],
    *, generated_at: str, lease_seconds: int, claimable_stage: bool,
    dot_routing: dict[str, list[dict[str, Any]]] | None = None,
    dot_enabled: bool = False, dot_worker_id: str = "dot",
    registry: dict[str, list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    required = effective_capabilities(
        task["required_capabilities"], task["stage_executor"],
        workflow_type=task["workflow_type"], current_stage=task["current_stage"],
        plan=task["plan"], stage_routes=task["stage_routes"],
    )
    info: dict[str, Any] = {
        "advisory": True, "generated_at": generated_at, "stage": task["current_stage"],
        "executor": task["stage_executor"], "required_capabilities": sorted(required),
        "required_permissions": sorted(task_stage(task).required_permissions),
        "permission_aware": registry is not None,
        "state": "blocked", "reasons": [], "workers": [],
        "matching_worker_ids": [], "available_worker_ids": [],
        "unknown_inputs": ["worker_repo_allowlist", "worker_installed_adapters", "next_claim_available_executors"],
        "claim_reason": None,
    }
    stage = task_stage(task)
    if stage.human_gate or task["stage_executor"] == "human":
        info.update(state="human_gate", reasons=[{
            "code": "human_approval_required", "message": "This stage requires a human gate decision.",
        }])
        _set_primary_claim_reason(info)
        return info
    if task["status"] != "queued":
        info.update(state="not_queued", reasons=[{
            "code": "task_not_queued", "message": f"Task is {task['status']}; workers claim queued tasks.",
        }])
        _set_primary_claim_reason(info)
        return info
    if not claimable_stage:
        info["reasons"].append({"code": "workflow_approval_required", "message": "Design approval is required before this stage."})
    incomplete = [dep for dep in task["depends_on"] if dependencies.get(dep) != "done"]
    if incomplete:
        info["reasons"].append({"code": "dependencies_incomplete", "message": "Dependencies must be done first.", "task_ids": incomplete})
    task_blocked = bool(info["reasons"])
    preferred = task.get("preferred_worker_id")
    cutoff = (datetime.fromisoformat(generated_at) - timedelta(seconds=lease_seconds)).isoformat()
    home = next((w for w in workers if w["id"] == preferred), {})
    home_online = bool(
        home.get("liveness_until") and home["liveness_until"] > generated_at
        if home.get("node_kind") == "push_mcp" else
        home.get("last_heartbeat_at") and home["last_heartbeat_at"] >= cutoff
    )
    if task["stage_executor"] == "dot":
        # Push dispatch is independent of pull-worker matching. Read only the
        # same public routing facts as prepare_dot_dispatches, never enqueue it.
        routing = dot_routing or {}
        dispatches = routing.get("dispatches", [])
        current = next((d for d in dispatches if d["task_id"] == task["id"]
                        and d["stage"] == task["current_stage"]), None)
        info["unknown_inputs"] = ["dot_client_fetch_and_delivery"]
        if current:
            info["state"] = "push_assigned"
            info["reasons"].append({"code": "awaiting_push_fetch", "message": "An explicit Dot dispatch already exists; waiting for the assigned client to fetch it."})
            _set_primary_claim_reason(info)
            return info
        checks = [
            (not dot_enabled, "dot_dispatch_disabled", "Dot dispatch is disabled on this Hub."),
            (task["permission_mode"] != "readonly", "dot_requires_readonly", "Dot dispatch requires a readonly stage."),
            (not required <= {"dot", "adviser", "readonly"}, "dot_capabilities_rejected", "Dot only supports dot/adviser/readonly capabilities."),
            ((task["repo"] or "_none") not in {g["project_key"] for g in routing.get("project_grants", [])},
             "dot_project_grant_missing", "Grant Dot access to this project before dispatch."),
            (home_online and preferred != dot_worker_id, "preferred_worker_online", "The preferred worker is still online."),
            (bool(dispatches), "dot_capacity_reserved", "Dot already has an active dispatch."),
        ]
        for rejected, code, message in checks:
            if rejected:
                info["reasons"].append({"code": code, "message": message})
        project = task["repo"] or "_none"
        event = "task.resumed" if any(h["stage"] == task["current_stage"] for h in task["stage_history"]) else "task.assigned"
        active_events = {
            s["event_name"] for s in routing.get("subscriptions", [])
            if s["project_key"] == project and s["status"] == "active" and s["expires_at"] > generated_at
        }
        if event == "task.resumed" and event not in active_events:
            event = "task.assigned"
        if event not in active_events:
            info["reasons"].append({"code": "active_subscription_missing", "message": f"Register or renew an active {event} subscription for this project."})
        if not info["reasons"]:
            info.update(state="push_dispatchable", reasons=[{
                "code": "awaiting_push_dispatch", "message": "Dot routing is ready; waiting for an explicit dispatch. Pull claims cannot run this stage.",
            }])
        _set_primary_claim_reason(info)
        return info

    registry_by_worker = _registry_candidate_diagnostics(
        task, workers, dependencies, registry,
        generated_at=generated_at, lease_seconds=lease_seconds,
        claimable_stage=claimable_stage,
    ) if registry is not None else {}

    for worker in workers:
        if worker.get("node_kind") == "push_mcp":
            continue
        caps = set(worker["capabilities"])
        missing = sorted(required - caps)
        reasons = []
        if missing:
            reasons.append("missing_capabilities")
        else:
            info["matching_worker_ids"].append(worker["id"])
        if not worker["online"]:
            reasons.append("offline")
        if worker["draining"]:
            reasons.append("draining")
        if worker["running_count"] >= worker["max_concurrency"]:
            reasons.append("no_capacity")
        executor = task["stage_executor"]
        if not executor or executor == "auto":
            executor = next((name for name in ("codex", "antigravity") if name in caps), None)
        if executor is None:
            reasons.append("executor_unavailable")
        else:
            limit = worker["executor_concurrency"].get(executor)
            if limit is not None and worker["running_by_executor"].get(executor, 0) >= limit:
                reasons.append("executor_capacity")
        if home_online and worker["id"] != preferred:
            reasons.append("preferred_worker_online")
        worker_info: dict[str, Any] = {
            "worker_id": worker["id"], "missing_capabilities": missing, "reasons": reasons,
        }
        registry_candidates = registry_by_worker.get(worker["id"], [])
        if registry is not None:
            worker_info["registry_candidates"] = registry_candidates
            denied = [candidate for candidate in registry_candidates if not candidate.get("allowed")]
            allowed = [candidate for candidate in registry_candidates if candidate.get("allowed")]
            # A worker can expose more than one registered executor.  Keep it
            # available when any matching instance is authorized, while showing
            # every denied candidate for the task-level evidence.
            if not allowed and denied:
                for candidate in denied:
                    registry_reason = candidate.get("reason")
                    public_reason = _REGISTRY_REASON_MAP.get(registry_reason)
                    if public_reason and public_reason not in reasons:
                        reasons.append(public_reason)
                    if registry_reason:
                        worker_info.setdefault("registry_reasons", []).append(registry_reason)
                    if candidate.get("missing_permissions"):
                        worker_info.setdefault("missing_permissions", set()).update(
                            candidate["missing_permissions"]
                        )
                    if candidate.get("missing_capabilities"):
                        worker_info.setdefault("missing_capabilities", set()).update(
                            candidate["missing_capabilities"]
                        )
                # The registry is the source of truth for auto-assignment. A
                # worker matching the legacy capability check but lacking a
                # registered candidate must not be advertised as claimable.
            elif not registry_candidates and not missing:
                reasons.append("missing_permissions")
                worker_info["registry_reasons"] = ["agent_unregistered"]
                worker_info["missing_permissions"] = sorted(task_stage(task).required_permissions)
            elif not allowed:
                # Keep the worker unavailable even when a newly added registry
                # rejection has no compact public mapping yet.
                reasons.append("registry_candidate_unavailable")
            if isinstance(worker_info.get("missing_permissions"), set):
                worker_info["missing_permissions"] = sorted(worker_info["missing_permissions"])
            if isinstance(worker_info.get("missing_capabilities"), set):
                worker_info["missing_capabilities"] = sorted(worker_info["missing_capabilities"])
        info["workers"].append(worker_info)
        if not reasons and not task_blocked:
            info["available_worker_ids"].append(worker["id"])
        elif reasons:
            # Surface worker-level blockers in the task-level diagnostic so
            # compact clients do not need to inspect every worker entry.
            public_codes = {
                reason for reason in reasons
                if reason in _PUBLIC_REASON_MESSAGES
            }
            for code in sorted(public_codes):
                details: dict[str, Any] = {}
                if code == "missing_permissions" and worker_info.get("missing_permissions"):
                    details["missing_permissions"] = worker_info["missing_permissions"]
                if code == "missing_capabilities" and worker_info.get("missing_capabilities"):
                    details["missing_capabilities"] = worker_info["missing_capabilities"]
                _append_public_reason(info, code, worker_ids=[worker["id"]], details=details)
    if task_blocked:
        _set_primary_claim_reason(info)
        return info
    if info["available_worker_ids"]:
        info["state"] = "candidate_available"
    elif info["matching_worker_ids"]:
        info["state"] = "waiting_for_worker"
        if not any(reason.get("code") == "workers_temporarily_unavailable" for reason in info["reasons"]):
            info["reasons"].append({
                "code": "workers_temporarily_unavailable",
                "message": "Matching workers are offline, draining, busy or reserved by affinity; see workers.reasons.",
            })
    else:
        info["state"] = "no_matching_worker"
        if not any(reason.get("code") == "no_matching_worker" for reason in info["reasons"]):
            info["reasons"].append({
                "code": "no_matching_worker",
                "message": "No registered pull worker advertises all required capabilities. Check stage routing or register a matching worker.",
            })
    _set_primary_claim_reason(info)
    return info
