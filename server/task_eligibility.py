"""Advisory pull-worker matching from the Hub's current, reported inputs."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from shared.workflows import effective_capabilities, task_stage


def eligibility_snapshot(
    task: dict[str, Any], workers: list[dict[str, Any]], dependencies: dict[str, str | None],
    *, generated_at: str, lease_seconds: int, claimable_stage: bool,
    dot_routing: dict[str, list[dict[str, Any]]] | None = None,
    dot_enabled: bool = False, dot_worker_id: str = "dot",
) -> dict[str, Any]:
    required = effective_capabilities(
        task["required_capabilities"], task["stage_executor"],
        workflow_type=task["workflow_type"], current_stage=task["current_stage"],
        plan=task["plan"], stage_routes=task["stage_routes"],
    )
    info: dict[str, Any] = {
        "advisory": True, "generated_at": generated_at, "stage": task["current_stage"],
        "executor": task["stage_executor"], "required_capabilities": sorted(required),
        "state": "blocked", "reasons": [], "workers": [],
        "matching_worker_ids": [], "available_worker_ids": [],
        "unknown_inputs": ["worker_repo_allowlist", "worker_installed_adapters", "next_claim_available_executors"],
    }
    stage = task_stage(task)
    if stage.human_gate or task["stage_executor"] == "human":
        info.update(state="human_gate", reasons=[{
            "code": "human_approval_required", "message": "This stage requires a human gate decision.",
        }])
        return info
    if task["status"] != "queued":
        info.update(state="not_queued", reasons=[{
            "code": "task_not_queued", "message": f"Task is {task['status']}; workers claim queued tasks.",
        }])
        return info
    if not claimable_stage:
        info["reasons"].append({"code": "workflow_approval_required", "message": "Design approval is required before this stage."})
    incomplete = [dep for dep in task["depends_on"] if dependencies.get(dep) != "done"]
    if incomplete:
        info["reasons"].append({"code": "dependencies_incomplete", "message": "Dependencies must be done first.", "task_ids": incomplete})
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
        return info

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
        info["workers"].append({"worker_id": worker["id"], "missing_capabilities": missing, "reasons": reasons})
        if not reasons and not info["reasons"]:
            info["available_worker_ids"].append(worker["id"])
    if info["reasons"]:
        return info
    if info["available_worker_ids"]:
        info["state"] = "candidate_available"
    elif info["matching_worker_ids"]:
        info.update(state="waiting_for_worker", reasons=[{
            "code": "workers_temporarily_unavailable", "message": "Matching workers are offline, draining, busy or reserved by affinity; see workers.reasons.",
        }])
    else:
        info.update(state="no_matching_worker", reasons=[{
            "code": "no_matching_worker", "message": "No registered pull worker advertises all required capabilities. Check stage routing or register a matching worker.",
        }])
    return info
