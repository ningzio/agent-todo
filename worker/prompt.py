"""Concise prompt builder for Codex / Antigravity task execution."""

from __future__ import annotations

from typing import Any

from shared.agent_plugin import HARNESSES, INSTRUCTIONS, SKILLS, VERSION
from shared.workflows import task_stage

from .worktree import (
    WorktreeHandle,
    has_isolated_graph_output,
    is_readonly_graph_repo,
    is_strictly_readonly,
)


def build_prompt(
    task: dict[str, Any], handle: WorktreeHandle, *, is_resume: bool
) -> str:
    tid = task["id"]
    stage = task.get("current_stage") or "execute"
    stage_guidance = ""
    policy = task_stage(task) if task.get("plan") else None
    role_guidance = ""
    if policy:
        role_guidance = f"Role: {policy.role}. {policy.prompt_contract}"
        if policy.requires_verdict:
            role_guidance += " Submit verdict=approved or changes_requested; process exit alone cannot approve this stage."
        role_guidance += " Read stage_history and artifacts in get_my_task for prior attempts and upstream reports/evidence."
    if task.get("workflow_type") == "design_first" and stage in {"design", "develop"}:
        stage_guidance = INSTRUCTIONS[stage]

    if is_resume:
        lines = [
            INSTRUCTIONS["resume"].format(tid=tid, stage=stage, references=INSTRUCTIONS["references"]),
        ]
        if handle.output_dir:
            lines.append(f"Writable scratch output directory: {handle.output_dir}")
        lines.extend([SKILLS["credentials"], stage_guidance, role_guidance])
        return "\n".join(filter(None, lines))

    readonly = is_strictly_readonly(task, handle)
    if readonly:
        perm_label = task["permission_mode"]
    elif not handle.is_git and task.get("permission_mode") == "readonly":
        perm_label = "workspace-write (scratch)"
    elif handle.is_git and handle.output_dir is not None and task.get("permission_mode") == "readonly":
        perm_label = "repo-readonly (writable scratch output)"
    else:
        perm_label = task["permission_mode"]

    lines = [
        f"You are executing AgentTodo task {tid}.",
        f"Title: {task['title']}",
        f"Workflow: {task['workflow_type']} | Stage: {stage} | Permission: {perm_label}",
    ]
    if handle.is_git and handle.branch_name:
        base = task.get("base_branch") or "default branch"
        lines.append(
            f"Repo: {task.get('repo')} | Feature branch: {handle.branch_name} (base: {base})"
        )
    lines.append(f"Working directory: {handle.workdir}")
    if handle.output_dir is not None and handle.output_dir != handle.workdir:
        lines.append(f"Writable output directory: {handle.output_dir}")

    if task.get("description"):
        lines += ["", "Description:", task["description"]]
    if task.get("acceptance_criteria"):
        lines += ["", "Acceptance criteria:", task["acceptance_criteria"]]
    if task.get("context_refs"):
        refs = "\n".join(f"- {r}" for r in task["context_refs"])
        lines += ["", "Context references:", refs]

    if stage == "review":
        delivery = INSTRUCTIONS["legacy-review"].format(base=task.get("base_branch") or "main")
    elif (
        not handle.is_git or stage == "research"
        or (task.get("permission_mode") == "readonly" and handle.output_dir is not None)
    ):
        delivery = INSTRUCTIONS["legacy-report"].format(out_dir=handle.output_dir or handle.workdir)
    elif readonly:
        delivery = INSTRUCTIONS["legacy-read"]
    else:
        delivery = INSTRUCTIONS["legacy-write"]
    lines.extend([
        "",
        INSTRUCTIONS["legacy"].format(
            tid=tid, references=INSTRUCTIONS["references"], delivery=delivery,
        ),
        SKILLS["credentials"],
    ])
    if stage_guidance:
        lines += ["", stage_guidance]
    if role_guidance:
        lines += ["", role_guidance]

    return "\n".join(lines)


def build_graph_prompt(
    task: dict[str, Any],
    node: dict[str, Any],
    handle: WorktreeHandle,
    *,
    attempt_id: str,
    fence: int,
    worker_id: str,
) -> str:
    """Build an execution prompt scoped to one fenced Requirement graph Node."""
    permission = task.get("permission_mode", "readonly")
    if has_isolated_graph_output(task, handle):
        permission_label = "repo-readonly with a writable node output directory"
    elif is_readonly_graph_repo(task, handle):
        permission_label = "repo-readonly"
    else:
        permission_label = permission
    stage = task.get("current_stage") or node.get("node_key") or "execute"
    lines = [
        f"Execute Requirement graph Node {node['node_id']} for AgentTodo task {task['id']}.",
        f"Title {task.get('title') or task['id']}",
        f"Stage {stage} | Permission {permission_label}",
        f"Worker ID {worker_id}",
        f"Attempt {attempt_id} | Fence {fence}",
        f"AgentTodo plugin {VERSION}",
        SKILLS["attempt"],
        SKILLS["credentials"],
    ]
    current_delivery = (task.get("_graph_execution") or {}).get("current_delivery")
    lines.extend(["", "CURRENT CODE INPUT (authoritative for this attempt)"])
    if current_delivery:
        lines.extend([
            f"Repository {current_delivery['repo']} | Checkout commit {current_delivery['commit_sha']}",
            "Source deliveries:",
        ])
        for delivery in current_delivery.get("source_attempts", []):
            lines.append(
                f"- Node {delivery['node_id']} attempt {delivery['attempt_id']} "
                f"(fence {delivery['fence']})"
            )
    else:
        lines.append("No upstream code delivery is bound to this attempt.")
    child_requirement = (task.get("_graph_execution") or {}).get("child_requirement")
    lines.append(SKILLS["worktree"])
    if node.get("can_expand") and not child_requirement:
        lines.extend([SKILLS["dispatch"], SKILLS["brief"]])
        if handle.is_git and permission == "workspace-write" and node.get("code_output") != "none":
            lines.append(INSTRUCTIONS["checkpoint"])
    if child_requirement:
        lines.extend([
            "",
            "SETTLED CHILD REQUIREMENT RESULTS",
            f"Requirement {child_requirement.get('requirement_id')} is {child_requirement.get('status')}.",
            SKILLS["integrate"],
        ])
        for child in child_requirement.get("nodes", []):
            attempt = child.get("attempt_id") or "no attempt"
            lines.append(
                f"- {child.get('node_key')} ({child.get('status')}, attempt {attempt}, "
                f"outcome {child.get('attempt_outcome') or 'unknown'})"
            )
            if child.get("summary"):
                summary = str(child["summary"])
                lines.append(summary[:2000] + (" [truncated]" if len(summary) > 2000 else ""))
            for artifact in child.get("artifacts", []):
                lines.append(
                    f"  Artifact {artifact.get('name')} | attachment {artifact.get('id')} | "
                    f"sha256 {artifact.get('sha256')}"
                )
    rework_feedback = node.get("rework_feedback")
    if rework_feedback:
        previous_attempt = rework_feedback.get("previous_attempt_id") or "unknown"
        previous_fence = rework_feedback.get("previous_fence")
        previous_outcome = rework_feedback.get("previous_outcome") or "unknown"
        previous_status = rework_feedback.get("previous_status") or "unknown"
        previous_reason = rework_feedback.get("previous_reason")
        lines.extend([
            "",
            "REWORK REQUIRED",
            "Orchestrator rework feedback",
            (
                f"This Node was reopened after previous attempt {previous_attempt} "
                f"(fence {previous_fence if previous_fence is not None else 'unknown'}) "
                f"ended with outcome `{previous_outcome}` and Node status `{previous_status}`."
            ),
        ])
        attempt_resolution = rework_feedback.get("previous_attempt_resolution")
        if attempt_resolution and attempt_resolution != "verified":
            resolution_reason = rework_feedback.get("previous_attempt_missing_reason") or "no verified attempt reference"
            lines.append(
                f"Previous target attempt resolution: {attempt_resolution} ({resolution_reason}); "
                "do not attribute any artifact to an unverified attempt."
            )
        trigger_status = rework_feedback.get("rework_trigger_status")
        if trigger_status and trigger_status != "verified_triggered":
            lines.append(
                f"Recorded rejection rework status: {trigger_status}; do not assume the rejection "
                "actually reopened this Node or that its delivery was frozen at rejection time."
            )
        if rework_feedback.get("source") == "on_reject":
            round_no = rework_feedback.get("rejection_round") or "unknown"
            max_rounds = rework_feedback.get("max_reject_rounds")
            lines.extend([
                (f"Rework round {round_no} of {max_rounds}." if max_rounds is not None
                 else f"Rework round {round_no}. There is no automatic rejection limit."),
                "Do not resubmit or restore the previous delivery unchanged. Make substantive changes that address this verdict.",
                "Rejected delivery attachment references (id / SHA-256):",
            ])
            artifacts = rework_feedback.get("rejected_artifacts") or []
            if artifacts:
                for artifact in artifacts:
                    lines.append(
                        f"- {artifact.get('name') or 'attachment'}: id={artifact.get('id')} "
                        f"sha256={artifact.get('sha256')}"
                    )
            else:
                lines.append("- No attachment was registered on the rejected attempt.")
            if rework_feedback.get("review_node_id"):
                lines.append(
                    f"Verdict source Node {rework_feedback['review_node_id']} "
                    f"attempt {rework_feedback.get('review_attempt_id') or 'unknown'} "
                    f"({rework_feedback.get('verdict') or 'verdict not recorded'})."
                )
            lines.extend(["Full verdict feedback (verbatim)", rework_feedback.get("reason") or "No rework reason was recorded."])
        else:
            lines.extend([
                "Rework reason and instructions",
                rework_feedback.get("reason") or "No rework reason was recorded.",
            ])
            artifacts = rework_feedback.get("rejected_artifacts") or []
            if artifacts:
                lines.append("Prior delivery attachment references (id / SHA-256):")
                for artifact in artifacts:
                    lines.append(
                        f"- {artifact.get('name') or 'attachment'}: id={artifact.get('id')} "
                        f"sha256={artifact.get('sha256')}"
                    )
            reset_reviews = rework_feedback.get("reset_reviews") or []
            if reset_reviews:
                lines.append(
                    "Reset review history (manual override; automatic rejection limits remain unchanged):"
                )
                for review in reset_reviews:
                    review_reason = review.get("reason") or "No review reason was recorded."
                    round_no = review.get("rejection_round")
                    max_rounds = review.get("max_reject_rounds")
                    round_text = (
                        f"; automatic rejection round {round_no} of {max_rounds}"
                        if round_no is not None and max_rounds is not None else ""
                    )
                    lines.append(
                        f"- Node {review.get('node_id')}, attempt "
                        f"{review.get('previous_attempt_id') or 'unknown'} "
                        f"({review.get('previous_outcome') or 'unknown'}{round_text}): {review_reason}"
                    )
        lines.append("Address this feedback while still satisfying the Node acceptance criteria.")
        if previous_reason:
            lines.extend(["Previous attempt outcome reason", str(previous_reason)])
    if handle.is_git and handle.branch_name:
        lines.append(
            f"Repo {task.get('repo')} | Attempt branch {handle.branch_name}"
        )
    if has_isolated_graph_output(task, handle):
        lines.append(f"Read-only repository working tree {handle.workdir}")
        lines.append(f"Writable output directory {handle.output_dir}")
        lines.append("Do not modify repository files. Write only to the Node output directory.")
    elif is_readonly_graph_repo(task, handle):
        lines.append(f"Read-only repository working tree {handle.workdir}")
        if handle.output_dir is not None:
            lines.append("No writable output directory is available to this executor.")
    else:
        lines.append(f"Working directory {handle.workdir}")
        if handle.output_dir is not None and handle.output_dir != handle.workdir:
            lines.append(f"Writable output directory {handle.output_dir}")
    if task.get("description"):
        lines.extend(["", "Task context", task["description"]])
    lines.extend([
        "",
        f"Node key {node.get('node_key') or node['node_id']}",
    ])
    approval_conditions = (task.get("_graph_execution") or {}).get(
        "upstream_approval_conditions", [],
    )
    if approval_conditions:
        lines.extend(["", "UPSTREAM APPROVAL CONDITIONS"])
        for condition in approval_conditions:
            source = condition.get("node_key") or condition.get("node_id") or "approval Node"
            lines.extend([
                f"Condition from approved Node {source} (attempt {condition.get('attempt_id') or 'unknown'}):",
                condition.get("note") or "No additional condition was recorded.",
            ])
    lines.extend([
        "",
        "Node instruction",
        node.get("instruction") or "Complete the assigned work for this Node.",
    ])
    if node.get("depends_on"):
        lines.extend(["", "Completed prerequisite Nodes", ", ".join(node["depends_on"])])
    if node.get("code_output") == "none":
        lines.extend([
            "",
            "This Node produces no repository code. Keep checkout HEAD and repository files unchanged; "
            "write reports, design previews, and test evidence only in the writable output directory. "
            "Do not commit or publish a code branch. The worker verifies the unchanged checkout before completion.",
        ])
    server_ops = (
        permission == "workspace-write"
        and (task.get("_graph_execution") or {}).get("server_ops") is True
    )
    lines.extend([
        "",
        INSTRUCTIONS["host" if server_ops else "confined"],
        f"If you need a human decision, call request_clarification with task_id={task['id']}, "
        f"node_id={node['node_id']}, attempt_id={attempt_id}, fence={fence}, and your question. "
        "Stop after the clarification request succeeds.",
        SKILLS["evidence"],
    ])
    harness = HARNESSES.get(task.get("stage_executor"), HARNESSES["codex"])
    if harness["completion"] == "worker":
        lines.append(INSTRUCTIONS["worker"])
    if node.get("require_verdict"):
        lines.append(INSTRUCTIONS["verdict" if node.get("acceptance") else "verdict-final"])
    if node.get("acceptance"):
        lines.extend([
            "",
            "MANDATORY NODE ACCEPTANCE CHECK",
            "Node acceptance criteria (verbatim)",
            node["acceptance"],
            "",
            INSTRUCTIONS["acceptance"],
        ])
    return "\n".join(lines)
