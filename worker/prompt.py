"""Concise prompt builder for Codex / Antigravity task execution."""

from __future__ import annotations

from typing import Any

from shared.workflows import task_stage

from .worktree import (
    WorktreeHandle,
    has_isolated_graph_output,
    is_readonly_graph_repo,
    is_strictly_readonly,
)

REFERENCE_GUIDANCE = (
    "When the brief references other task IDs, first read their details and results with "
    "`agent_todo.get_task_detail(task_id=\"T-…\")`; follow result.next_offset as result_offset "
    "until null for the full result, and use `agent_todo.search_tasks` to discover related tasks."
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
    if task.get("workflow_type") == "design_first":
        if stage == "design":
            stage_guidance = (
                "Design stage only: produce UI mockups/static files in output_dir without modifying repository files. "
                "Upload the design previews as task attachments and describe the proposal in summary. "
                "Stop after submitting the design; human approval is required before development."
            )
        elif stage == "develop":
            stage_guidance = (
                "Implement the approved design from get_my_task.design (approval snapshot, summary and attachment_ids). "
                "Retrieve the approved design attachments with agent_todo.get_attachment before implementing."
            )

    if is_resume:
        return (
            f"Resume AgentTodo task {tid} (stage: {stage}).\n"
            f"First call MCP tool `agent_todo.get_my_task(task_id=\"{tid}\")` to read "
            "the latest clarification answer or review feedback.\n"
            f"{REFERENCE_GUIDANCE}\n"
            "Then address the feedback/requirements and finish by calling "
            "`agent_todo.submit_stage_result` (review requires verdict approved/changes_requested). "
            "Put reports/verification notes in summary; save screenshots/logs in output_dir, "
            "register output_files and upload bytes as attachments; never commit task evidence. "
            "For missing info/decisions, unclear acceptance, secret/redaction/security boundaries, "
            "unauthorized destructive operations or unexpected baseline conflicts, call "
            "`request_clarification` and STOP immediately; never bypass boundaries or guess."
            + (f" Writable scratch output directory: {handle.output_dir}" if handle.output_dir else "")
            + (f"\n{stage_guidance}" if stage_guidance else "")
            + (f"\n{role_guidance}" if role_guidance else "")
        )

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

    lines += [
        "",
        "Instructions (use the `agent_todo` MCP tools):",
        f"1. Call `get_my_task(task_id=\"{tid}\")` to inspect full task context and any prior history. "
        "Read the complete spec, acceptance criteria and clarification/review feedback before editing; "
        f"do not rely on the launch excerpt alone. {REFERENCE_GUIDANCE}",
        "2. Report brief milestones via `report_progress` only when meaningful. "
        "Describe concrete completed progress; avoid routine pings.",
        "3. For missing info/decisions, unclear acceptance, secret/redaction/security boundaries, "
        "unauthorized destructive operations or unexpected baseline conflicts, call "
        "`request_clarification(task_id, question)` and STOP immediately. Never bypass boundaries or guess. "
        "Do not work around denied permissions, expose secrets, choose redactions yourself, or continue "
        "editing/testing/publishing while waiting for an answer.",
        "4. Put reports/conclusions/verification notes in `submit_stage_result.summary`. Save screenshots/logs "
        "and deliverable files in output_dir and register absolute paths in `output_files`. Never commit task "
        "reports, evidence screenshots, review notes or temporary artifacts unless acceptance explicitly "
        "requires repository documentation. Upload screenshot/log bytes via `upload_attachment` or "
        "`submit_stage_result.attachments`; `output_files` are local references, not uploads. "
        "output_dir is the writable output directory above (the working directory for non-repo tasks). "
        "Keep deliverables outside the repository even when they document code verification.",
        f"5. Repository writes only on `agent/{tid}`; never switch to or modify main/master, never force-push. "
        "Readonly/research stages must not modify tracked repository files. Inspect the current branch "
        "before edits; preserve existing work and verify recent commits match the assigned base.",
    ]

    contract = (
        "6. Keep scope narrow; use `propose_followup_task` for unrelated work (draft). "
        "Always finish with `submit_stage_result` (`summary`; review requires `verdict`). "
        "Explain verification methods/results for each acceptance criterion, including limitations, "
        "in the summary so the next reviewer can check the evidence. "
    )
    if stage == "review":
        base = task.get("base_branch") or "main"
        contract += (
            f"Review against `{base}` (`git diff`), run relevant checks/tests, verify acceptance criteria "
            "including no stray reports/screenshots in git, and submit `verdict=\"approved\"` or "
            "`verdict=\"changes_requested\"` with concrete feedback."
        )
    elif not handle.is_git or (task.get("permission_mode") == "readonly" and handle.output_dir is not None) or stage == "research":
        out_dir = handle.output_dir or handle.workdir
        contract += (
            f"Write report/output files into `{out_dir}` without modifying repository files. "
            "Submit the complete report in `summary` and created paths in `output_files`."
        )
    elif readonly:
        contract += "Stay strictly read-only; submit a clear summary."
    else:
        contract += (
            "First check `git status` and recent commits against the expected baseline. "
            "Commit only clean code changes and required repo documentation on this feature branch and run tests. "
            "Save artifacts in output_dir; submit `branch_name`, `commit_sha`, `changed_files`, "
            "`test_summary` and `output_files`. After submitting, finish your session so the worker "
            "can verify the remote branch and finalize; the task may remain running until then."
        )
    lines.append(contract)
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
    lines.append(
        "Use report_requirement_graph_progress for meaningful checkpoints during long work. "
        "Heartbeats renew the lease but silent attempts can be held for review."
    )
    if node.get("can_expand") and not child_requirement:
        lines.extend([
            "You may use expand_plan once. Get root_revision from get_my_requirement_graph_node. "
            "Give each child a self-contained instruction and acceptance criteria. Use at most "
            "eight children including at most one writer. Never delegate release actions.",
            (
                "Route each read-only child to Cue or Dot with an explicit supported executor "
                "in legacy_stage_config or the frozen stage route. Codex and ordinary Antigravity "
                "cannot enforce graph read-only isolation, so an unsupported plan is rejected "
                "before this parent yields. Dot direct Nodes cannot expand in this release."
            ),
            "After expansion succeeds, stop immediately. The parent will receive a fresh attempt.",
        ])
        if handle.is_git and permission == "workspace-write" and node.get("code_output") != "none":
            lines.append(
                "Before expanding, publish the clean checkpoint to your assigned attempt branch "
                "when authorized and provide its full HEAD as parent_commit_sha."
            )
    if child_requirement:
        lines.extend([
            "",
            "SETTLED CHILD REQUIREMENT RESULTS",
            f"Requirement {child_requirement.get('requirement_id')} is {child_requirement.get('status')}.",
            "Verify the child results before publishing the integrated parent branch. "
            "Use request_child_rework to return a child with feedback and then stop, "
            "or request_clarification to escalate. Child reports and artifacts belong to their recorded attempts.",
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
    lines.extend([
        "This structured binding alone selects the checkout for this attempt.",
        (
            "Task descriptions, authored Node text, rework feedback, and approval notes "
            "are preserved authored or historical prose. SHA strings in that prose, including abbreviated "
            "SHAs, do not select a checkout."
        ),
        "If any prose requires a different checkout than this binding, stop and request clarification.",
    ])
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
        "Work only within this Node's contract and workspace. Do not call the legacy task-level "
        "submit_stage_result or transition the root task. The worker records your returned summary "
        "against this attempt and its fencing token.",
        "Never open a child PR, merge to main/master, or deploy on behalf of a parent. "
        "Respect the Node's permissions and all human gates. Do not read .env or credential files, "
        "search for token variable names or access credential endpoints. Do not scan the filesystem "
        "or internal networks.",
        (
            "Use host commands and Docker only as authorized by the brief. Use public network "
            "access only for fetches and smoke checks. Fetch only from the checkout's configured "
            "origin and push only the assigned attempt branch when authorized. Use existing Git "
            "authentication helpers. Never force-push or change main/master."
            if server_ops else
            "No host operations, Docker access or privilege escalation are authorized for this Node."
        ),
        "If get_my_requirement_graph_node returns stale_attempt, retry once with the same task_id, node_id, "
        "attempt_id, and fence while omitting worker_id. The Hub will use the worker identity stored on "
        "that claim. If it still returns stale_attempt, stop and report the assignment. Retry decisions "
        "belong to scheduler policy. Do not guess identifiers or re-arm a batch.",
        f"If you need a human decision, call request_clarification with task_id={task['id']}, "
        f"node_id={node['node_id']}, attempt_id={attempt_id}, fence={fence}, and your question. "
        "Stop after the clarification request succeeds.",
        "Keep task reports and verification evidence in the writable output directory when one is provided. "
        "Upload report/log files with `upload_requirement_graph_node_evidence`, using this task_id, node_id, "
        "attempt_id and fence. The upload stores structured, Hub-visible evidence on this Node attempt. "
        "When the Node acceptance asks for evidence, a satisfied marker is held for review until a "
        "structured evidence attachment is present.",
    ])
    if node.get("require_verdict"):
        if node.get("acceptance"):
            lines.append(
                "This Node also requires an explicit approved or changes_requested verdict. Include "
                "exactly one machine-readable line, `AgentTodo verdict: approved` or "
                "`AgentTodo verdict: changes_requested`, before the final Node acceptance marker. "
                "The worker forwards this verdict separately."
            )
        else:
            lines.append(
                "This Node requires an explicit approved or changes_requested verdict. End your response "
                "with exactly one machine-readable line, `AgentTodo verdict: approved` or "
                "`AgentTodo verdict: changes_requested`. The worker forwards only that explicit marker to the Hub."
            )
    if node.get("acceptance"):
        lines.extend([
            "",
            "MANDATORY NODE ACCEPTANCE CHECK",
            "Node acceptance criteria (verbatim)",
            node["acceptance"],
            "",
            "Check every criterion against the evidence in your result. Do not claim completion "
            "unless all criteria are satisfied.",
            "Required final line of your result",
            "If every criterion is satisfied, end with exactly `AgentTodo acceptance: satisfied`.",
            "If any criterion is unmet, explain what remains before ending with exactly "
            "`AgentTodo acceptance: incomplete`.",
            "Use exactly one acceptance marker. The marker must be the final line, with no text after it.",
        ])
    return "\n".join(lines)
