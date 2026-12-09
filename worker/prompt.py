"""Concise prompt builder for Codex / Antigravity task execution."""

from __future__ import annotations

from typing import Any

from shared.workflows import task_stage

from .worktree import WorktreeHandle, is_strictly_readonly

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
