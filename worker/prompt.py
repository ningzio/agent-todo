"""Concise prompt builder for Codex / Antigravity task execution."""

from __future__ import annotations

from typing import Any

from .worktree import WorktreeHandle, is_strictly_readonly


def build_prompt(
    task: dict[str, Any], handle: WorktreeHandle, *, is_resume: bool
) -> str:
    tid = task["id"]
    stage = task.get("current_stage") or "execute"

    if is_resume:
        return (
            f"Resume AgentTodo task {tid} (stage: {stage}).\n"
            f"First call MCP tool `agent_todo.get_my_task(task_id=\"{tid}\")` to read "
            "the latest clarification answer or review feedback.\n"
            "Then address the feedback/requirements and finish by calling "
            "`agent_todo.submit_stage_result`. Put reports in the task summary, "
            "screenshots/logs in task attachments, never in git."
            + (f" Writable scratch output directory: {handle.output_dir}" if handle.output_dir else "")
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
        f"1. Call `get_my_task(task_id=\"{tid}\")` to inspect full task context and any prior history.",
        "2. Report brief milestones via `report_progress` only when meaningful.",
        "3. If blocked by missing info or a user decision, call `request_clarification(task_id, question)` and stop immediately.",
        "4. If you notice unrelated tech debt or follow-up bugs, use `propose_followup_task` (creates a draft).",
        "Reports belong in the task result summary; screenshots/logs belong in task attachments, never in git. "
        "Upload bytes with `upload_attachment` (filename, content_base64, media_type), or include `attachments` "
        "in `submit_stage_result`. `output_files` are local references only, not uploads.",
    ]

    if stage == "review":
        base = task.get("base_branch") or "main"
        lines.append(
            f"5. Review changes on this branch against `{base}` (`git diff`), run relevant checks/tests, "
            "verify acceptance criteria, and finish by calling `submit_stage_result` with "
            "`verdict=\"approved\"` or `verdict=\"changes_requested\"` plus concrete feedback in `summary`."
        )
    elif not handle.is_git or (task.get("permission_mode") == "readonly" and handle.output_dir is not None) or stage == "research":
        out_dir = handle.output_dir or handle.workdir
        lines.append(
            f"5. Write any report or output files into the writable scratch directory `{out_dir}` "
            "(do not modify repository branches if inspecting a repo). Finish by calling "
            "`submit_stage_result` with the complete report in `summary` and any created file paths "
            "in `output_files`."
        )
    elif readonly:
        lines.append(
            "5. Stay strictly read-only. Finish by calling `submit_stage_result` with a clear summary."
        )
    else:
        lines.append(
            "5. Commit your changes on this feature branch (never touch main/master), run tests, "
            "and finish by calling `submit_stage_result` with `summary`, `branch_name`, `commit_sha`, "
            "`changed_files`, and `test_summary`."
        )

    return "\n".join(lines)
