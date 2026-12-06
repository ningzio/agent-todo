"""Concise prompt builder for Codex / Antigravity task execution."""

from __future__ import annotations

from typing import Any

from .worktree import WorktreeHandle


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
            "`agent_todo.submit_stage_result`."
        )

    lines = [
        f"You are executing AgentTodo task {tid}.",
        f"Title: {task['title']}",
        f"Workflow: {task['workflow_type']} | Stage: {stage} | Permission: {task['permission_mode']}",
    ]
    if handle.is_git and handle.branch_name:
        base = task.get("base_branch") or "default branch"
        lines.append(
            f"Repo: {task.get('repo')} | Feature branch: {handle.branch_name} (base: {base})"
        )
    lines.append(f"Working directory: {handle.workdir}")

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
    ]

    if stage == "review":
        base = task.get("base_branch") or "main"
        lines.append(
            f"5. Review changes on this branch against `{base}` (`git diff`), run relevant checks/tests, "
            "verify acceptance criteria, and finish by calling `submit_stage_result` with "
            "`verdict=\"approved\"` or `verdict=\"changes_requested\"` plus concrete feedback in `summary`."
        )
    elif task["permission_mode"] == "readonly":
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
