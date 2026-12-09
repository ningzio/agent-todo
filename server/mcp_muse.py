"""Orchestrator MCP (for Muse): create / inspect / accept / rework tasks."""

from __future__ import annotations

import json
from typing import Annotated, Any, Literal

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, TextContent
from pydantic import BaseModel, Field

from shared.models import NotifyPolicy, Priority, StageRouteOverride, TaskCreate

from .db import Database
from .engine import TaskEngine, summarize

INSTRUCTIONS = (
    "AgentTodo orchestrator. Register tasks for local agents (Codex / Antigravity), "
    "answer their clarification questions, accept or rework finished tasks, and "
    "approve_design or request_design_rework at the design_first human gate; "
    "retry/reassign failed stages in the same task with retry_stage; "
    "approve_gate/reject_gate decide human acceptance stages. "
    "You are woken by email when a task is blocked, failed or ready for review. "
    "Write clear acceptance_criteria: executors use it to know when they are done."
)


class TaskListPage(BaseModel):
    result: list[dict[str, Any]]
    total: int
    by_status: dict[str, int]
    limit: int
    offset: int
    has_more: bool
    next_offset: int | None


def create_muse_mcp(engine: TaskEngine, db: Database) -> FastMCP:
    mcp = FastMCP(
        "AgentTodo-Muse",
        instructions=INSTRUCTIONS,
        stateless_http=True,
        json_response=True,
        streamable_http_path="/",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )

    @mcp.tool()
    def create_task(
        title: str,
        description: str = "",
        acceptance_criteria: str = "",
        repo: str | None = None,
        base_branch: str | None = None,
        workflow_type: str = "simple",
        required_capabilities: list[str] | None = None,
        priority: str = "P1",
        parent_id: str | None = None,
        depends_on: list[str] | None = None,
        notify_policy: str = "immediate",
        model: str | None = None,
        executor: str | None = None,
        allow_subtasks: bool = False,
        draft: bool = False,
        include_review: bool = False,
        stage_options: dict[str, bool] | None = None,
        stage_overrides: dict[str, dict[str, Any]] | None = None,
        bug_ui_triage: dict[str, bool] | None = None,
        acceptance_executor: str = "human",
    ) -> dict[str, Any]:
        """Register a task from a configured preset (list_workflow_presets lists them).
        (dev_review = Codex develops on branch agent/<id>, Antigravity reviews,
        auto-rework up to 2 rounds). repo is a repo name known to the workers.
        design_first = Codex design -> human design_review gate -> Codex develop;
        include_review=true adds Antigravity review after develop (default false).
        Always stops at in_review for final human acceptance.
        When scheduling multiple tasks touching the same repo, set depends_on
        (so the second task starts after the first is merged) or specify an
        explicit base_branch, avoiding parallel baseline drift.
        required_capabilities e.g. ["macos"] or ["server-ops"] picks the first-stage
        machine (also for rework); bug_ui pins development. stage_overrides adds
        per-stage executor/model/effort/required_capabilities routing.
        executor optionally overrides the first stage's agent (codex|antigravity).
        draft=true parks it until approve_proposal. bug_ui keeps acceptance at a
        human gate by default; set acceptance_executor=cue for important UI changes.
        stage_options and stage_overrides can only refer to stages in the preset.
        bug_ui_triage={trivial:true} or {user_screenshot:true,code_verified:true}
        skips qc_repro automatically; otherwise pre-confirmation runs first.
        """
        task = engine.create_task(
            TaskCreate(
                title=title,
                description=description,
                acceptance_criteria=acceptance_criteria,
                repo=repo,
                base_branch=base_branch,
                workflow_type=workflow_type,
                include_review=include_review,
                stage_options=stage_options or {},
                stage_overrides=stage_overrides or {},
                bug_ui_triage=bug_ui_triage,
                acceptance_executor=acceptance_executor,
                required_capabilities=required_capabilities or [],
                stage_executor=executor,
                priority=Priority(priority),
                parent_id=parent_id,
                depends_on=depends_on or [],
                notify_policy=NotifyPolicy(notify_policy),
                model=model,
                allow_subtasks=allow_subtasks,
                draft=draft,
            ),
            actor="muse",
        )
        return summarize(task)

    @mcp.tool()
    def list_workflow_presets() -> dict[str, Any]:
        """Read configured roles and preset stages/options before creating a task.

        New tasks freeze this configuration; edits do not affect existing plans.
        """
        return engine.catalog.model_dump()

    @mcp.tool()
    def list_tasks(
        status: str | None = None,
        parent_id: str | None = None,
        repo: str | None = None,
        limit: Annotated[int, Field(ge=0)] = 30,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> Annotated[CallToolResult, TaskListPage]:
        """List compact tasks, newest task number first. Filters combine with AND.

        structuredContent.result is the legacy task array; total and by_status
        count all matches to the same filters, before pagination. limit defaults
        to 30 and is capped at 100; follow next_offset until null. limit=0 returns
        counts only (next_offset=null); use a positive limit to retrieve tasks.
        status: draft|queued|running|blocked|in_review|done|failed|cancelled.
        """
        page = db.task_page(status, parent_id, repo, min(limit, 100), offset)
        tasks = [summarize(t) for t in page.pop("tasks")]
        # Preserve both MCP's legacy result array and one text block per task.
        return CallToolResult(
            content=[TextContent(type="text", text=json.dumps(t, ensure_ascii=False, indent=2)) for t in tasks],
            structuredContent={"result": tasks, **page},
        )

    @mcp.tool()
    def get_task_detail(
        task_id: str,
        events_limit: int = 20,
        events_before_id: int | None = None,
        events_cursor: int | None = None,
        events_offset: int = 0,
        events_order: Literal["asc", "desc"] = "desc",
    ) -> dict[str, Any]:
        """Full task: spec, artifacts (branch/PR), blocking question,
        last_progress_at / last_progress_message, recent events (including
        periodic progress events), subtasks and follow-up draft proposals.
        events_total is the full count; when has_more, pass next_cursor as
        events_before_id (or events_cursor) to read older events. ID cursors
        take precedence over events_offset. events_order defaults to desc
        (newest first); asc keeps the legacy order within the same recent page.
        """
        return engine.task_detail(
            task_id,
            events_limit,
            events_before_id=events_before_id,
            events_cursor=events_cursor,
            events_offset=events_offset,
            events_order=events_order,
        )

    @mcp.tool()
    def list_attachments(task_id: str) -> list[dict[str, Any]]:
        """List task attachments: id, name, media_type, size_bytes and SHA-256."""
        return engine.list_attachments(task_id)

    @mcp.tool()
    def get_attachment(
        task_id: str, attachment_id: str, offset: int = 0, length: int = 65536
    ) -> dict[str, Any]:
        """Retrieve attachment bytes as base64 in bounded chunks (max 1 MiB).
        Continue with next_offset until null; sha256 verifies the complete file.
        No server filesystem paths or unauthenticated download links are exposed."""
        return engine.get_attachment(task_id, attachment_id, offset, length)

    @mcp.tool()
    def answer_clarification(task_id: str, answer: str) -> dict[str, Any]:
        """Answer a blocked task's question; it returns to the queue and resumes."""
        return summarize(engine.answer_clarification(task_id, answer, actor="muse"))

    @mcp.tool()
    def approve_proposal(
        task_id: str,
        workflow_type: str | None = None,
        required_capabilities: list[str] | None = None,
        priority: str | None = None,
        include_review: bool | None = None,
    ) -> dict[str, Any]:
        """Approve a draft (e.g. an executor's follow-up proposal) so it gets queued."""
        overrides = {
            "workflow_type": workflow_type,
            "required_capabilities": required_capabilities,
            "priority": priority,
            "include_review": include_review,
        }
        return summarize(engine.approve_proposal(task_id, overrides, actor="muse"))

    @mcp.tool()
    def approve_design(task_id: str) -> dict[str, Any]:
        """Approve a design_first task at design_review; queue develop.

        Inspect the design attachments and obtain the user's approval first.
        Executors cannot make this decision. This does not accept or deploy code.
        """
        return summarize(engine.approve_design(task_id, actor="muse"))

    @mcp.tool()
    def request_design_rework(task_id: str, feedback: str) -> dict[str, Any]:
        """Return design_review to design with required feedback and a fresh session.

        Keeps development artifacts intact; a new design must pass approval again.
        """
        return summarize(engine.request_design_rework(task_id, feedback, actor="muse"))

    @mcp.tool()
    def approve_gate(task_id: str, note: str = "") -> dict[str, Any]:
        """Record human acceptance (e.g. Wally's browser self-check); advance the plan.

        The final gate advances to in_review for complete_task. It never deploys.
        Also supports the existing design_review gate via approve_design.
        """
        return summarize(engine.approve_gate(task_id, note, actor="muse"))

    @mcp.tool()
    def reject_gate(task_id: str, feedback: str) -> dict[str, Any]:
        """Reject human acceptance with feedback; follow the frozen rework policy."""
        return summarize(engine.reject_gate(task_id, feedback, actor="muse"))

    @mcp.tool()
    def complete_task(task_id: str, note: str = "") -> dict[str, Any]:
        """Accept a final in_review task as done (not a design approval gate)."""
        return summarize(engine.complete_task(task_id, note, actor="muse"))

    @mcp.tool()
    def request_rework(task_id: str, feedback: str) -> dict[str, Any]:
        """Send an in_review (or failed) task back for another round with feedback."""
        return summarize(engine.request_rework(task_id, feedback, actor="muse"))

    @mcp.tool()
    def retry_review(task_id: str) -> dict[str, Any]:
        """Retry only the review stage of a failed/blocked dev_review or design_first task.

        Requires current_stage=review and dev branch_name or commit_sha metadata.
        Keeps dev results and review_round unchanged, resets review retries, and
        starts a fresh review session. Use request_rework to rerun dev instead.
        """
        return summarize(engine.retry_review(task_id, actor="muse"))

    @mcp.tool()
    def retry_stage(task_id: str, executor: str | None = None,
                    routing: StageRouteOverride | None = None) -> dict[str, Any]:
        """Retry a failed/blocked current stage in this task with a fresh session.

        executor optionally reassigns it; routing can set executor/model/effort/
        required_capabilities (model:null clears a model). Preserves the frozen
        plan, upstream results and full attempt history. Can also reassign a
        pending acceptance gate between a worker and human. Does not restart dev.
        """
        return summarize(engine.retry_stage(task_id, executor=executor, routing=routing, actor="muse"))

    @mcp.tool()
    def cancel_task(task_id: str, reason: str = "") -> dict[str, Any]:
        """Cancel a task (running work is told to abort on the next heartbeat)."""
        return summarize(engine.cancel_task(task_id, reason, actor="muse"))

    @mcp.tool()
    def list_workers() -> list[dict[str, Any]]:
        """Workers with capabilities, load, online status and reported running version."""
        return [
            {
                "id": w["id"],
                "capabilities": w["capabilities"],
                "running": w["running_count"],
                "max_concurrency": w["max_concurrency"],
                "executor_concurrency": w["executor_concurrency"],
                "running_by_executor": w["running_by_executor"],
                "online": w["online"],
                "last_heartbeat_at": w["last_heartbeat_at"],
                "version": w["version"],
            }
            for w in db.list_workers()
        ]

    return mcp
