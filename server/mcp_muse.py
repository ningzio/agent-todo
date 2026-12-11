"""Orchestrator MCP (for Muse): create / inspect / accept / rework tasks."""

from __future__ import annotations

from typing import Annotated, Any, Sequence

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ContentBlock, Tool
from pydantic import Field

from shared.models import NotifyPolicy, Priority, StageRouteOverride, TaskCreate, TaskStatus

from .db import Database
from .engine import TaskEngine, summarize

INSTRUCTIONS = (
    "AgentTodo orchestrator. Register tasks for local agents (Codex / Antigravity), "
    "answer their clarification questions, accept or rework finished tasks, and "
    "approve_design or request_design_rework at the design_first human gate; "
    "retry/reassign failed stages in the same task with retry_stage; "
    "approve_gate/reject_gate decide human acceptance stages. "
    "You are woken by email when a task is blocked, failed or ready for review. "
    "Write clear acceptance_criteria: executors use it to know when they are done. "
    "Use description for the task brief; unknown tool arguments are rejected. "
    "Compact task responses contain a 300-character result preview with explicit "
    "truncation metadata; get_task_detail returns the full result."
)


class MuseMCP(FastMCP):
    """Keep the advertised and enforced tool arguments in sync.

    FastMCP v1 ignores extra arguments by default, including misspelled write
    arguments and unsupported read filters. Check them before invoking a tool.
    """

    async def list_tools(self) -> list[Tool]:
        tools = await super().list_tools()
        for tool in tools:
            tool.inputSchema = {**tool.inputSchema, "additionalProperties": False}
        return tools

    async def call_tool(
        self, name: str, arguments: dict[str, Any]
    ) -> Sequence[ContentBlock] | dict[str, Any]:
        tool = next((tool for tool in await self.list_tools() if tool.name == name), None)
        if tool is not None:
            unknown = sorted(arguments.keys() - tool.inputSchema.get("properties", {}).keys())
            if unknown:
                hint = (
                    " Use description for the task brief."
                    if name == "create_task" and "brief" in unknown
                    else " See tools/list for supported arguments."
                )
                raise ToolError(f"Unknown arguments for {name}: {', '.join(unknown)}.{hint}")
        return await super().call_tool(name, arguments)


def _task_summary(task: dict[str, Any]) -> dict[str, Any]:
    result = summarize(task)
    total = len(task.get("result_summary") or "")
    return {
        **result,
        "result_summary_total_chars": total,
        "result_summary_truncated": total > len(result["result_summary"]),
    }


def create_muse_mcp(engine: TaskEngine, db: Database) -> FastMCP:
    mcp = MuseMCP(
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
        title: Annotated[str, Field(min_length=1)],
        description: str = "",
        acceptance_criteria: str = "",
        repo: str | None = None,
        base_branch: str | None = None,
        integration_branch: str | None = None,
        pr_base: str | None = None,
        workflow_type: str = "simple",
        required_capabilities: list[str] | None = None,
        priority: Priority = Priority.P1,
        parent_id: str | None = None,
        depends_on: list[str] | None = None,
        notify_policy: NotifyPolicy = NotifyPolicy.IMMEDIATE,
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
        Put the brief in description (not brief); unknown arguments are errors.
        Returns compact routing/status metadata; use get_task_detail to verify
        the saved description, acceptance_criteria and frozen plan.
        """
        if not title.strip():
            raise ValueError("title must contain non-whitespace characters")
        task = engine.create_task(
            TaskCreate(
                title=title,
                description=description,
                acceptance_criteria=acceptance_criteria,
                repo=repo,
                base_branch=base_branch,
                integration_branch=integration_branch,
                pr_base=pr_base,
                workflow_type=workflow_type,
                include_review=include_review,
                stage_options=stage_options or {},
                stage_overrides=stage_overrides or {},
                bug_ui_triage=bug_ui_triage,
                acceptance_executor=acceptance_executor,
                required_capabilities=required_capabilities or [],
                stage_executor=executor,
                priority=priority,
                parent_id=parent_id,
                depends_on=depends_on or [],
                notify_policy=notify_policy,
                model=model,
                allow_subtasks=allow_subtasks,
                draft=draft,
            ),
            actor="muse",
        )
        return _task_summary(task)

    @mcp.tool()
    def list_workflow_presets() -> dict[str, Any]:
        """Read configured roles and preset stages/options before creating a task.

        New tasks freeze this configuration; edits do not affect existing plans.
        config_status reports the active source and any rejected reload error.
        """
        return engine.workflow_presets()

    @mcp.tool()
    def list_tasks(
        status: TaskStatus | None = None,
        parent_id: str | None = None,
        repo: str | None = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 30,
    ) -> list[dict[str, Any]]:
        """Newest task numbers first; exact status/parent_id/repo filters combine with AND.

        Window only: default 30, limit 1..100, no offset/pagination or total count.
        A full window may omit older matching tasks. Null/empty repo or parent_id
        means no filter, not tasks without a repo/parent. Unknown filters error.
        result_summary is a 300-character preview; result_summary_truncated and
        result_summary_total_chars describe it. get_task_detail reads the full result.
        """
        return [
            _task_summary(t)
            for t in db.list_tasks(status, parent_id, repo, limit)
        ]

    @mcp.tool()
    def list_merge_jobs(task_id: str | None = None, status: str | None = None,
                        limit: int = 50) -> list[dict[str, Any]]:
        """List the serialized merge queue, optionally scoped to one task."""
        return engine.list_merge_jobs(task_id, status, limit)

    @mcp.tool()
    def enqueue_merge(task_id: str, source_sha: str | None = None) -> dict[str, Any]:
        """Queue a published branch; pass its pushed SHA after resolving a conflict."""
        return engine.enqueue_merge(task_id, actor="muse", source_sha=source_sha)

    @mcp.tool()
    def retry_merge(job_id: int, source_sha: str | None = None) -> dict[str, Any]:
        """Retry the latest failed or conflicting merge job after repair."""
        return engine.retry_merge_job(job_id, actor="muse", source_sha=source_sha)

    @mcp.tool()
    def get_task_detail(
        task_id: str,
        events_limit: int = 20,
        events_before_id: int | None = None,
        events_cursor: int | None = None,
        events_offset: int = 0,
    ) -> dict[str, Any]:
        """Full task: spec, artifacts (branch/PR), blocking question,
        last_progress_at / last_progress_message, recent events (including
        periodic progress events), subtasks and follow-up draft proposals.
        events_total is the full count; when has_more, pass next_cursor as
        events_before_id (or events_cursor) to read older events. ID cursors
        take precedence over events_offset; each page stays oldest first.
        events_limit is 0..100 (default 20); 0 omits events. Result and event
        contents are returned in full, without character paging. This differs
        from the executor get_task_detail schema; result_length is unsupported.
        """
        return engine.task_detail(
            task_id,
            events_limit,
            events_before_id=events_before_id,
            events_cursor=events_cursor,
            events_offset=events_offset,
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
        return _task_summary(engine.answer_clarification(task_id, answer, actor="muse"))

    @mcp.tool()
    def approve_proposal(
        task_id: str,
        workflow_type: str | None = None,
        required_capabilities: list[str] | None = None,
        priority: Priority | None = None,
        include_review: bool | None = None,
    ) -> dict[str, Any]:
        """Approve a draft (e.g. an executor's follow-up proposal) so it gets queued."""
        overrides = {
            "workflow_type": workflow_type,
            "required_capabilities": required_capabilities,
            "priority": priority,
            "include_review": include_review,
        }
        return _task_summary(engine.approve_proposal(task_id, overrides, actor="muse"))

    @mcp.tool()
    def approve_design(task_id: str) -> dict[str, Any]:
        """Approve a design_first task at design_review; queue develop.

        Inspect the design attachments and obtain the user's approval first.
        Executors cannot make this decision. This does not accept or deploy code.
        """
        return _task_summary(engine.approve_design(task_id, actor="muse"))

    @mcp.tool()
    def request_design_rework(task_id: str, feedback: str) -> dict[str, Any]:
        """Return design_review to design with required feedback and a fresh session.

        Keeps development artifacts intact; a new design must pass approval again.
        """
        return _task_summary(engine.request_design_rework(task_id, feedback, actor="muse"))

    @mcp.tool()
    def approve_gate(task_id: str, note: str = "") -> dict[str, Any]:
        """Record human acceptance (e.g. Wally's browser self-check); advance the plan.

        The final gate advances to in_review for complete_task. It never deploys.
        Also supports the existing design_review gate via approve_design.
        """
        return _task_summary(engine.approve_gate(task_id, note, actor="muse"))

    @mcp.tool()
    def reject_gate(task_id: str, feedback: str) -> dict[str, Any]:
        """Reject human acceptance with feedback; follow the frozen rework policy."""
        return _task_summary(engine.reject_gate(task_id, feedback, actor="muse"))

    @mcp.tool()
    def complete_task(task_id: str, note: str = "") -> dict[str, Any]:
        """Accept final in_review; code tasks require a merged PR or verified no diff.

        Refreshes GitHub before checking. A closed/unmerged PR keeps in_review;
        a server-side branch comparison can waive the PR only when the published
        task branch has no commits to contribute. Otherwise merge, replace via
        set_task_pr, request_rework, or cancel_task.
        """
        return _task_summary(engine.complete_task(task_id, note, actor="muse"))

    @mcp.tool()
    def set_task_pr(task_id: str, pr_number: int, pr_state: str = "open",
                    pr_url: str | None = None, pr_base: str | None = None) -> dict[str, Any]:
        """Record a manually created PR or merged/closed state when GitHub is unavailable.

        Trusted orchestrator fallback, audited in task events. Code tasks require
        repo + published branch_name. pr_url must match the configured GitHub repo.
        With GITHUB_TOKEN, complete_task refreshes and validates it before acceptance.
        """
        return _task_summary(engine.set_task_pr(task_id, pr_number, pr_state, pr_url, pr_base, actor="muse"))

    @mcp.tool()
    def request_rework(task_id: str, feedback: str) -> dict[str, Any]:
        """Send an in_review (or failed) task back for another round with feedback."""
        return _task_summary(engine.request_rework(task_id, feedback, actor="muse"))

    @mcp.tool()
    def retry_review(task_id: str) -> dict[str, Any]:
        """Retry only the review stage of a failed/blocked dev_review or design_first task.

        Requires current_stage=review and dev branch_name or commit_sha metadata.
        Keeps dev results and review_round unchanged, resets review retries, and
        starts a fresh review session. Use request_rework to rerun dev instead.
        """
        return _task_summary(engine.retry_review(task_id, actor="muse"))

    @mcp.tool()
    def retry_stage(task_id: str, executor: str | None = None,
                    routing: StageRouteOverride | None = None) -> dict[str, Any]:
        """Retry a failed/blocked current stage in this task with a fresh session.

        executor optionally reassigns it; routing can set executor/model/effort/
        required_capabilities (model:null clears a model). Preserves the frozen
        plan, upstream results and full attempt history. Can also reassign a
        pending acceptance gate between a worker and human. Does not restart dev.
        """
        return _task_summary(engine.retry_stage(task_id, executor=executor, routing=routing, actor="muse"))

    @mcp.tool()
    def cancel_task(task_id: str, reason: str = "") -> dict[str, Any]:
        """Cancel a task (running work is told to abort on the next heartbeat)."""
        return _task_summary(engine.cancel_task(task_id, reason, actor="muse"))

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
                "status": w["status"],
                "draining": w["draining"],
                "drain_started_at": w["drain_started_at"],
                "drain_timed_out": w["drain_timed_out"],
                "last_heartbeat_at": w["last_heartbeat_at"],
                "node_kind": w["node_kind"],
                "capability_profile": w["capability_profile"],
                "liveness_until": w["liveness_until"],
                "version": w["version"],
            }
            for w in db.list_workers(engine.settings.lease_seconds)
        ]

    return mcp
