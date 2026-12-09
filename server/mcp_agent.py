"""Executor MCP: inspect related tasks, report progress, ask, submit, propose."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import Field

from shared.models import AttachmentUpload, Priority, TaskCreate, TaskStatus

from .auth import current_agent_actor
from .db import Database
from .engine import TaskEngine, summarize
from .task_queries import DEFAULT_TEXT_LENGTH, MAX_EVENTS, MAX_SEARCH_RESULTS, MAX_TEXT_LENGTH, TaskQueries

INSTRUCTIONS = (
    "AgentTodo executor. You are working on exactly one task (its id is in your "
    "prompt). Call get_my_task first. Report progress sparingly. If you are blocked "
    "by missing information call request_clarification and stop. When finished call "
    "submit_stage_result. Use get_task_detail to read referenced tasks and search_tasks "
    "to find related tasks; these tools are read-only. Continue result.next_offset "
    "until null to read a complete result. You may only *propose* follow-up work (it becomes a draft)."
)

READ_ONLY = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
)


def create_agent_mcp(engine: TaskEngine, db: Database) -> FastMCP:
    queries = TaskQueries(db)
    mcp = FastMCP(
        "AgentTodo-Agent",
        instructions=INSTRUCTIONS,
        stateless_http=True,
        json_response=True,
        streamable_http_path="/",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )

    @mcp.tool()
    def get_my_task(task_id: str) -> dict[str, Any]:
        """Task spec, acceptance criteria, branch name, stage, and prior
        clarifications / review feedback."""
        return engine.my_task_context(task_id, record_activity=True)

    @mcp.tool(annotations=READ_ONLY)
    def get_task_detail(
        task_id: str,
        result_offset: Annotated[int, Field(ge=0)] = 0,
        result_length: Annotated[int, Field(ge=1, le=MAX_TEXT_LENGTH)] = DEFAULT_TEXT_LENGTH,
        events_limit: Annotated[int, Field(ge=0, le=MAX_EVENTS)] = 10,
        events_before_id: Annotated[int | None, Field(ge=1)] = None,
        events_cursor: Annotated[int | None, Field(ge=1)] = None,
        events_offset: Annotated[int, Field(ge=0)] = 0,
        events_order: Literal["asc", "desc"] = "desc",
    ) -> dict[str, Any]:
        """Read any task's spec, status, workflow/stage, result, acceptance and attachment list.

        result.text is the latest stored result, in Unicode character pages (default
        12000, max 20000). Continue result.next_offset as result_offset until null;
        truncated/total_chars are explicit. Restart if result.sha256 changes.
        Events page from newest to older via events_before_id=next_cursor (or
        events_cursor), taking precedence over events_offset. Each page contains
        0..50 events, newest first by default (events_order=desc; asc restores
        the legacy order), with 500-character previews and no payloads;
        events_total and has_more describe the full history. get_task_event reads
        full content and acceptance/review notes, even outside this window. Attachments include
        name/size_bytes, never bytes; existing get_attachment reads Hub uploads.
        Worker-local output_files are not uploaded. This tool never changes tasks.
        """
        return queries.get_task_detail(
            task_id,
            result_offset,
            result_length,
            events_limit,
            events_before_id=events_before_id,
            events_cursor=events_cursor,
            events_offset=events_offset,
            events_order=events_order,
        )

    @mcp.tool(annotations=READ_ONLY)
    def get_task_event(
        task_id: str,
        event_id: Annotated[int, Field(ge=1)],
        offset: Annotated[int, Field(ge=0)] = 0,
        length: Annotated[int, Field(ge=1, le=MAX_TEXT_LENGTH)] = DEFAULT_TEXT_LENGTH,
    ) -> dict[str, Any]:
        """Read full event content, including earlier stage reports or acceptance notes.

        Use an event id from get_task_detail. content.next_offset continues Unicode
        character pages (default 12000, max 20000); restart if sha256 changes.
        Includes verdict but omits payloads. The event must belong to task_id.
        Read-only; never changes tasks.
        """
        return queries.get_task_event(task_id, event_id, offset, length)

    @mcp.tool(annotations=READ_ONLY)
    def search_tasks(
        keyword: str | None = None,
        status: TaskStatus | None = None,
        limit: Annotated[int, Field(ge=1, le=MAX_SEARCH_RESULTS)] = 20,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """Find any tasks by literal title substring and/or status (combined with AND).

        No filters lists all tasks, newest task number first. Pages contain 1..100
        compact task records, without report previews; next_offset/has_more mark
        remaining matches. Use get_task_detail to read results. Read-only.
        """
        return queries.search_tasks(keyword, status, limit, offset)

    @mcp.tool()
    def get_attachment(
        task_id: str, attachment_id: str, offset: int = 0, length: int = 65536
    ) -> dict[str, Any]:
        """Read task attachment bytes as base64 in bounded chunks (max 1 MiB).

        Use the approved design attachment_ids from get_my_task for development.
        Continue with next_offset until null and verify sha256.
        """
        return engine.get_attachment(task_id, attachment_id, offset, length)

    @mcp.tool()
    def report_progress(
        task_id: str, message: str, attempt_id: str | None = None
    ) -> str:
        """Log a short progress note (silent: does not wake anyone)."""
        ts = engine.report_progress(
            task_id,
            message,
            actor=current_agent_actor.get(),
            attempt_id=attempt_id,
        )
        return "ok" if ts is not None else "ignored"

    @mcp.tool()
    def request_clarification(
        task_id: str, question: str, attempt_id: str | None = None
    ) -> str:
        """Pause the task and notify Muse, then STOP working immediately.
        Call this whenever blocked by missing info/decisions, secret/redaction/security
        boundaries, unauthorized destructive operations, or unexpected repo baseline
        conflicts. Never bypass security boundaries or guess past ambiguity."""
        engine.request_clarification(
            task_id,
            question,
            actor=current_agent_actor.get(),
            attempt_id=attempt_id,
        )
        return "task blocked; stop now, you will be resumed with the answer"

    @mcp.tool()
    def upload_attachment(
        task_id: str,
        filename: str,
        content_base64: str,
        media_type: str | None = None,
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        """Upload screenshot/report/log bytes to a running task (strict base64).
        Files stay on the Hub, outside git. Default limits: 10 MiB/file,
        50 MiB/task; Hub settings may override these. Never pass local paths."""
        return engine.upload_attachment(
            task_id,
            AttachmentUpload(
                filename=filename,
                content_base64=content_base64,
                media_type=media_type,
            ),
            actor=current_agent_actor.get(),
            attempt_id=attempt_id,
        )

    @mcp.tool()
    def submit_stage_result(
        task_id: str,
        summary: str,
        verdict: str | None = None,
        branch_name: str | None = None,
        pr_url: str | None = None,
        commit_sha: str | None = None,
        changed_files: list[str] | None = None,
        output_files: list[str] | None = None,
        test_summary: str | None = None,
        attachments: list[AttachmentUpload] | None = None,
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        """Finish the current stage. summary: full report or concise outcome
        (stored untruncated — put reports/verification notes here, NOT as committed
        files in the git repo). output_files: absolute paths of deliverable files/
        screenshots saved in the task's writable output directory.
        attachments: optional {filename, content_base64, media_type} uploads;
        bytes are persisted on the Hub before completing the stage.
        For review stage, verdict is required: 'approved' or
        'changes_requested' (put concrete required changes in summary)."""
        artifacts = {
            k: v
            for k, v in {
                "branch_name": branch_name,
                "pr_url": pr_url,
                "commit_sha": commit_sha,
                "changed_files": changed_files,
                "output_files": output_files,
                "test_summary": test_summary,
            }.items()
            if v is not None
        }
        task = engine.submit_stage_result(
            task_id,
            summary,
            artifacts,
            verdict,
            actor=current_agent_actor.get(),
            attachments=attachments,
            attempt_id=attempt_id,
        )
        return summarize(task)

    @mcp.tool()
    def propose_followup_task(
        source_task_id: str,
        title: str,
        description: str = "",
        acceptance_criteria: str = "",
        repo: str | None = None,
        workflow_type: str = "simple",
        priority: str = "P2",
    ) -> dict[str, Any]:
        """Suggest related work you noticed (tech debt, another bug). Always created
        as a *draft*; it does not run until Muse/the user approves it."""
        task = engine.propose_followup_task(
            source_task_id,
            TaskCreate(
                title=title,
                description=description,
                acceptance_criteria=acceptance_criteria,
                repo=repo,
                workflow_type=workflow_type,
                priority=Priority(priority),
            ),
            actor=current_agent_actor.get(),
        )
        return summarize(task)

    @mcp.tool()
    def create_subtask(
        parent_task_id: str,
        title: str,
        description: str = "",
        acceptance_criteria: str = "",
        repo: str | None = None,
        workflow_type: str = "simple",
    ) -> dict[str, Any]:
        """Split off a runnable subtask. Only allowed when the parent task has
        allow_subtasks enabled, is top-level, and has fewer than 3 subtasks."""
        task = engine.create_subtask(
            parent_task_id,
            TaskCreate(
                title=title,
                description=description,
                acceptance_criteria=acceptance_criteria,
                repo=repo,
                workflow_type=workflow_type,
            ),
            actor=current_agent_actor.get(),
        )
        return summarize(task)

    return mcp
