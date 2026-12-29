"""Executor MCP: inspect related tasks, report progress, ask, submit, propose."""

from __future__ import annotations

import json
import logging
from typing import Annotated, Any

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ContentBlock, TextContent, Tool, ToolAnnotations
from pydantic import Field, ValidationError

from shared.cue import DEFAULT_ATTACHMENT_CHUNK, MAX_ATTACHMENT_CHUNK, cue_capabilities
from shared.models import AttachmentUpload, Priority, TaskCreate, TaskStatus
from shared.requirement_graph import RequirementNodeSpec

from .auth import current_agent_actor
from .db import Database
from .engine import EngineError, TaskEngine, summarize
from .task_queries import DEFAULT_TEXT_LENGTH, MAX_EVENTS, MAX_SEARCH_RESULTS, MAX_TEXT_LENGTH, TaskQueries

INSTRUCTIONS = (
    "AgentTodo executor. You are working on exactly one task (its id is in your "
    "prompt). Call get_my_task first. Report progress sparingly. If you are blocked "
    "by missing information call request_clarification and stop. When finished call "
    "submit_stage_result. Use get_task_detail to read referenced tasks and search_tasks "
    "to find related tasks; these tools are read-only. Continue result.next_offset "
    "until null to read a complete result. Use get_my_requirement_graph_node with your "
    "current attempt fence to read your live Requirement Node. Expand an eligible Node "
    "with expand_plan, then stop the parent execution while its child Requirement runs. "
    "This expansion path is available through Worker /mcp/agent only. Dot's current "
    "protocol cannot call expand_plan, so Dot Nodes are not expandable in this release. "
    "Read-only child Nodes must route to Cue or Dot. Codex and ordinary Antigravity "
    "read-only child routes are rejected because their adapters cannot prove filesystem isolation. "
    "Upload Node reports and "
    "logs with upload_requirement_graph_node_evidence so they are attached to the live "
    "Node attempt and visible for Hub review. You may only *propose* follow-up work "
    "(it becomes a draft)."
)

READ_ONLY = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
)
log = logging.getLogger(__name__)


def _error_result(code: str, message: str, *, fields: list[dict[str, Any]] | None = None,
                  context: dict[str, Any] | None = None) -> CallToolResult:
    body = {"error": {"code": code, "message": message, "retryable": False,
                      "fields": fields or [], **(context or {})}}
    return CallToolResult(isError=True, structuredContent=body,
                          content=[TextContent(type="text", text=json.dumps(body, ensure_ascii=False))])


class AgentMCP(FastMCP):
    """Preserve domain error codes and reject unknown write arguments."""

    async def list_tools(self) -> list[Tool]:
        tools = await super().list_tools()
        for tool in tools:
            tool.inputSchema = {**tool.inputSchema, "additionalProperties": False}
        return tools

    async def call_tool(
        self, name: str, arguments: dict[str, Any]
    ) -> list[ContentBlock] | dict[str, Any] | CallToolResult:
        tool = next((item for item in await self.list_tools() if item.name == name), None)
        if tool is None:
            return _error_result("unknown_tool", f"Unknown tool: {name}")
        unknown = sorted(arguments.keys() - tool.inputSchema.get("properties", {}).keys())
        if unknown:
            return _error_result(
                "invalid_arguments", f"Unknown arguments for {name}: {', '.join(unknown)}.",
                fields=[{"field": key, "message": "Unknown argument"} for key in unknown],
            )
        try:
            return await super().call_tool(name, arguments)
        except ToolError as exc:
            cause: BaseException = exc
            while cause.__cause__ is not None and not isinstance(cause, (EngineError, ValidationError)):
                cause = cause.__cause__
            if isinstance(cause, EngineError):
                fields = [{"field": cause.field, "message": str(cause)}] if cause.field else []
                return _error_result(cause.code, str(cause), fields=fields, context=cause.context)
            if isinstance(cause, ValidationError):
                fields = [{"field": ".".join(str(part) for part in error["loc"]),
                           "message": error["msg"]}
                          for error in cause.errors(include_url=False, include_input=False)[:10]]
                return _error_result("invalid_arguments", "; ".join(
                    f"{item['field']}: {item['message']}" for item in fields), fields=fields)
            if isinstance(cause, ValueError):
                return _error_result("invalid_arguments", str(cause))
            log.exception("Executor tool %s failed", name)
            return _error_result("internal_error", "Internal tool error; consult the Hub logs before retrying.")


def create_agent_mcp(engine: TaskEngine, db: Database) -> FastMCP:
    queries = TaskQueries(db)
    mcp = AgentMCP(
        "AgentTodo-Agent",
        instructions=INSTRUCTIONS,
        stateless_http=True,
        json_response=True,
        streamable_http_path="/",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )

    def attachment_max() -> int:
        return DEFAULT_ATTACHMENT_CHUNK if current_agent_actor.get() == "executor:cue" else MAX_ATTACHMENT_CHUNK

    @mcp.tool()
    def get_my_task(task_id: str) -> dict[str, Any]:
        """Task spec, acceptance criteria, branch name, stage, and prior
        clarifications / review feedback."""
        context = engine.my_task_context(task_id, record_activity=True)
        if current_agent_actor.get() == "executor:cue":
            context["agent_capabilities"] = cue_capabilities()
        return context

    @mcp.tool(annotations=READ_ONLY)
    def get_task_detail(
        task_id: str,
        result_offset: Annotated[int, Field(ge=0)] = 0,
        result_length: Annotated[int, Field(ge=1, le=MAX_TEXT_LENGTH)] = DEFAULT_TEXT_LENGTH,
        events_limit: Annotated[int, Field(ge=0, le=MAX_EVENTS)] = 10,
        events_before_id: Annotated[int | None, Field(ge=1)] = None,
        events_cursor: Annotated[int | None, Field(ge=1)] = None,
        events_offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """Read any task's spec, status, workflow/stage, result, acceptance and attachment list.

        result.text is the latest stored result, in Unicode character pages (default
        12000, max 20000). Continue result.next_offset as result_offset until null;
        truncated/total_chars are explicit. Restart if result.sha256 changes.
        Events page from newest to older via events_before_id=next_cursor (or
        events_cursor), taking precedence over events_offset. Each page contains
        0..50 events, oldest first, with 500-character previews and no payloads;
        events_total and has_more describe the full history. get_task_event reads
        full content and acceptance/review notes, even outside this window. Attachments include
        name/size_bytes, never bytes; existing get_attachment reads Hub uploads.
        Worker-local output_files are not uploaded. This tool never changes tasks.
        """
        detail = queries.get_task_detail(
            task_id,
            result_offset,
            result_length,
            events_limit,
            events_before_id=events_before_id,
            events_cursor=events_cursor,
            events_offset=events_offset,
        )
        detail["attachment_content"].update(
            default_chunk_bytes=DEFAULT_ATTACHMENT_CHUNK, max_chunk_bytes=attachment_max(),
        )
        return detail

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
        task_id: str, attachment_id: str, offset: int = 0, length: int = DEFAULT_ATTACHMENT_CHUNK,
        expected_size: int | None = None, expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Read Hub bytes. Default 12288 bytes, max 1 MiB (Cue max 12288).

        Use approved design attachment_ids from get_my_task for development.
        Pin size_bytes and sha256 as expected_size and expected_sha256. Decode each
        content_base64 separately, check returned_bytes and chunk_sha256, then append.
        Retry an incomplete page at the same byte offset. Follow next_offset until
        null and verify the assembled size and SHA-256 before using the file.
        """
        if length > (limit := attachment_max()):
            raise EngineError(
                f"attachment-max is {limit} bytes per call. Omit length and follow next_offset.",
                code="attachment_limit_exceeded", context={"max_chunk_bytes": limit},
            )
        return engine.get_attachment(
            task_id, attachment_id, offset, length,
            expected_size=expected_size, expected_sha256=expected_sha256,
        )

    @mcp.tool(annotations=READ_ONLY)
    def get_my_requirement_graph_node(
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: Annotated[int, Field(gt=0)],
        worker_id: str | None = None,
    ) -> dict[str, Any]:
        """Read your live Node. Omit worker_id to refresh its identity from the claim."""
        return engine.get_my_requirement_graph_node(
            task_id, node_id, attempt_id, fence, worker_id,
            actor=current_agent_actor.get(),
        )

    @mcp.tool()
    def upload_requirement_graph_node_evidence(
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: Annotated[int, Field(gt=0)],
        filename: str,
        content_base64: str,
        media_type: str | None = None,
        expected_size: Annotated[int | None, Field(ge=0)] = None,
        expected_sha256: str | None = None,
        worker_id: str | None = None,
    ) -> dict[str, Any]:
        """Upload one report or log to a live fenced Node attempt.

        The Hub stores the bytes as a task attachment and a Node-owned Artifact,
        making evidence visible to reviewers in the task detail. Optional expected_size
        and expected_sha256 values reject incomplete or altered payloads before storage.
        Upload evidence before returning a satisfied Node acceptance marker.
        """
        return engine.upload_requirement_graph_node_evidence(
            task_id, node_id, attempt_id, fence, worker_id,
            AttachmentUpload(
                filename=filename,
                content_base64=content_base64,
                media_type=media_type,
                expected_size=expected_size,
                expected_sha256=expected_sha256,
            ),
            actor=current_agent_actor.get(),
        )

    @mcp.tool()
    def report_requirement_graph_progress(
        task_id: str, node_id: str, attempt_id: str,
        fence: Annotated[int, Field(gt=0)], message: str,
        worker_id: str | None = None,
    ) -> str:
        """Acknowledge and report activity on your live fenced graph Node."""
        with db.transaction():
            context = engine.get_my_requirement_graph_node(
                task_id, node_id, attempt_id, fence, worker_id,
                actor=current_agent_actor.get(),
            )
            engine.report_requirement_graph_progress(
                task_id, node_id, attempt_id, fence,
                context["attempt"]["session_ref"]["worker_id"], message,
                actor=current_agent_actor.get(),
            )
        return "ok"

    @mcp.tool()
    def submit_requirement_graph_node_result(
        task_id: str, node_id: str, attempt_id: str,
        fence: Annotated[int, Field(gt=0)], summary: str,
        verdict: str | None = None, exit_code: int = 0,
        worker_id: str | None = None,
    ) -> dict[str, Any]:
        """Submit Cue's Node summary/verdict after uploading fenced evidence, then stop.

        The result is durable and awaits worker confirmation. The worker preserves
        its checkout proof and commits through the normal fenced Engine result
        path. This cannot accept a root task or approve a human gate.
        """
        return engine.submit_requirement_graph_node_result(
            task_id, node_id, attempt_id, fence, worker_id, summary,
            exit_code=exit_code, verdict=verdict, actor=current_agent_actor.get(),
        )

    @mcp.tool()
    def expand_plan(
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: Annotated[int, Field(gt=0)],
        worker_id: str,
        expected_revision: Annotated[int, Field(ge=0)],
        manifest: dict[str, Any],
        nodes: list[RequirementNodeSpec],
        summary: str = "",
        parent_commit_sha: str | None = None,
    ) -> dict[str, Any]:
        """Yield a live expandable Node and create its single child Requirement.

        The attempt fence and root expected_revision are both checked in one transaction.
        Plans contain at most eight Nodes. Child permissions remain under the parent
        ceiling, the plan can contain at most one writer, and child instructions and
        acceptance criteria must be self-contained. Child dependencies and rejection
        targets use sibling node_key values. A repository writer first publishes its
        own attempt branch and supplies its full HEAD as parent_commit_sha. Read-only
        children need a supported Cue or Dot route. Codex and ordinary Antigravity
        read-only routes are refused before the parent yields. Dot direct agents do not
        have this tool in their protocol. This tool cannot approve or accept the root.
        """
        return engine.expand_requirement_graph(
            task_id, node_id, attempt_id, fence, worker_id, expected_revision,
            manifest, nodes, summary, actor=current_agent_actor.get(), parent_commit_sha=parent_commit_sha,
        )

    @mcp.tool()
    def expand_requirement_graph(
        task_id: str,
        node_id: str,
        attempt_id: str,
        fence: Annotated[int, Field(gt=0)],
        worker_id: str,
        expected_revision: Annotated[int, Field(ge=0)],
        manifest: dict[str, Any],
        nodes: list[RequirementNodeSpec],
        summary: str = "",
        parent_commit_sha: str | None = None,
    ) -> dict[str, Any]:
        """Compatibility alias for expand_plan."""
        return expand_plan(
            task_id, node_id, attempt_id, fence, worker_id, expected_revision,
            manifest, nodes, summary, parent_commit_sha,
        )

    @mcp.tool()
    def request_child_rework(
        task_id: str, node_id: str, attempt_id: str,
        fence: Annotated[int, Field(gt=0)], worker_id: str,
        child_node_id: str, feedback: str,
    ) -> dict[str, Any]:
        """Return a succeeded child for revision, yield the parent and stop."""
        return engine.request_child_rework(
            task_id, node_id, attempt_id, fence, worker_id, child_node_id, feedback,
            actor=current_agent_actor.get(),
        )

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
        task_id: str, question: str, attempt_id: str | None = None,
        node_id: str | None = None, fence: Annotated[int, Field(gt=0)] | None = None,
    ) -> str:
        """Pause the task and notify Muse, then STOP working immediately.
        Call this whenever blocked by missing info/decisions, secret/redaction/security
        boundaries, unauthorized destructive operations, or unexpected repo baseline
        conflicts. Never bypass security boundaries or guess past ambiguity.
        For Requirement graph tasks, include the current node_id, attempt_id, and fence.
        If a graph attempt is stale, retry get_my_requirement_graph_node with the same task_id, node_id, attempt_id, and fence while omitting worker_id."""
        engine.request_clarification(
            task_id,
            question,
            actor=current_agent_actor.get(),
            attempt_id=attempt_id,
            node_id=node_id,
            fence=fence,
        )
        if node_id is not None:
            return "Requirement graph Node held for clarification. Stop now. A human answer will schedule a fresh Node attempt."
        return "task blocked; stop now, you will be resumed with the answer"

    @mcp.tool()
    def upload_attachment(
        task_id: str,
        filename: str,
        content_base64: str,
        media_type: str | None = None,
        attempt_id: str | None = None,
        expected_size: Annotated[int | None, Field(ge=0)] = None,
        expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Upload screenshot/report/log bytes to a running task (strict base64).
        Files stay on the Hub, outside git. Default limits: 10 MiB/file,
        50 MiB/task; Hub settings may override these. Optional expected_size and
        expected_sha256 values reject incomplete or altered payloads. Never pass local paths."""
        return engine.upload_attachment(
            task_id,
            AttachmentUpload(
                filename=filename,
                content_base64=content_base64,
                media_type=media_type,
                expected_size=expected_size,
                expected_sha256=expected_sha256,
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
        'changes_requested' (put concrete required changes in summary).
        Local code-stage reports stay running until the worker verifies the
        published branch at finalize. Once submitted, exit so it can finalize."""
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
