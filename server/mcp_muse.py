"""Orchestrator MCP (for Muse): create tasks and inspect Requirement plans."""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime
from typing import Annotated, Any, Literal, Sequence

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ContentBlock, TextContent, Tool, ToolAnnotations
from pydantic import Field, ValidationError

from shared.agent_plugin import reported_version
from shared.cue import DEFAULT_ATTACHMENT_CHUNK, cue_capabilities
from shared.models import (
    BugUITriage, NotifyPolicy, Priority, ReleaseIntent, StageCreateOverride, StageRouteOverride, TaskCreate, TaskStatus,
)
from shared.requirement_graph import RequirementGraphNodeCodeInputUpdate, RequirementNodeSpec
from shared.workflows import task_stage

from .db import Database
from .engine import EngineError, TaskEngine, summarize
from .release import release_hint
from .task_queries import TaskQueries

log = logging.getLogger(__name__)

READ_ONLY = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
)

INSTRUCTIONS = (
    "AgentTodo orchestrator. Register tasks for local agents (Codex / Antigravity), "
    "inspect task and Requirement graph state, preflight code inputs, edit and seal Requirement plans, "
    "and repair a code-input-blocked graph in place. "
    "The Muse-only delegated_one_time_graph_recovery tool is a single-use, exact-state exception "
    "for the authorized T-704 independent_test recovery. It does not bypass approval Nodes or "
    "the generic request_rework guard. "
    "For a custom multi-Node plan, create a fresh standalone non-research task with draft=true, "
    "create and edit its Requirement graph before approval, approve the proposal without plan "
    "overrides, then seal the queued graph. Approval leaves a planner-created graph unsealed. "
    "Unplanned tasks keep their normal default route. Read-only research stays on legacy dispatch "
    "except where existing rollout gates explicitly admit it. "
    "You can also answer clarification questions and retry or reassign failed legacy stages with retry_stage. "
    "For externally completed releases, an authenticated admin first attests the current graph "
    "and release report. Call close_external_release with that attestation ID. The Hub checks "
    "GitHub and attachment bytes and rejects stale or changed evidence. "
    "Use request_rework for legacy workflow rework or to reopen a terminal agent Node on an "
    "in_review Requirement graph task. For a graph, provide feedback and pass node_id when "
    "more than one agent Node can be reopened. For a failed graph that needs a model change, "
    "call reroute_requirement_graph_node first, then reopen the failed Node with request_rework "
    "and its node_id; the next attempt uses the new model. "
    "Wally may use complete_task for an eligible final legacy in_review acceptance after checking "
    "its result and acceptance criteria, and approve_proposal to release a draft into the queue. "
    "For final root acceptance only, first call get_delegated_acceptance_context to obtain each "
    "current review digest and graph writer delivery identity, then call delegated_acceptance "
    "with per-item task_id, decision, expected_context_digest, verification_summary, and an explicit "
    "reject_target when rejecting. Supply Ning's verbatim authorization and timezone-aware time. "
    "A graph reject target is node:<node_id> for a safe node or side_effect:<node_id> only when "
    "Ning explicitly authorized reopening that side effect. Graph writer PR evidence is checked "
    "against the current delivery commit. Legacy intermediate human gates remain Dashboard/API-only. "
    "Required graph approval Nodes keep the separate Ning-authorized delegated approval path. "
    "authorization_source_id is a stable hash derived from authorization fields. It has no canonical "
    "chat-message linkage and provides no proof of authenticity. The Hub trusts the authenticated "
    "Muse channel's self-report and does not independently verify chat content. One standing authorization may "
    "produce distinct action IDs for different tasks or review visits. Single-use checks reject an "
    "identical old request, while expected_context_digest rejects reuse against a different visit. "
    "They do not prevent Wally from constructing a new request from an old quote, which remains "
    "inside the authenticated Muse-channel trust boundary. Delegated actions never impersonate "
    "a human session. "
    "For a required graph approval Node, first read approval_contexts from get_requirement_graph_state. "
    "decide_requirement_graph_approval is available only for a Ning-authorized delegated decision; "
    "include the current context_digest, a unique one-time authorization_id, the literal owner "
    "identifier Ning, verbatim quote, timezone-aware authorization time, and condition note. "
    "Authorization is Wally/Muse's self-reported chat attribution; the Hub does not verify chat content. "
    "complete_task cannot bypass intermediate human gates or perform non-delegated root Requirement "
    "acceptance. delegated_acceptance is the only Muse MCP path for Ning-authorized final root "
    "decisions. This MCP provides no legacy gate or skip actions. "
    "You are woken by email when a task is blocked, failed or ready for review. "
    "Write clear acceptance_criteria: executors use it to know when they are done. "
    "Use description for the task brief; unknown tool arguments are rejected. "
    "Use list_tasks(paginated=true) for total/has_more/next_offset; legacy calls return arrays. "
    "get_task_detail(view='summary') avoids repeated reports and pages result.text; "
    "the default full view preserves audit history. Creation receipts preview the saved brief "
    "and report advisory eligibility; diagnostics do not guarantee a claim. "
    "Tool errors have isError=true and error {code,message,retryable,fields}. "
    "Do not use complete_task to decide intermediate legacy human gates or accept a root Requirement. "
    "Use delegated_acceptance only with Ning authorization for final root decisions. "
    "Use the authenticated Dashboard/API for non-delegated human decisions."
)


def _error_result(code: str, message: str, *, fields: list[dict[str, Any]] | None = None,
                  context: dict[str, Any] | None = None) -> CallToolResult:
    body = {"error": {"code": code, "message": message, "retryable": False,
                      "fields": fields or [], **(context or {})}}
    return CallToolResult(isError=True, structuredContent=body,
                          content=[TextContent(type="text", text=json.dumps(body, ensure_ascii=False))])


def _allowed_values(schema: dict[str, Any], field: str) -> list[Any] | None:
    node = schema.get("properties", {}).get(field, {})
    for option in node.get("anyOf", [node]):
        if "$ref" in option:
            option = schema.get("$defs", {}).get(option["$ref"].rsplit("/", 1)[-1], {})
        if "enum" in option:
            return option["enum"]
    return None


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
    ) -> Sequence[ContentBlock] | dict[str, Any] | CallToolResult:
        tool = next((tool for tool in await self.list_tools() if tool.name == name), None)
        if tool is None:
            return _error_result("unknown_tool", f"Unknown tool: {name}")
        unknown = sorted(arguments.keys() - tool.inputSchema.get("properties", {}).keys())
        if unknown:
            hint = (
                " Use description for the task brief."
                if name == "create_task" and "brief" in unknown
                else " See tools/list for supported arguments."
            )
            return _error_result("invalid_arguments", f"Unknown arguments for {name}: {', '.join(unknown)}.{hint}",
                                 fields=[{"field": key, "message": "Unknown argument"} for key in unknown])
        try:
            return await super().call_tool(name, arguments)
        except ToolError as exc:
            cause: BaseException = exc
            # Preserve domain error codes even when an EngineError wraps a
            # lower-level workflow validation exception.
            while cause.__cause__ is not None and not isinstance(cause, (EngineError, ValidationError)):
                cause = cause.__cause__
            if isinstance(cause, ValidationError):
                fields = []
                for error in cause.errors(include_url=False, include_input=False)[:10]:
                    field = ".".join(str(part) for part in error["loc"])
                    item = {"field": field, "message": error["msg"]}
                    allowed = _allowed_values(tool.inputSchema, field)
                    if allowed is not None:
                        item["allowed_values"] = allowed
                    fields.append(item)
                return _error_result("invalid_arguments", "; ".join(
                    f"{item['field']}: {item['message']}" for item in fields), fields=fields)
            if isinstance(cause, EngineError):
                fields = [{"field": cause.field, "message": str(cause)}] if cause.field else []
                return _error_result(cause.code, str(cause), fields=fields, context=cause.context)
            if isinstance(cause, ValueError):
                return _error_result("invalid_arguments", str(cause))
            if isinstance(cause, sqlite3.Error):
                log.exception("Orchestrator tool %s failed in SQLite", name)
                message = (
                    "database or disk is full; free storage before retrying"
                    if getattr(cause, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL else
                    "Database operation failed; consult the Hub logs before retrying."
                )
                return _error_result("storage_error", message,
                                     context={"storage_code": getattr(cause, "sqlite_errorname", None)})
            log.exception("Orchestrator tool %s failed", name)
            return _error_result("internal_error", "Internal tool error; consult the Hub logs before retrying.")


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
        stage_overrides: dict[str, StageCreateOverride] | None = None,
        bug_ui_triage: BugUITriage | None = None,
        acceptance_executor: str = "human",
        release: ReleaseIntent | None = None,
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
        machine (also for rework); bug_ui pins development. stage_overrides can
        set per-stage executor/model/effort/capabilities, permission declarations,
        a session permission ceiling, and a pinned agent.
        adviser = one readonly Dot consultation stage requiring an explicit verdict.
        executor optionally overrides the first stage's agent. For Dot use
        workflow_type="adviser" (executor="dot" optional); Dot cannot run write
        stages. A dev_review review may use stage_overrides={"review":{"executor":"dot"}}.
        Dot dispatch requires a project grant and an active subscription; Dot's
        list_assigned_tasks renews local subscriptions for authorized projects.
        draft=true parks it until approve_proposal. bug_ui keeps acceptance at a
        human gate by default. Cue cannot set viewport/theme or count network requests.
        Check list_workers agent_capabilities before routing browser acceptance.
        stage_options and stage_overrides can only refer to stages in the preset.
        bug_ui_triage={trivial:true} or {user_screenshot:true,code_verified:true}
        skips qc_repro automatically; otherwise pre-confirmation runs first.
        Declare release scope with release={node_key,operation,target_branch,environment}.
        Use the exact stage or graph key. Every execute merge/deploy permission needs
        its matching target_branch/environment. Environment is a stable lowercase ID
        such as production, staging or osaka-production. Execute requires human
        pr.merge/deploy. Approve and verify never grant execution.
        For a standalone deployment, use executor="human", stage_overrides execute
        required_permissions=["deploy"], and release with node_key execute,
        operation execute, environment production. Wally performs that operation
        outside an automatic worker and attaches the verified release report.
        Put the brief in description (not brief); unknown arguments are errors.
        Returns saved description/acceptance_criteria previews (500 characters,
        with total_chars/truncated), effective first-stage routing and advisory
        eligibility. A missing worker is a warning, not a creation failure.
        Use get_task_detail for the full brief or frozen plan.
        """
        if not title.strip():
            raise EngineError("title must contain non-whitespace characters",
                              code="invalid_arguments", field="title")
        task = engine.create_task(
            TaskCreate(
                title=title,
                release=release,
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
        receipt = summarize(task)
        receipt.update(release_hint(task))
        for field in ("description", "acceptance_criteria"):
            text = task[field] or ""
            receipt.update({field: text[:500], f"{field}_total_chars": len(text),
                            f"{field}_truncated": len(text) > 500})
        stage = task_stage(task)
        receipt.update({"required_capabilities": stage.required_capabilities,
                        "model": stage.model, "effort": stage.effort,
                        "permission_mode": task["permission_mode"]})
        receipt["eligibility"] = engine.task_eligibility(task["id"])
        return receipt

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
        offset: Annotated[int, Field(ge=0)] = 0,
        paginated: bool = False,
        repo_is_null: bool = False,
        parent_is_null: bool = False,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """Newest task numbers first; exact status/parent_id/repo filters combine with AND.

        Default returns the legacy array; offset pages it without changing shape.
        paginated=true returns {tasks,total,offset,limit,has_more,next_offset}.
        Follow next_offset until null. Default 30, limit 1..100; offset >= 0.
        Pages reflect current data; concurrent changes may require a restart.
        Null/empty repo or parent_id means no filter. repo_is_null/parent_is_null
        select tasks without that value; combining with a nonempty filter errors.
        result_summary is a 300-character preview; result_summary_truncated and
        result_summary_total_chars describe it. get_task_detail reads the full result.
        """
        filters = {"repo_is_null": repo_is_null, "parent_is_null": parent_is_null}
        if paginated:
            page = db.task_page(status, parent_id, repo, limit, offset, **filters)
            page["tasks"] = [summarize(t) for t in page["tasks"]]
            return page
        return [summarize(t) for t in db.list_tasks(status, parent_id, repo, limit, offset, **filters)]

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
        events_limit: Annotated[int, Field(ge=0, le=100)] = 20,
        events_before_id: Annotated[int, Field(ge=1)] | None = None,
        events_cursor: Annotated[int, Field(ge=1)] | None = None,
        events_offset: Annotated[int, Field(ge=0)] = 0,
        view: Literal["full", "summary"] = "full",
        result_offset: Annotated[int, Field(ge=0)] | None = None,
        result_length: Annotated[int, Field(ge=1, le=20000)] | None = None,
    ) -> dict[str, Any]:
        """Full task: spec, artifacts (branch/PR), blocking question,
        last_progress_at / last_progress_message, recent events (including
        periodic progress events), subtasks and follow-up draft proposals.
        events_total is the full count; when has_more, pass next_cursor as
        events_before_id (or events_cursor) to read older events. ID cursors
        take precedence over events_offset; each page stays oldest first.
        events_limit is 0..100 (default 20); 0 omits events. Result and event
        contents are returned in full by default (view=full), preserving existing
        audit fields. view=summary omits repeated session/history/artifact/plan
        bodies, previews events (500 characters, no payloads), and returns result
        text in 12000-character pages (max 20000). In summary mode, follow
        result.next_offset as result_offset; sha256 verifies the complete text.
        Summary keeps the current worker lock, progress and relationship IDs.
        events_window.read_content_tool/read_content_arguments retrieve the same
        event window with full content. Read view=full for artifact metadata,
        the full spec, frozen plan, children and proposals.
        result_offset/result_length require view=summary. Full audit data remains
        available with view=full. eligibility explains current claim blockers,
        using reported worker inputs; it never reserves a worker or changes state.
        """
        if (events_before_id is not None and events_cursor is not None
                and events_before_id != events_cursor):
            raise EngineError("events_before_id and events_cursor must match when both are provided",
                              code="invalid_arguments", field="events_cursor")
        if view == "summary":
            # The executor query already provides bounded, hash-verifiable result
            # pages and explicit event previews without loading audit projections.
            detail = TaskQueries(db).get_task_detail(
                task_id, result_offset or 0, result_length if result_length is not None else 12000,
                events_limit, events_before_id=events_before_id,
                events_cursor=events_cursor, events_offset=events_offset, max_events=100,
            )
            task = db.get_task(task_id)
            if task is None:
                raise EngineError(f"task {task_id} not found", code="not_found")
            detail["task"].update({key: task[key] for key in (
                "stage_executor", "permission_mode", "required_capabilities", "blocking_question", "needs_human",
                "locked_by_worker_id", "last_progress_at", "last_progress_message", "parent_id", "source_task_id",
            )})
            # The shared executor projection points at get_task_event, which is
            # not a Muse tool. Freeze the upper event ID so a new event cannot
            # shift this full-content read to a different window.
            events = detail["events"]
            detail["events_window"].update({
                "read_content_tool": "get_task_detail",
                "read_content_arguments": {
                    "task_id": task_id, "view": "full", "events_limit": len(events),
                    "events_before_id": events[-1]["id"] + 1 if events else None,
                },
            })
            detail["task"]["required_capabilities"] = task_stage(task).required_capabilities
            detail["task"]["description"] = task["description"][:500]
            detail["task"]["acceptance_criteria"] = task["acceptance_criteria"][:500]
            for field in ("description", "acceptance_criteria"):
                detail["task"].update({f"{field}_total_chars": len(task[field]),
                                       f"{field}_truncated": len(task[field]) > 500})
        else:
            if result_offset is not None or result_length is not None:
                field = "result_length" if result_length is not None else "result_offset"
                raise EngineError(f"{field} requires view=summary", code="invalid_arguments", field=field)
            detail = engine.task_detail(
                task_id, events_limit, events_before_id=events_before_id,
                events_cursor=events_cursor, events_offset=events_offset,
            )
        detail["eligibility"] = engine.task_eligibility(task_id)
        return detail

    @mcp.tool()
    def list_attachments(task_id: str) -> list[dict[str, Any]]:
        """List task attachments: id, name, media_type, size_bytes and SHA-256."""
        return engine.list_attachments(task_id)

    @mcp.tool()
    def get_attachment(
        task_id: str, attachment_id: str, offset: int = 0, length: int = DEFAULT_ATTACHMENT_CHUNK,
        expected_size: int | None = None, expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Read Hub bytes. Default 12288 bytes, max 1 MiB (Cue max 12288).

        Pin size_bytes and sha256 as expected_size and expected_sha256. Decode each
        content_base64 separately, check returned_bytes and chunk_sha256, then append.
        Retry an incomplete page at the same byte offset. Follow next_offset until
        null and verify the assembled size and SHA-256 before using the file.
        """
        return engine.get_attachment(
            task_id, attachment_id, offset, length,
            expected_size=expected_size, expected_sha256=expected_sha256,
        )

    @mcp.tool(annotations=READ_ONLY)
    def get_requirement_graph_state(task_id: str) -> dict[str, Any]:
        """Read the graph and current per-visit approval_contexts for in-review approval Nodes."""
        return engine.get_requirement_graph_state(task_id)

    @mcp.tool(annotations=READ_ONLY)
    def get_delegated_one_time_graph_recovery_context(
        task_id: str, failed_node_id: str, downstream_node_id: str,
    ) -> dict[str, Any]:
        """Read the exact current digest required by the T-704 one-time exception."""
        return engine.get_delegated_one_time_graph_recovery_context(
            task_id, failed_node_id, downstream_node_id,
        )

    @mcp.tool()
    def delegated_one_time_graph_recovery(
        task_id: str,
        failed_node_id: str,
        downstream_node_id: str,
        authorized_by: Annotated[str, Field(min_length=1)],
        authorization_quote: Annotated[str, Field(min_length=1)],
        authorization_at: Annotated[str, Field(min_length=1)],
        authorization_id: Annotated[str, Field(min_length=1, max_length=200)],
        expected_context_digest: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")],
        reason: Annotated[str, Field(min_length=1)],
    ) -> dict[str, Any]:
        """Consume the exact, single-use Ning authorization for T-704 recovery.

        This tool exists only on the Muse MCP. It is bound to T-704's failed
        develop Node and blocked independent_test verdict Node, records the
        authorization and residual-risk acceptance in the task audit, and
        returns later Nodes to dependency waiting without approving or deploying.
        Use authorization_id="T-704-independent-test-20261225T123419+0800" and
        reason="接受无法证明无宿主副作用的残余风险". Failed checks do not consume it.
        """
        return engine.delegated_one_time_graph_recovery(
            task_id, failed_node_id, downstream_node_id,
            authorized_by=authorized_by,
            authorization_quote=authorization_quote,
            authorization_at=authorization_at,
            authorization_id=authorization_id,
            expected_context_digest=expected_context_digest,
            reason=reason,
            actor="muse",
        )

    @mcp.tool(annotations=READ_ONLY)
    def get_t704_rejection_limit_context() -> dict[str, Any]:
        """Read the fresh T-704 graph digest and any required_feedback for this attempt."""
        return engine.get_t704_rejection_limit_context()

    @mcp.tool()
    def delegated_t704_rejection_limit_rework(
        authorized_by: Annotated[str, Field(min_length=1)],
        authorization_quote: Annotated[str, Field(min_length=1)],
        authorization_at: Annotated[str, Field(min_length=1)],
        authorization_id: Annotated[str, Field(min_length=1, max_length=200)],
        expected_context_digest: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")],
        feedback: Annotated[str, Field(min_length=1)],
    ) -> dict[str, Any]:
        """Consume Ning's single-use authorization for a T-704 develop round or timeout retry.

        Supply Ning's literal authorization quote, timezone-aware time, unique authorization_id,
        the current context digest, and concrete feedback. The Hub requires an exact match
        to a registered grant for this rejection round. A failed develop timeout requires
        its own grant, bound to the prior use and failed attempt. When the context returns
        required_feedback, pass that exact string as feedback. The Hub audits one use
        and leaves Cue, release approval and deployment behind their existing dependencies.
        """
        return engine.delegated_rejection_limit_rework(
            "T-704", "node:cb48eac050e441c0bb02dae9797424fc",
            "node:53c2890bb7ce4dcda2da897c73763f0a",
            authorized_by=authorized_by, authorization_quote=authorization_quote,
            authorization_at=authorization_at, authorization_id=authorization_id,
            expected_context_digest=expected_context_digest, feedback=feedback, actor="muse",
        )

    @mcp.tool()
    def decide_requirement_graph_approval(
        task_id: str,
        node_id: str,
        decision: Literal["approved", "changes_requested"],
        authorized_by: Annotated[str, Field(min_length=1)],
        authorization_quote: Annotated[str, Field(min_length=1)],
        authorization_at: datetime,
        authorization_id: Annotated[str, Field(min_length=1, max_length=200)],
        expected_context_digest: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")],
        note: Annotated[str, Field(min_length=1)],
    ) -> dict[str, Any]:
        """Record Ning's explicitly authorized decision on the current required approval visit.

        Read expected_context_digest from get_requirement_graph_state.approval_contexts first.
        authorization_id is single-use. Authorization is a Wally/Muse self-reported chat
        attribution; the Hub does not independently verify the quote or chat source.
        This does not decide a legacy gate or accept the graph root.
        """
        return engine.decide_requirement_graph_approval(
            task_id, node_id,
            approved=decision == "approved",
            note=note,
            actor="muse",
            authorized_by=authorized_by,
            authorization_quote=authorization_quote,
            authorization_at=authorization_at,
            authorization_id=authorization_id,
            expected_context_digest=expected_context_digest,
        )

    @mcp.tool(annotations=READ_ONLY)
    def preflight_requirement_graph_code_inputs(task_id: str) -> dict[str, Any]:
        """Report every Node's declared code input and upstream writer ancestors."""
        return engine.preflight_requirement_graph_code_inputs(task_id)

    @mcp.tool()
    def repair_requirement_graph_code_inputs(
        task_id: str,
        expected_revision: Annotated[int, Field(ge=0)],
        node_updates: list[RequirementGraphNodeCodeInputUpdate],
        reason: Annotated[str, Field(min_length=1)],
        non_code_succeeded_node_keys: list[str] | None = None,
    ) -> dict[str, Any]:
        """Repair a code-input-blocked active graph without rerunning completed Nodes.

        Node updates may only target root Nodes with no attempt history. A succeeded
        workspace writer listed in non_code_succeeded_node_keys is converted to a
        non-code Node only when it never required delivery, has no delivery record,
        and each stored publication is remotely verified to have no code contribution.
        Attachments and results stay owned by the original completed attempts.
        """
        return engine.repair_requirement_graph_code_inputs(
            task_id, expected_revision, node_updates,
            reason=reason,
            non_code_succeeded_node_keys=non_code_succeeded_node_keys,
            actor="muse",
        )

    @mcp.tool()
    def recover_requirement_graph_delivery(task_id: str, node_id: str, attempt_id: str) -> dict[str, Any]:
        """Release a running graph's pre-upgrade code delivery hold using the latest completed
        writer attempt's stored proof. Read IDs from get_requirement_graph_state first.
        This cannot supply a replacement commit, decide an approval, or accept the root.
        """
        return engine.recover_requirement_graph_delivery(task_id, node_id, attempt_id)

    @mcp.tool()
    def create_requirement_graph_draft(task_id: str) -> dict[str, Any]:
        """Start a custom graph draft for a fresh standalone non-research proposal.

        Create the task with draft=true, then create and edit this graph before calling
        approve_proposal without plan overrides. Approval leaves the graph unsealed so Muse
        can finish planning before seal_requirement_graph activates it. Read-only research
        remains on legacy dispatch, except for its separately guarded rollout paths.
        """
        return engine.create_requirement_graph_draft(task_id, actor="muse")

    @mcp.tool()
    def edit_requirement_graph_draft(
        task_id: str,
        expected_revision: Annotated[int, Field(ge=0)],
        nodes: list[RequirementNodeSpec],
    ) -> dict[str, Any]:
        """Replace draft Node contracts. Dependencies and on_reject use sibling node_key values.

        Every edit requires the current Requirement revision. Stale revisions fail with
        revision_conflict and report the current_revision so the caller can reread state.
        required_gate Nodes cannot be removed or cleared. For external merge/deploy, use
        one terminal agent Node with execution_mode=interactive, workspace_policy=none,
        permission_mode=readonly and required_permissions containing pr.merge and/or deploy.
        Never grant release work to an automatic worker.
        """
        return engine.edit_requirement_graph_draft(
            task_id, expected_revision, nodes, actor="muse",
        )

    @mcp.tool()
    def seal_requirement_graph(
        task_id: str, expected_revision: Annotated[int, Field(ge=0)],
    ) -> dict[str, Any]:
        """Seal and activate a queued graph using expected_revision compare-and-swap."""
        return engine.seal_requirement_graph(task_id, expected_revision, actor="muse")

    @mcp.tool()
    def close_external_release(
        task_id: str, attestation_id: Annotated[int, Field(gt=0, strict=True)],
    ) -> dict[str, Any]:
        """Settle an idle release leaf using the latest authenticated admin attestation ID.

        Admin GET /api/admin/tasks/{task_id}/requirement-graph/external-release?node_id=...
        supplies context_digest. Admin POST to the same path binds that digest, decision,
        PR and a completed Node's UTF-8 report containing the canonical PR URL, full head
        and merge SHAs and, for deployments, the deployed SHA and version. The Hub checks
        GitHub at closure. Accept requires all other Nodes to have succeeded. Supersede
        cancels the graph without approving outstanding gates.
        """
        return engine.close_external_release(task_id, attestation_id, actor="muse")

    @mcp.tool()
    def answer_clarification(task_id: str, answer: str) -> dict[str, Any]:
        """Answer a blocked task's question; it returns to the queue and resumes."""
        return summarize(engine.answer_clarification(task_id, answer, actor="muse"))

    @mcp.tool()
    def approve_proposal(
        task_id: str,
        workflow_type: str | None = None,
        required_capabilities: list[str] | None = None,
        priority: Priority | None = None,
        include_review: bool | None = None,
    ) -> dict[str, Any]:
        """Approve a draft so it is released to the queue.

        Optional overrides match the Dashboard approval action. The engine keeps the
        frozen-plan and Requirement graph batch guards in force. This tool is available
        only on the Wally/Muse MCP endpoint.
        """
        overrides = {
            "workflow_type": workflow_type,
            "required_capabilities": required_capabilities,
            "priority": priority,
            "include_review": include_review,
        }
        return summarize(engine.approve_proposal(task_id, overrides, actor="muse"))

    @mcp.tool()
    def set_task_pr(task_id: str, pr_number: int, pr_state: str = "open",
                    pr_url: str | None = None, pr_base: str | None = None) -> dict[str, Any]:
        """Record a manually created PR or merged/closed state when GitHub is unavailable.

        Trusted orchestrator fallback, audited in task events. Code tasks require
        repo + published branch_name. pr_url must match the configured GitHub repo.
        With GITHUB_TOKEN, authenticated Dashboard/API acceptance refreshes and validates it.
        """
        return summarize(engine.set_task_pr(task_id, pr_number, pr_state, pr_url, pr_base, actor="muse"))

    @mcp.tool()
    def complete_task(task_id: str, note: str = "") -> dict[str, Any]:
        """Wally/Muse final acceptance for an eligible in_review legacy task.

        Review the task report against its acceptance criteria first. The engine still
        requires a merged PR for code changes and honors its verified no-diff exemption.
        This tool cannot decide an intermediate human gate or perform delegated root acceptance.
        Ning-authorized final root decisions use delegated_acceptance.
        This tool is available only on the Wally/Muse MCP endpoint.
        """
        return summarize(engine.complete_task(task_id, note, actor="muse"))

    @mcp.tool()
    def get_delegated_acceptance_context(
        task_ids: Annotated[list[str], Field(min_length=1)],
    ) -> dict[str, Any]:
        """Read current eligible root review digests and graph writer publication identities.

        This preflight does not synchronize PR state or create a PR. A later decision must pass
        each returned expected_context_digest. The final decision independently checks current
        legacy or graph delivery evidence without trusting cached PR state.
        """
        return engine.get_delegated_acceptance_context(task_ids)

    @mcp.tool()
    def delegated_acceptance(
        items: Annotated[list[dict[str, Any]], Field(min_length=1)],
        authorized_by: Annotated[str, Field(min_length=1)],
        authorization_quote: Annotated[str, Field(min_length=1)],
        authorization_at: str,
    ) -> dict[str, Any]:
        """Perform Ning-authorized final root decisions with one proof and audit per item.

        Each item requires task_id, decision, expected_context_digest, and its own
        verification_summary. A reject also requires reject_target. Graph writer PRs
        must identify current delivery node_id, attempt_id, and pr_number. Legacy code
        delivery requires a current commit-bound merged PR, verified merge job, or no-diff
        proof. Cached PR state alone is insufficient. Failures are reported per item without
        rolling back successful decisions.
        """
        result = engine.delegated_acceptance(
            items,
            authorized_by=authorized_by,
            authorization_quote=authorization_quote,
            authorization_at=authorization_at,
        )
        if len(result["results"]) == 1 and result["results"][0]["ok"]:
            result["task"] = result["results"][0]["task"]
        return result

    @mcp.tool()
    def reroute_requirement_graph_node(
        task_id: str,
        node_id: str,
        model: Annotated[str, Field(min_length=1)],
        reason: Annotated[str, Field(min_length=1)],
    ) -> dict[str, Any]:
        """Change only an inactive, unsuccessful agent Node's requested Codex model.

        Pending, ready, blocked, and failed Nodes are eligible. Cancelled Nodes are
        eligible only while their graph is failed. The Node's resolved executor must
        be Codex. Dot, Cue, auto, and unknown routes are rejected without mutation.
        The next claim and Attempt record the requested model, which the Codex worker
        passes to its CLI. This records requested routing and does not attest to a
        provider's execution. Succeeded, running, and approval Nodes are never
        rerouted. For a failed graph, reroute the failed Node first, then call
        request_rework with that node_id. Other Node contracts, dependencies,
        permissions, and historical attempts are preserved. Muse-only.
        """
        return engine.reroute_requirement_graph_node(
            task_id, node_id, model, reason, actor="muse",
        )

    @mcp.tool()
    def request_rework(
        task_id: str,
        feedback: Annotated[str, Field(min_length=1)],
        node_id: str | None = None,
    ) -> dict[str, Any]:
        """Request rework as the orchestrator.

        Legacy tasks retain first-stage rework. For a held Requirement graph,
        this reopens one terminal agent Node in place, including the failed Node of a
        failed graph, and preserves prior attempts and results. For a failed graph that
        needs a model change, call reroute_requirement_graph_node first, then reopen the
        failed Node here with node_id. The next Codex attempt receives the requested
        model. Recovery preflights the whole root graph in one transaction. It restores
        untouched cancelled Nodes with no attempt history and blocked descendants that
        depend on the failed Node. Succeeded and skipped Nodes remain unchanged. Recovery
        fails closed if another Node failed, a child Requirement exists, or a cancelled
        Node has attempt history. A sole safe candidate may be selected automatically
        for other held graphs. Running Nodes and approval Nodes cannot be reopened. Started downstream
        work blocks rework except for held readonly verdicts and, on failed graphs,
        non-publishing workspace-write verdicts without server-ops. All historical
        grants must fit the sealed ceiling. Reviews retain their history. The
        reset fails closed for Dot attempts because the historical `dot.create_task`
        OAuth scope is not frozen in AttemptHistory.
        """
        return summarize(engine.request_rework(
            task_id, feedback, actor="muse", node_id=node_id,
        ))

    @mcp.tool()
    def retry_review(task_id: str) -> dict[str, Any]:
        """Retry only the review stage of a failed/blocked dev_review or design_first task.

        Requires current_stage=review and dev branch_name or commit_sha metadata.
        Keeps dev results and review_round unchanged, resets review retries, and
        starts a fresh review session. Use the authenticated Dashboard/API rework action
        when a human decision is to send development back for changes.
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
        """Workers with capabilities, load, online status and reported runtime and plugin versions."""
        return [
            {
                "id": w["id"],
                "capabilities": w["capabilities"],
                "agent_capabilities": {"cue": cue_capabilities()} if "cue" in w["capabilities"] else {},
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
                "last_seen_at": w["last_seen_at"],
                "connection_method": w["connection_method"],
                "node_kind": w["node_kind"],
                "capability_profile": w["capability_profile"],
                "liveness_until": w["liveness_until"],
                "version": w["version"],
                "plugin_version": reported_version(w["metadata"].get("plugin_version")),
            }
            for w in db.list_workers(engine.settings.lease_seconds)
        ]

    return mcp
