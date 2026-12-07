"""Executor MCP (for Codex / Antigravity): report progress, ask, submit, propose."""

from __future__ import annotations

from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from shared.models import AttachmentUpload, Priority, TaskCreate, WorkflowType

from .db import Database
from .engine import TaskEngine, summarize

INSTRUCTIONS = (
    "AgentTodo executor. You are working on exactly one task (its id is in your "
    "prompt). Call get_my_task first. Report progress sparingly. If you are blocked "
    "by missing information call request_clarification and stop. When finished call "
    "submit_stage_result. You may only *propose* follow-up work (it becomes a draft)."
)


def create_agent_mcp(engine: TaskEngine, db: Database) -> FastMCP:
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
        return engine.my_task_context(task_id)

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
    def report_progress(task_id: str, message: str) -> str:
        """Log a short progress note (silent: does not wake anyone)."""
        engine.report_progress(task_id, message, actor="executor")
        return "ok"

    @mcp.tool()
    def request_clarification(task_id: str, question: str) -> str:
        """Pause the task and notify Muse, then STOP working immediately.
        Call this whenever blocked by missing info/decisions, secret/redaction/security
        boundaries, unauthorized destructive operations, or unexpected repo baseline
        conflicts. Never bypass security boundaries or guess past ambiguity."""
        engine.request_clarification(task_id, question, actor="executor")
        return "task blocked; stop now, you will be resumed with the answer"

    @mcp.tool()
    def upload_attachment(
        task_id: str, filename: str, content_base64: str, media_type: str | None = None
    ) -> dict[str, Any]:
        """Upload screenshot/report/log bytes to a running task (strict base64).
        Files stay on the Hub, outside git. Default limits: 10 MiB/file,
        50 MiB/task; Hub settings may override these. Never pass local paths."""
        return engine.upload_attachment(task_id, AttachmentUpload(
            filename=filename, content_base64=content_base64, media_type=media_type
        ))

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
            task_id, summary, artifacts, verdict, actor="executor", attachments=attachments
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
                workflow_type=WorkflowType(workflow_type),
                priority=Priority(priority),
            ),
            actor="executor",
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
                workflow_type=WorkflowType(workflow_type),
            ),
            actor="executor",
        )
        return summarize(task)

    return mcp
