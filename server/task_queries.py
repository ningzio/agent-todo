"""Read-only, bounded task views for executors consulting other tasks."""

from __future__ import annotations

import hashlib
from typing import Any

from shared.cue import DEFAULT_ATTACHMENT_CHUNK, MAX_ATTACHMENT_CHUNK
from shared.models import TaskStatus

from .db import Database
from .engine import EngineError
from .merge_queue import public_job

DEFAULT_TEXT_LENGTH = 12000
MAX_TEXT_LENGTH = 20000
EVENT_PREVIEW_LENGTH = 500
MAX_EVENTS = 50
MAX_SEARCH_RESULTS = 100


def text_page(text: str | None, offset: int, length: int) -> dict[str, Any]:
    """Offsets count Unicode code points, not UTF-8 bytes."""
    if offset < 0 or not 1 <= length <= MAX_TEXT_LENGTH:
        raise EngineError(f"offset must be nonnegative; length must be 1..{MAX_TEXT_LENGTH} characters")
    total = len(text or "")
    if offset > total:
        raise EngineError(f"offset {offset} exceeds text length {total}")
    chunk = text[offset:offset + length] if text is not None else None
    end = offset + len(chunk or "")
    return {
        "text": chunk,
        "offset": offset,
        "length": length,
        "returned_chars": len(chunk or ""),
        "total_chars": total,
        "next_offset": end if end < total else None,
        "truncated": offset > 0 or end < total,
        "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest() if text is not None else None,
    }


def event_preview(event: dict[str, Any] | None) -> dict[str, Any] | None:
    if event is None:
        return None
    content = event["content"] or ""
    return {
        **{key: event[key] for key in ("id", "task_id", "actor", "event_type", "created_at")},
        "verdict": event["payload"].get("verdict"),
        "content_preview": content[:EVENT_PREVIEW_LENGTH],
        "content_total_chars": len(content),
        "content_truncated": len(content) > EVENT_PREVIEW_LENGTH,
    }


class TaskQueries:
    def __init__(self, db: Database, *, allowed_repos: list[str] | None = None):
        self.db = db
        self.allowed_repos = allowed_repos

    def _get(self, task_id: str) -> dict[str, Any]:
        task = self.db.get_task(task_id)
        if task is None or (self.allowed_repos is not None
                            and (task["repo"] or "_none") not in self.allowed_repos):
            if self.allowed_repos is not None:
                raise EngineError("not_found")
            raise EngineError(f"task {task_id} not found", code="not_found")
        return task

    def get_task_detail(
        self,
        task_id: str,
        result_offset: int = 0,
        result_length: int = DEFAULT_TEXT_LENGTH,
        events_limit: int = 10,
        *,
        events_before_id: int | None = None,
        events_cursor: int | None = None,
        events_offset: int = 0,
        max_events: int = MAX_EVENTS,
    ) -> dict[str, Any]:
        if not 0 <= events_limit <= max_events:
            raise EngineError(f"events_limit must be 0..{max_events}")
        if (events_before_id is not None and events_cursor is not None
                and events_before_id != events_cursor):
            raise EngineError("events_before_id and events_cursor must match when both are provided")
        cursor = events_before_id if events_before_id is not None else events_cursor
        if cursor is not None and cursor < 1:
            raise EngineError("events cursor must be positive")
        if events_offset < 0:
            raise EngineError("events_offset must be nonnegative")
        task = self._get(task_id)
        page = self.db.event_page(task_id, events_limit, before_id=cursor, offset=events_offset)
        return {
            "task": {key: task[key] for key in (
                "id", "title", "description", "acceptance_criteria", "status", "workflow_type",
                "include_review", "current_stage", "repo", "priority", "context_refs", "created_at", "updated_at", "finished_at", "review_entry_id",
                "created_by",
                "pr_number", "pr_url", "pr_state", "pr_base",
                "merge_job_id", "merge_status", "merge_commit_sha",
            )},
            "result": text_page(task["result_summary"], result_offset, result_length),
            "acceptance": {
                "accepted": task["status"] == TaskStatus.DONE.value,
                "latest_decision": event_preview(self.db.latest_decision_event(task_id)),
                "latest_review": event_preview(self.db.latest_decision_event(task_id, review=True)),
            },
            **page,
            "events": [event_preview(e) for e in page["events"]],
            "events_window": {
                "limit": events_limit,
                "total": page["events_total"],
                "has_older": page["has_more"],
                "has_more": page["has_more"],
                "next_cursor": page["next_cursor"],
                "cursor": cursor,
                "offset": events_offset,
                "order": "oldest_first",
                "content_preview_chars": EVENT_PREVIEW_LENGTH,
                "payloads_included": False,
                "read_content_tool": "get_task_event",
            },
            "attachments": self.db.list_attachments(task_id),
            "attachment_content": {
                "tool": "get_attachment",
                "max_chunk_bytes": MAX_ATTACHMENT_CHUNK,
                "default_chunk_bytes": DEFAULT_ATTACHMENT_CHUNK,
                "scope": "Hub uploads only; worker-local output_files are not uploaded attachments",
            },
            "merge_jobs": [public_job(job) for job in self.db.list_merge_jobs(task_id)],
            "worker_workspaces": self.db.worker_workspaces(task_id),
        }

    def get_task_event(
        self, task_id: str, event_id: int, offset: int = 0, length: int = DEFAULT_TEXT_LENGTH
    ) -> dict[str, Any]:
        self._get(task_id)
        event = self.db.get_event(task_id, event_id)
        if event is None:
            raise EngineError(f"event {event_id} not found for task {task_id}")
        return {
            "event": {key: event[key] for key in ("id", "task_id", "actor", "event_type", "created_at")},
            "verdict": event["payload"].get("verdict"),
            "content": text_page(event["content"], offset, length),
            "payloads_included": False,
        }

    def search_tasks(
        self, keyword: str | None = None, status: str | None = None, limit: int = 20, offset: int = 0
    ) -> dict[str, Any]:
        if status is not None:
            TaskStatus(status)  # Reject invalid filters instead of silently returning no tasks.
        if offset < 0 or not 1 <= limit <= MAX_SEARCH_RESULTS:
            raise EngineError(f"offset must be nonnegative; limit must be 1..{MAX_SEARCH_RESULTS}")
        tasks = self.db.search_tasks(keyword, status, limit + 1, offset,
                                     allowed_repos=self.allowed_repos)
        has_more = len(tasks) > limit
        return {
            "tasks": tasks[:limit],
            "offset": offset,
            "limit": limit,
            "has_more": has_more,
            "next_offset": offset + limit if has_more else None,
        }
