"""Server-side aggregates used by the dashboard analytics view."""

from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta, timezone
from statistics import median
from typing import Any

from shared.spaces import is_space_id, space_for_repo

from .db import Database, now_dt

RANGES = {"7d": 7, "30d": 30, "all": None}
_UTC = timezone.utc


def _as_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=_UTC)
    return parsed.astimezone(_UTC)


def _day(value: str | None) -> date | None:
    parsed = _as_dt(value)
    return parsed.date() if parsed else None


def _seconds(start: str | None, end: str | None) -> float | None:
    left, right = _as_dt(start), _as_dt(end)
    if left is None or right is None:
        return None
    return max(0.0, (right - left).total_seconds())


def _ratio(numerator: int, denominator: int) -> float:
    return round(numerator / denominator, 4) if denominator else 0.0


def _number(value: float) -> int | float:
    return int(value) if value == int(value) else round(value, 2)


def _label(value: str | None) -> str:
    return value or "unassigned"


def _dimension(rows: list[dict[str, Any]], field: str) -> list[dict[str, Any]]:
    counts: dict[str, int] = {}
    for row in rows:
        key = _label(row.get(field))
        counts[key] = counts.get(key, 0) + 1
    return [
        {"key": key, "label": key, "count": counts[key]}
        for key in sorted(counts, key=lambda item: (-counts[item], item))
    ]


def _bucket_dates(start: datetime | None, today: date, observed: set[date]) -> list[date]:
    if start is not None:
        first = start.date()
        return [first + timedelta(days=offset) for offset in range((today - first).days + 1)]
    if not observed:
        return []
    first = min(observed)
    return [first + timedelta(days=offset) for offset in range((today - first).days + 1)]


def build_stats(
    db: Database, range_name: str = "7d", space_id: str | None = None
) -> dict[str, Any]:
    """Build the complete analytics response without sending task rows to the browser.

    A range is based on UTC calendar days, including today. Throughput and timing
    use their own event timestamp, so a task created before the selected window
    but completed inside it is still counted as completed.
    """
    if range_name not in RANGES:
        raise ValueError("range must be one of 7d, 30d, all")
    if space_id is not None and not is_space_id(space_id):
        raise ValueError(f"unknown space id: {space_id}")
    current = now_dt()
    today = current.date()
    days = RANGES[range_name]
    start = None if days is None else datetime.combine(
        today - timedelta(days=days - 1), time.min, tzinfo=_UTC
    )
    start_iso = start.isoformat() if start else None

    # Keep the read under the database lock and select only columns needed by
    # analytics. The UI never receives the task descriptions or reports.
    with db._lock:  # noqa: SLF001 - Database owns the connection and lock.
        rows = [dict(row) for row in db._conn.execute(  # noqa: SLF001
            "SELECT id, repo, workflow_type, stage_executor, status, created_at, "
            "started_at, finished_at, locked_by_worker_id, session_refs_json FROM tasks"
        ).fetchall()]

    if space_id is not None:
        rows = [row for row in rows if space_for_repo(row.get("repo")) == space_id]
        for row in rows:
            row["session_refs"] = json.loads(row.pop("session_refs_json") or "{}")
    space_worker_ids: set[str] | None = None
    space_running_by_worker: dict[str, int] = {}
    space_running_by_executor: dict[str, dict[str, int]] = {}
    if space_id is not None:
        space_worker_ids = set()
        for row in rows:
            worker_ids = {row.get("locked_by_worker_id")}
            refs = row.get("session_refs", {})
            if isinstance(refs, dict):
                worker_ids.update(
                    ref.get("worker_id") for ref in refs.values()
                    if isinstance(ref, dict)
                )
            space_worker_ids.update(worker_id for worker_id in worker_ids if worker_id)
            worker_id = row.get("locked_by_worker_id")
            if row.get("status") == "running" and worker_id:
                space_running_by_worker[worker_id] = space_running_by_worker.get(worker_id, 0) + 1
                executor = row.get("stage_executor") or "auto"
                counts = space_running_by_executor.setdefault(worker_id, {})
                counts[executor] = counts.get(executor, 0) + 1

    def in_window(value: str | None) -> bool:
        parsed = _as_dt(value)
        return parsed is not None and (start is None or parsed >= start)

    created_rows = [row for row in rows if in_window(row.get("created_at"))]
    completed_rows = [
        row for row in rows
        if row.get("status") == "done" and in_window(row.get("finished_at"))
    ]
    terminal_rows = [
        row for row in rows
        if row.get("status") in {"failed", "cancelled"} and in_window(row.get("finished_at"))
    ]
    range_rows = created_rows

    observed_days = {
        value for row in rows for value in (_day(row.get("created_at")), _day(row.get("finished_at")))
        if value is not None and (start is None or value >= start.date())
    }
    bucket_days = _bucket_dates(start, today, observed_days)
    throughput_days = []
    for bucket in bucket_days:
        created = sum(_day(row.get("created_at")) == bucket for row in created_rows)
        completed = sum(_day(row.get("finished_at")) == bucket for row in completed_rows)
        failed = sum(_day(row.get("finished_at")) == bucket and row.get("status") == "failed" for row in terminal_rows)
        cancelled = sum(_day(row.get("finished_at")) == bucket and row.get("status") == "cancelled" for row in terminal_rows)
        throughput_days.append({
            "date": bucket.isoformat(),
            "created": created,
            "completed": completed,
            "failed": failed,
            "cancelled": cancelled,
        })

    created_count = len(created_rows)
    completed_count = len(completed_rows)
    failed_count = sum(row.get("status") == "failed" for row in terminal_rows)
    cancelled_count = sum(row.get("status") == "cancelled" for row in terminal_rows)
    terminal_count = completed_count + failed_count + cancelled_count
    throughput = {
        "days": throughput_days,
        "totals": {
            "created": created_count,
            "completed": completed_count,
            "failed": failed_count,
            "cancelled": cancelled_count,
            "terminal": terminal_count,
        },
        "completion_rate": _ratio(completed_count, created_count),
        "failure_cancel_rate": _ratio(failed_count + cancelled_count, created_count),
        "terminal_completion_rate": _ratio(completed_count, terminal_count),
    }

    workflow_values = sorted({
        "simple", "dev_review", "design_first", "research",
        *(row.get("workflow_type") or "simple" for row in rows),
    })
    timing = []
    for workflow in workflow_values:
        finished = [
            seconds for row in completed_rows
            if (row.get("workflow_type") or "simple") == workflow
            for seconds in [_seconds(row.get("started_at") or row.get("created_at"), row.get("finished_at"))]
            if seconds is not None
        ]
        queue = [
            seconds for row in range_rows
            if (row.get("workflow_type") or "simple") == workflow
            for seconds in [_seconds(row.get("created_at"), row.get("started_at"))]
            if seconds is not None
        ]
        timing.append({
            "workflow_type": workflow,
            "completed_count": len(finished),
            "queue_count": len(queue),
            "average_completion_seconds": _number(sum(finished) / len(finished)) if finished else 0,
            "median_completion_seconds": _number(median(finished)) if finished else 0,
            "average_queue_seconds": _number(sum(queue) / len(queue)) if queue else 0,
        })

    all_status_rows = rows
    backlog_statuses = ("queued", "in_review", "blocked", "draft")
    backlog = []
    for status in backlog_statuses:
        matching = [row for row in all_status_rows if row.get("status") == status]
        oldest = min(matching, key=lambda row: _as_dt(row.get("created_at")) or current) if matching else None
        oldest_at = oldest.get("created_at") if oldest else None
        age = _seconds(oldest_at, current.isoformat()) if oldest_at else None
        backlog.append({
            "status": status,
            "count": len(matching),
            "oldest_created_at": oldest_at,
            "oldest_task_id": oldest.get("id") if oldest else None,
            "oldest_age_seconds": _number(age) if age is not None else 0,
        })

    workers = []
    for worker in db.list_workers():
        if space_worker_ids is not None and worker["id"] not in space_worker_ids:
            continue
        running = int(worker.get("running_count") or 0)
        running_by_executor = worker.get("running_by_executor") or {}
        if space_worker_ids is not None:
            running = space_running_by_worker.get(worker["id"], 0)
            running_by_executor = space_running_by_executor.get(worker["id"], {})
        workers.append({
            "id": worker["id"],
            "name": worker.get("name"),
            "running": running,
            "running_count": running,
            "max_concurrency": int(worker.get("max_concurrency") or 0),
            "last_heartbeat_at": worker.get("last_heartbeat_at"),
            "node_kind": worker["node_kind"],
            "last_seen_at": worker["last_seen_at"],
            "connection_method": worker["connection_method"],
            "online": bool(worker.get("online")),
            "running_by_executor": running_by_executor,
        })

    return {
        "range": range_name,
        "range_start": start_iso,
        "generated_at": current.isoformat(),
        "throughput": throughput,
        "timing": timing,
        "distribution": {
            "repo": _dimension(range_rows, "repo"),
            "executor": _dimension(range_rows, "stage_executor"),
            "status": _dimension(range_rows, "status"),
        },
        "workers": workers,
        "backlog": backlog,
    }

