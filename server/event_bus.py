"""Dashboard event contract and bounded, thread-safe after-commit wakeups.

SQLite is the source of truth. The bus holds one flag per subscriber, never
event bodies or a per-event queue. Public payloads contain only the metadata
listed below; source content, actor, artifacts and attachment records stay in
the existing authenticated snapshot/detail APIs.
"""
from __future__ import annotations

import asyncio
import json
import re
import threading
from datetime import datetime
from typing import Any

from starlette.responses import StreamingResponse

from .db import Database

HEARTBEAT_SECONDS = 20
SEND_TIMEOUT_SECONDS = 10
MAX_CONNECTIONS = 64

# Explicit wire taxonomy, including T-206 gates without depending on its columns.
EVENT_TYPES = {
    "created": "task.created", "proposed": "task.created",
    **dict.fromkeys(("approved", "claimed", "lease_expired", "retry", "finalized", "status_changed",
                     "completed", "failed", "cancelled"), "task.status.changed"),
    "progress": "task.progress",
    **dict.fromkeys(("stage_completed", "stage_advanced", "stage_retried",
                     "design_approved", "design_rework_requested", "rework_requested",
                     "gate_approved", "gate_rejected"), "task.stage.changed"),
    **dict.fromkeys(("clarification_requested", "clarification_answered",
                     "notification_suppressed"), "task.attention.changed"),
    "attachment_added": "task.attachment.changed",
    "artifact_cleanup": "task.attachment.changed",
    **dict.fromkeys(("merge_pending", "merge_prechecking", "merge_queued",
                     "merge_running", "merge_succeeded", "merge_conflict", "merge_failed", "merge_superseded"),
                    "task.merge.changed"),
    **dict.fromkeys(("notified", "notification_failed", "notification_retry"), "task.notification.changed"),
}
STATUSES = frozenset(("draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled"))
STAGE_FIELDS = ("stage", "stage_id", "stage_role", "from_stage", "to_stage")
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")


def public_event(row: dict[str, Any]) -> dict[str, Any] | None:
    source = row["event_type"]
    data = row.get("payload")
    data = data if isinstance(data, dict) else {}
    if row["task_id"] == "_system":
        worker_events = {"worker_drain_timeout": "worker.drain.timeout",
                         "worker_offline": "worker.offline", "worker_online": "worker.online"}
        if source not in worker_events:
            return None
        worker_id = data.get("worker_id")
        if not isinstance(worker_id, str) or not worker_id or len(worker_id) > 128:
            return None
        payload = {"worker_id": worker_id}
        if source in {"worker_offline", "worker_online"}:
            for field in ("from_status", "to_status"):
                value = data.get(field)
                if isinstance(value, str) and value in {"online", "offline"}:
                    payload[field] = value
            for field in ("effective_at", "observed_at", "last_heartbeat_at"):
                value = data.get(field)
                if isinstance(value, str) and len(value) <= 64:
                    try:
                        datetime.fromisoformat(value.replace("Z", "+00:00"))
                    except ValueError:
                        continue
                    payload[field] = value
            return {"id": row["id"], "type": worker_events[source],
                    "task_id": "_system", "payload": payload}
        timeout = data.get("drain_timeout_sec")
        if isinstance(timeout, int) and not isinstance(timeout, bool) and timeout >= 0:
            payload["drain_timeout_sec"] = timeout
        return {"id": row["id"], "type": worker_events[source],
                "task_id": "_system", "payload": payload}
    payload: dict[str, Any] = {}
    if source in EVENT_TYPES:
        payload["source_event_type"] = source
    if isinstance(data.get("status"), str) and data["status"] in STATUSES:
        payload["status"] = data["status"]
    for field in STAGE_FIELDS:
        value = data.get(field)
        if isinstance(value, str) and IDENTIFIER.fullmatch(value):
            payload[field] = value
    # T-206 StageDef uses name/role. Its event payload currently uses stage;
    # adapt optional payload metadata without reading a nonexistent task column.
    for target, origin in (("stage_id", "stage"), ("stage_role", "role")):
        value = data.get(origin)
        if target not in payload and isinstance(value, str) and IDENTIFIER.fullmatch(value):
            payload[target] = value
    if isinstance(data.get("needs_human"), bool):
        payload["needs_human"] = data["needs_human"]
    # Versioned task transitions stay metadata-only. Attempt fences, worker
    # identities, prose and arbitrary future fields remain in authenticated APIs.
    transition = data.get("transition")
    if isinstance(transition, dict) and type(transition.get("schema_version")) is int and transition["schema_version"] == 1:
        safe: dict[str, Any] = {"schema_version": 1}
        for field in ("from_status", "to_status"):
            value = transition.get(field)
            if value is None or isinstance(value, str) and value in STATUSES:
                safe[field] = value
        for field in ("from_stage", "to_stage"):
            value = transition.get(field)
            if value is None or isinstance(value, str) and IDENTIFIER.fullmatch(value):
                safe[field] = value
        owner = transition.get("next_owner")
        if isinstance(owner, dict) and isinstance(owner.get("kind"), str) and owner["kind"] in {"executor", "orchestrator", "human", "none"}:
            safe["next_owner"] = {"kind": owner["kind"]}
        payload["transition"] = safe
    return {"id": row["id"], "type": EVENT_TYPES.get(source, "task.event"),
            "task_id": row["task_id"], "payload": payload}


def event_page(
    db: Database, after_id: int, limit: int = 100, space_id: str | None = None
) -> dict[str, Any]:
    page = db.global_event_page(after_id, limit, space_id)
    page["events"] = [event for row in page["events"] if (event := public_event(row)) is not None]
    return page


class ConnectionLimit(Exception):
    pass


class Subscription:
    def __init__(self, bus: EventBus):
        self.bus = bus
        self.loop = asyncio.get_running_loop()
        self.wakeup = asyncio.Event()
        self.pending = False
        self.closed = False

    def clear(self) -> None:
        with self.bus._lock:
            self.pending = False
            self.wakeup.clear()

    def close(self) -> None:
        with self.bus._lock:
            self.closed = True
            self.bus._subscribers.discard(self)


class EventBus:
    def __init__(self, max_connections: int = MAX_CONNECTIONS):
        self.max_connections = max_connections
        self._lock = threading.Lock()
        self._subscribers: set[Subscription] = set()

    @property
    def connection_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    def subscribe(self) -> Subscription:
        with self._lock:
            if len(self._subscribers) >= self.max_connections:
                raise ConnectionLimit
            subscriber = Subscription(self)
            self._subscribers.add(subscriber)
            return subscriber

    def publish(self, committed_ids: tuple[int, ...]) -> None:
        if not committed_ids:
            return
        with self._lock:
            for subscriber in tuple(self._subscribers):
                if subscriber.pending:
                    continue
                subscriber.pending = True
                try:
                    subscriber.loop.call_soon_threadsafe(subscriber.wakeup.set)
                except RuntimeError:  # A stopped event loop cannot retain a slot.
                    subscriber.closed = True
                    self._subscribers.discard(subscriber)


async def event_stream(
    db: Database, subscriber: Subscription, after_id: int, space_id: str | None = None
):
    try:
        yield ": connected\n\n"
        while not subscriber.closed:
            # Clear before reading: a commit during/after the query leaves a wakeup.
            subscriber.clear()
            while True:
                page = await asyncio.to_thread(event_page, db, after_id, 100, space_id)
                for event in page["events"]:
                    yield f"id: {event['id']}\ndata: {json.dumps(event, ensure_ascii=False, separators=(',', ':'))}\n\n"
                after_id = page["next_after_id"]
                if not page["has_more"]:
                    break
            try:
                await asyncio.wait_for(subscriber.wakeup.wait(), HEARTBEAT_SECONDS)
            except TimeoutError:
                yield ": heartbeat\n\n"
    finally:
        subscriber.close()


class EventStreamResponse(StreamingResponse):
    """Bound each ASGI send and release the slot even if cancelled during send."""
    def __init__(self, db: Database, subscriber: Subscription, after_id: int, space_id: str | None = None):
        self.subscriber = subscriber
        super().__init__(event_stream(db, subscriber, after_id, space_id), media_type="text/event-stream", headers={
            "Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no",
        })

    async def __call__(self, scope, receive, send):
        async def bounded_send(message):
            async with asyncio.timeout(SEND_TIMEOUT_SECONDS):
                await send(message)
        try:
            await super().__call__(scope, receive, bounded_send)
        except TimeoutError:
            pass  # A slow reader reconnects from its last processed ID.
        finally:
            self.subscriber.close()
            await self.body_iterator.aclose()
