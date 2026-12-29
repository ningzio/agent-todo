"""Cue Trigger-and-Monitor executor adapter.

Dispatches claimed tasks over HTTP(S) to a Cue Webhook Trigger using a
CloudEvents-style JSON envelope, then stays resident to monitor task state and
keep the Hub lease alive until Cue advances/settles the task via Agent MCP.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import ssl
import time
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx

from shared.cue import cue_capabilities
from shared.workflows import task_stage

from ..config import validate_cue_webhook_url
from ..hub_client import HubClient
from ..worktree import WorktreeHandle
from .base import ExecutionResult, ProgressCallback

log = logging.getLogger("agent_todo.worker.cue")

MAX_WEBHOOK_BODY_BYTES = 1 * 1024 * 1024  # 1 MiB cap (below Cue's 2 MiB limit)
RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
NON_RETRYABLE_STATUS_CODES = frozenset({400, 401, 403, 404})
SETTLED_TASK_STATUSES = frozenset({"in_review", "blocked", "done"})
ABORTED_TASK_STATUSES = frozenset({"cancelled", "failed"})

_TRUNCATION_SUFFIX = (
    "\n\n[Truncated for webhook size limit; call get_my_task(task_id) for full specification]"
)
_GRAPH_INSTRUCTIONS = (
    "First call get_my_requirement_graph_node with task_id, node_id, attempt_id, fence, "
    "and worker_id from this payload. Read node.instruction, node.acceptance and "
    "current_delivery and upstream_artifacts; get_my_task supplies only root task context. "
    "current_delivery is the authoritative checkout binding for this attempt. "
    "SHA strings in task text, Node prose, rework feedback, or approval notes are preserved "
    "authored or historical text and do not select a checkout. If any such prose requires a "
    "different checkout, stop and request clarification. "
    "Acknowledge immediately and report ongoing activity with report_requirement_graph_progress "
    "using the same fenced identity. Upload evidence with upload_requirement_graph_node_evidence, "
    "then call submit_requirement_graph_node_result with your summary and explicit verdict when "
    "required, and stop after it succeeds. The worker confirms the result. "
    "Respect the Node's permissions and all human gates. "
    "Do not call the legacy task-level submit_stage_result or transition the root task."
)
_GRAPH_TRUNCATION_SUFFIX = (
    "\n\n[Truncated for webhook size limit; call get_my_requirement_graph_node with "
    "task_id, node_id, attempt_id, fence, and worker_id from this payload for the full Node contract]"
)
_BEARER_RE = re.compile(r"(Bearer\s+)[^\s\"',;]+", re.IGNORECASE)


def _utc_now_iso_z() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_iso_utc(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        raw = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def sanitize_text(text: str, secrets: Iterable[str | None] = ()) -> str:
    """Scrub secret values and Bearer tokens before writing to logs or summaries."""
    cleaned = text or ""
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    cleaned = _BEARER_RE.sub(r"\1[REDACTED]", cleaned)
    return cleaned


def build_dispatch_id(task_id: str, stage: str, claim_id: str) -> str:
    return f"agenttodo:{task_id}:{stage}:{claim_id}"


def _encode_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _truncate_field_to_fit(
    payload: dict[str, Any], field_name: str, max_bytes: int,
    *, suffix: str = _TRUNCATION_SUFFIX,
) -> bytes:
    data = payload["data"]
    original = data.get(field_name) or ""
    if not original:
        return _encode_json(payload)

    encoded = _encode_json(payload)
    if len(encoded) <= max_bytes:
        return encoded

    lo, hi = 0, len(original)
    best: bytes | None = None
    best_value: str | None = None
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = (original[:mid].rstrip() + suffix) if mid > 0 else suffix.strip()
        data[field_name] = candidate
        cand_bytes = _encode_json(payload)
        if len(cand_bytes) <= max_bytes:
            best = cand_bytes
            best_value = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    if best is not None:
        data[field_name] = best_value
        return best
    data[field_name] = ""
    return _encode_json(payload)


def build_cloudevents_payload(
    task: dict[str, Any],
    *,
    stage: str,
    claim_id: str,
    dispatch_id: str,
    handle: WorktreeHandle | None = None,
    prompt: str = "",
    max_bytes: int = MAX_WEBHOOK_BODY_BYTES,
) -> tuple[dict[str, Any], bytes]:
    """Construct a bounded CloudEvents 1.0 JSON payload with no secrets."""
    attempt = int(task.get("retry_count") or 0) + 1
    payload: dict[str, Any] = {
        "specversion": "1.0",
        "id": dispatch_id,
        "source": "agenttodo",
        "type": "task.claimed",
        "time": _utc_now_iso_z(),
        "data": {
            "task_id": task["id"],
            "agent_capabilities": cue_capabilities(),
            "attachment_read": (
                "Call get_attachment without length. Decode pages separately, verify returned_bytes "
                "and chunk_sha256, retry incomplete pages at the same offset. Follow next_offset "
                "until null and verify assembled size_bytes and sha256."
            ),
            "stage": stage,
            "workflow_type": task.get("workflow_type"),
            "permission_mode": task.get("permission_mode"),
            "attempt": attempt,
            "attempt_id": claim_id,
            "title": task.get("title") or "",
            "description": task.get("description") or "",
            "acceptance_criteria": task.get("acceptance_criteria") or "",
            "repo": task.get("repo"),
            "branch_name": handle.branch_name if handle else None,
            "workdir": str(handle.workdir) if (handle and handle.workdir) else None,
            "output_dir": str(handle.output_dir) if (handle and handle.output_dir) else None,
        },
    }
    graph = task.get("_graph_execution")
    if graph:
        # A graph Node's name need not exist in the frozen legacy task plan.
        # Use only the contract and identity carried by the fenced Node claim.
        stage_config = graph.get("legacy_stage_config") or {}
        payload["data"].update(
            role=stage_config.get("role"),
            stage_config=stage_config,
            node_id=graph["node_id"],
            attempt_id=graph["attempt_id"],
            attempt=graph["fence"],
            fence=graph["fence"],
            worker_id=graph["worker_id"],
            instructions=_GRAPH_INSTRUCTIONS + (f"\n\n{prompt}" if prompt else ""),
            upstream_artifacts=graph.get("upstream_artifacts", []),
            current_delivery=graph.get("current_delivery"),
        )
    elif task.get("plan"):
        policy = task_stage(task)
        payload["data"].update(
            role=policy.role,
            stage_config=policy.model_dump(),
            instructions="First call get_my_task; read stage_history and artifacts for upstream reports and evidence. Follow the stage contract and submit an explicit verdict when required.",
            upstream_artifacts={k: task.get("artifacts", {}).get(k) for k in ("branch_name", "commit_sha", "pr_url", "pushed")},
        )
    encoded = _encode_json(payload)
    if len(encoded) > max_bytes:
        encoded = _truncate_field_to_fit(payload, "description", max_bytes)
    if len(encoded) > max_bytes:
        encoded = _truncate_field_to_fit(payload, "acceptance_criteria", max_bytes)
    if graph and len(encoded) > max_bytes:
        encoded = _truncate_field_to_fit(
            payload, "instructions", max_bytes, suffix=_GRAPH_TRUNCATION_SUFFIX,
        )
    return payload, encoded


class CueInflightJournal:
    """Atomic local persistence of in-flight Cue dispatches for restart recovery."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).expanduser()

    def load(self) -> dict[str, dict[str, Any]]:
        if not self.path.exists():
            return {}
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            log.warning("failed to load cue inflight journal %s: %s", self.path, exc)
            return {}
        if not isinstance(raw, dict):
            return {}
        return {
            str(k): dict(v)
            for k, v in raw.items()
            if isinstance(k, str) and isinstance(v, dict)
        }

    def _save(self, entries: dict[str, dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}.{uuid4().hex}.tmp")
        data = json.dumps(entries, ensure_ascii=False, indent=2)
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, data.encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, self.path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def upsert(self, task_id: str, entry: dict[str, Any]) -> None:
        entries = self.load()
        entries[task_id] = dict(entry)
        self._save(entries)

    def remove(self, task_id: str) -> None:
        entries = self.load()
        if task_id in entries:
            entries.pop(task_id, None)
            self._save(entries)


class CueWebhookAdapter:
    """Trigger-and-Monitor executor adapter for Cue Webhook Triggers."""

    name = "cue"
    external_execution = True

    def __init__(
        self,
        *,
        hub: HubClient,
        worker_id: str,
        webhook_url: str,
        webhook_token: str | None = None,
        ca_bundle: str | None = None,
        verify_tls: bool = True,
        dispatch_timeout_sec: float = 15.0,
        dispatch_max_retries: int = 2,
        ack_timeout_sec: float = 300.0,
        idle_timeout_sec: float = 600.0,
        state_poll_interval_sec: float = 5.0,
        inflight_state_path: str = "~/.agent-todo/cue-inflight.json",
        http_client: httpx.AsyncClient | None = None,
        retry_base_delay_sec: float = 0.5,
        read_timeout_ack_window_sec: float = 15.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.hub = hub
        self.worker_id = worker_id
        self.webhook_url = validate_cue_webhook_url(webhook_url)
        cleaned_token = (webhook_token or "").strip()
        self._webhook_token = cleaned_token or None
        self.ca_bundle = ca_bundle
        self.verify_tls = verify_tls
        self.dispatch_timeout_sec = float(dispatch_timeout_sec)
        self.dispatch_max_retries = max(0, int(dispatch_max_retries))
        self.ack_timeout_sec = max(0.0, float(ack_timeout_sec))
        self.idle_timeout_sec = max(0.0, float(idle_timeout_sec))
        self.state_poll_interval_sec = max(0.01, float(state_poll_interval_sec))
        self.retry_base_delay_sec = max(0.0, float(retry_base_delay_sec))
        self.read_timeout_ack_window_sec = max(0.01, float(read_timeout_ack_window_sec))
        self._clock = clock or time.monotonic

        self.journal = CueInflightJournal(inflight_state_path)
        self._owns_client = http_client is None
        self._client: httpx.AsyncClient | None = http_client
        self._settled_events: dict[str, asyncio.Event] = {}
        self._settled_states: dict[str, dict[str, Any]] = {}

    def _secrets(self) -> tuple[str | None, ...]:
        return (self._webhook_token,)

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            verify: bool | ssl.SSLContext = self.verify_tls
            if self.ca_bundle:
                verify = ssl.create_default_context(cafile=self.ca_bundle)
            self._client = httpx.AsyncClient(
                verify=verify,
                timeout=httpx.Timeout(self.dispatch_timeout_sec),
                follow_redirects=False,
            )
        return self._client

    def notify_settled(
        self, task_id: str, state: dict[str, Any] | None = None
    ) -> None:
        """Wake the monitor loop immediately when Hub heartbeat marks a task settled."""
        if state is not None:
            self._settled_states[task_id] = dict(state)
        ev = self._settled_events.get(task_id)
        if ev is not None:
            ev.set()

    def clear_inflight(self, task_id: str) -> None:
        self.journal.remove(task_id)

    async def _dispatch_webhook(
        self, payload_bytes: bytes, dispatch_id: str
    ) -> tuple[str, int | None, str]:
        """POST CloudEvents payload to the configured Cue trigger.

        Returns ``(outcome, status_code, sanitized_detail)`` where outcome is
        one of ``"accepted"``, ``"read_timeout"``, ``"config_error"``, ``"failed"``.
        """
        client = self._get_client()
        headers = {
            "Content-Type": "application/json",
            "X-Idempotency-Key": dispatch_id,
        }
        if self._webhook_token:
            headers["Authorization"] = f"Bearer {self._webhook_token}"

        total_attempts = 1 + self.dispatch_max_retries
        last_error = "unknown webhook dispatch failure"
        last_status: int | None = None

        for attempt_idx in range(total_attempts):
            try:
                resp = await client.post(
                    self.webhook_url,
                    content=payload_bytes,
                    headers=headers,
                    timeout=self.dispatch_timeout_sec,
                )
            except httpx.ReadTimeout:
                # Request was sent; avoid blind duplicate re-POST and observe Hub.
                return (
                    "read_timeout",
                    None,
                    f"webhook read timeout after {self.dispatch_timeout_sec:g}s",
                )
            except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
                last_error = sanitize_text(
                    f"webhook transport error ({type(exc).__name__}): {exc}",
                    self._secrets(),
                )
                if attempt_idx + 1 < total_attempts:
                    delay = self.retry_base_delay_sec * (2**attempt_idx)
                    if delay > 0:
                        await asyncio.sleep(delay)
                    continue
                return ("failed", None, last_error)
            except httpx.HTTPError as exc:
                last_error = sanitize_text(
                    f"webhook HTTP error ({type(exc).__name__}): {exc}",
                    self._secrets(),
                )
                return ("failed", None, last_error)

            status = resp.status_code
            last_status = status
            if 200 <= status < 300:
                return ("accepted", status, f"HTTP {status}")

            snippet = sanitize_text((resp.text or "")[:200], self._secrets())
            if status in NON_RETRYABLE_STATUS_CODES or (
                400 <= status < 500 and status not in RETRYABLE_STATUS_CODES
            ):
                detail = (
                    f"cue webhook rejected request with HTTP {status} "
                    f"(check cue_webhook_url and cue_webhook_token)"
                )
                if snippet:
                    detail = f"{detail}: {snippet}"
                return ("config_error", status, detail)

            if status in RETRYABLE_STATUS_CODES:
                last_error = f"cue webhook returned retryable HTTP {status}"
                if snippet:
                    last_error = f"{last_error}: {snippet}"
                if attempt_idx + 1 < total_attempts:
                    delay = self.retry_base_delay_sec * (2**attempt_idx)
                    if delay > 0:
                        await asyncio.sleep(delay)
                    continue
                return ("failed", status, last_error)

            last_error = f"cue webhook returned HTTP {status}"
            if snippet:
                last_error = f"{last_error}: {snippet}"
            return ("failed", status, last_error)

        return ("failed", last_status, last_error)

    async def run(
        self,
        task: dict[str, Any],
        handle: WorktreeHandle | None,
        prompt: str,
        *,
        is_resume: bool,
        session_ref: dict[str, Any],
        on_progress: ProgressCallback | None = None,
    ) -> ExecutionResult:
        del is_resume
        task_id = task["id"]
        graph = task.get("_graph_execution")
        execution_id = f"graph:{graph['attempt_id']}" if graph else task_id
        stage = task.get("current_stage") or "execute"
        claim_id = (
            (task.get("_graph_execution") or {}).get("attempt_id")
            or session_ref.get("claim_id")
            or (task.get("session_refs") or {}).get(stage, {}).get("claim_id")
            or uuid4().hex
        )
        dispatch_id = build_dispatch_id(task_id, stage, claim_id)
        attempt = int(task.get("retry_count") or 0) + 1
        base_ref = {"executor": "cue", "dispatch_id": dispatch_id}

        _, payload_bytes = build_cloudevents_payload(
            task,
            stage=stage,
            claim_id=claim_id,
            dispatch_id=dispatch_id,
            handle=handle,
            prompt=prompt,
        )

        dispatched_at = _utc_now_iso_z()
        journal_entry = {
            "task_id": task_id,
            "stage": stage,
            "claim_id": claim_id,
            "dispatch_id": dispatch_id,
            "dispatched_at": dispatched_at,
            "attempt": attempt,
            "timeout_sec": int(task.get("timeout_sec") or 3600),
            "workflow_type": task.get("workflow_type"),
            "stage_executor": task.get("stage_executor") or "cue",
            "dispatched": False,
        }
        if graph:
            journal_entry["graph_execution"] = {
                key: graph[key] for key in ("node_id", "attempt_id", "fence", "worker_id")
            }
            journal_entry["require_verdict"] = graph.get("require_verdict", False)
            journal_entry["observed_head"] = graph.get("observed_head")
        self.journal.upsert(execution_id, journal_entry)

        outcome, status_code, detail = await self._dispatch_webhook(
            payload_bytes, dispatch_id
        )
        if outcome == "config_error":
            self.journal.remove(execution_id)
            log.error("cue dispatch config error for %s: %s", task_id, detail)
            return ExecutionResult(
                exit_code=2,
                summary=detail,
                session_ref=base_ref,
                allow_fallback_advance=False,
            )
        if outcome == "failed":
            self.journal.remove(execution_id)
            log.warning("cue dispatch failed for %s: %s", task_id, detail)
            return ExecutionResult(
                exit_code=1,
                summary=detail,
                session_ref=base_ref,
                allow_fallback_advance=False,
            )

        journal_entry["dispatched"] = True
        self.journal.upsert(execution_id, journal_entry)

        read_timeout_mode = outcome == "read_timeout"
        if read_timeout_mode:
            log.warning(
                "cue dispatch read timeout for %s (dispatch_id=%s); observing Hub before retrying",
                task_id,
                dispatch_id,
            )
            if on_progress:
                on_progress(
                    f"cue webhook read timeout; observing MCP activity ({dispatch_id})",
                    "dispatch",
                )
        else:
            log.info(
                "dispatched %s to cue webhook (HTTP %s, dispatch_id=%s)",
                task_id,
                status_code,
                dispatch_id,
            )
            if on_progress:
                on_progress(f"dispatched to cue ({dispatch_id})", "dispatch")

        return await self._monitor_until_settled(
            task_id=task_id,
            stage=stage,
            claim_id=claim_id,
            dispatch_id=dispatch_id,
            elapsed_before_start=0.0,
            read_timeout_mode=read_timeout_mode,
            graph=journal_entry.get("graph_execution"),
        )

    async def monitor_recovered(
        self,
        entry: dict[str, Any],
        *,
        on_progress: ProgressCallback | None = None,
    ) -> ExecutionResult:
        """Resume monitoring an already-dispatched task after worker restart."""
        task_id = entry["task_id"]
        stage = entry["stage"]
        claim_id = entry["claim_id"]
        dispatch_id = entry["dispatch_id"]
        dispatched_dt = _parse_iso_utc(entry.get("dispatched_at"))
        elapsed = 0.0
        if dispatched_dt is not None:
            elapsed = max(
                0.0, (datetime.now(timezone.utc) - dispatched_dt).total_seconds()
            )
        log.info(
            "resuming cue monitor for %s (dispatch_id=%s, elapsed=%.1fs)",
            task_id,
            dispatch_id,
            elapsed,
        )
        if on_progress:
            on_progress(f"resumed cue monitoring ({dispatch_id})", "dispatch")
        return await self._monitor_until_settled(
            task_id=task_id,
            stage=stage,
            claim_id=claim_id,
            dispatch_id=dispatch_id,
            elapsed_before_start=elapsed,
            read_timeout_mode=False,
            graph=entry.get("graph_execution"),
        )

    def _graph_result(
        self, state: dict[str, Any], graph: dict[str, Any], base_ref: dict[str, Any],
    ) -> ExecutionResult | None:
        """Interpret only the fenced attempt, never the root task's stage."""
        outcome = state.get("outcome")
        identity_matches = all(state.get(key) == graph[key] for key in (
            "node_id", "attempt_id", "fence", "worker_id",
        ))
        base_ref = {**base_ref, **graph, "settled_status": outcome}
        if not identity_matches or not state.get("is_current", True):
            return ExecutionResult(
                exit_code=1, summary="Cue graph attempt is no longer owned by this worker fence",
                session_ref=base_ref, allow_fallback_advance=False, skip_finalize=True,
            )
        if outcome != "running":
            return ExecutionResult(
                exit_code=0 if outcome in {"completed", "rejected", "blocked", "yielded"} else 1,
                summary=state.get("summary") or f"Cue graph attempt ended ({outcome})",
                verdict=state.get("verdict"), session_ref=base_ref,
                artifacts={"evidence_artifact_ids": state.get("evidence_artifact_ids", [])},
                allow_fallback_advance=False, skip_finalize=True,
                settled_remotely=outcome in {"completed", "rejected", "blocked", "failed", "yielded"},
            )
        deadline = _parse_iso_utc(state.get("lease_expires_at"))
        if (state.get("node_status") != "running"
                or state.get("task_status") in ABORTED_TASK_STATUSES
                or (deadline is not None and deadline <= datetime.now(timezone.utc))):
            return ExecutionResult(
                exit_code=1, summary="Cue graph attempt was aborted or lost its lease",
                session_ref=base_ref, allow_fallback_advance=False, skip_finalize=True,
            )
        pending = state.get("pending_result")
        if pending is not None:
            return ExecutionResult(
                exit_code=pending["exit_code"], summary=pending["summary"],
                verdict=pending.get("verdict"), session_ref=base_ref,
                artifacts={"evidence_artifact_ids": state.get("evidence_artifact_ids", [])},
                allow_fallback_advance=False,
            )
        return None

    async def _monitor_until_settled(
        self,
        *,
        task_id: str,
        stage: str,
        claim_id: str,
        dispatch_id: str,
        elapsed_before_start: float,
        read_timeout_mode: bool,
        graph: dict[str, Any] | None = None,
    ) -> ExecutionResult:
        base_ref = {"executor": "cue", "dispatch_id": dispatch_id}
        execution_id = f"graph:{graph['attempt_id']}" if graph else task_id
        settled_event = asyncio.Event()
        self._settled_events[execution_id] = settled_event

        started_mono = self._clock() - max(0.0, elapsed_before_start)
        last_activity_mono: float | None = None
        last_seen_agent_ts: str | None = None

        if graph:
            # Graph attempts are governed by the Hub's fenced lease and
            # activity watchdog. A local acknowledgement or idle deadline
            # could settle the attempt before the Hub records its checkpoint.
            effective_ack_timeout = 0.0
        elif read_timeout_mode:
            # Legacy dispatch keeps its short uncertainty window. Graph attempts
            # do not use this branch because their liveness policy is Hub-owned.
            effective_ack_timeout = (
                min(self.ack_timeout_sec, self.read_timeout_ack_window_sec)
                if self.ack_timeout_sec > 0
                else self.read_timeout_ack_window_sec
            )
        else:
            effective_ack_timeout = self.ack_timeout_sec

        try:
            while True:
                if graph:
                    # A heartbeat only wakes graph monitoring. Its root task
                    # state cannot prove this Node's verdict or ownership.
                    settled_event.clear()
                    self._settled_states.pop(execution_id, None)
                elif settled_event.is_set():
                    st = self._settled_states.pop(task_id, None) or {}
                    status_label = st.get("status", "settled")
                    self.journal.remove(task_id)
                    log.info(
                        "cue task %s settled via heartbeat notification (status=%s)",
                        task_id,
                        status_label,
                    )
                    return ExecutionResult(
                        exit_code=0,
                        session_ref={**base_ref, "settled_status": status_label},
                        allow_fallback_advance=False,
                        settled_remotely=True,
                    )

                state: dict[str, Any] | None = None
                try:
                    if graph:
                        state = await self.hub.get_requirement_graph_attempt_state(
                            task_id, graph["node_id"], worker_id=graph["worker_id"],
                            attempt_id=graph["attempt_id"], fence=graph["fence"],
                        )
                    else:
                        state = await self.hub.get_task_state(task_id)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    status_code = getattr(getattr(exc, "response", None), "status_code", None)
                    if graph and status_code in {400, 403, 404}:
                        self.journal.remove(execution_id)
                        return ExecutionResult(
                            exit_code=1, summary="Cue graph attempt identity is no longer readable",
                            session_ref=base_ref, allow_fallback_advance=False, skip_finalize=True,
                        )
                    log.warning(
                        "failed to poll state for cue task %s: %s",
                        task_id,
                        sanitize_text(str(exc), self._secrets()),
                    )

                now = self._clock()
                if state is not None and graph:
                    result = self._graph_result(state, graph, base_ref)
                    if result is not None:
                        # Pending Cue submissions stay recoverable until the
                        # worker has durably committed its result journal.
                        if result.skip_finalize:
                            self.journal.remove(execution_id)
                        return result
                    agent_ts = state.get("last_agent_activity_at")
                    if agent_ts and agent_ts != last_seen_agent_ts:
                        last_seen_agent_ts = agent_ts
                        last_activity_mono = now
                elif state is not None:
                    status = state.get("status")
                    cur_stage = state.get("current_stage")
                    owner = state.get("locked_by_worker_id")
                    cur_claim = state.get("claim_id")

                    if status in SETTLED_TASK_STATUSES or (
                        cur_stage != stage and status in {"queued", "running"}
                    ):
                        self.journal.remove(execution_id)
                        log.info(
                            "cue task %s settled remotely (status=%s, stage=%s)",
                            task_id,
                            status,
                            cur_stage,
                        )
                        return ExecutionResult(
                            exit_code=0,
                            session_ref={**base_ref, "settled_status": status},
                            allow_fallback_advance=False,
                            settled_remotely=True,
                        )

                    if (
                        status in ABORTED_TASK_STATUSES
                        or (status == "queued" and cur_stage == stage)
                        or (
                            status == "running"
                            and cur_stage == stage
                            and (
                                owner != self.worker_id
                                or (claim_id and cur_claim and cur_claim != claim_id)
                            )
                        )
                    ):
                        self.journal.remove(execution_id)
                        log.info(
                            "cue task %s no longer owned by %s (status=%s, owner=%s)",
                            task_id,
                            self.worker_id,
                            status,
                            owner,
                        )
                        return ExecutionResult(
                            exit_code=1,
                            summary=f"task no longer owned by worker (status={status})",
                            session_ref=base_ref,
                            allow_fallback_advance=False,
                            skip_finalize=True,
                        )

                    agent_ts = state.get("last_agent_activity_at") or state.get(
                        "agent_seen_at"
                    )
                    if agent_ts and agent_ts != last_seen_agent_ts:
                        last_seen_agent_ts = agent_ts
                        last_activity_mono = now

                if not graph and last_activity_mono is None and effective_ack_timeout > 0:
                    if now - started_mono >= effective_ack_timeout:
                        self.journal.remove(execution_id)
                        reason = (
                            f"cue did not acknowledge within ack_timeout "
                            f"({effective_ack_timeout:g}s)"
                        )
                        log.warning("cue task %s: %s", task_id, reason)
                        return ExecutionResult(
                            exit_code=124,
                            summary=reason,
                            session_ref=base_ref,
                            allow_fallback_advance=False,
                        )

                if not graph and last_activity_mono is not None and self.idle_timeout_sec > 0:
                    if now - last_activity_mono >= self.idle_timeout_sec:
                        self.journal.remove(execution_id)
                        reason = (
                            f"cue timed out without MCP activity for "
                            f"{self.idle_timeout_sec:g}s (idle_timeout)"
                        )
                        log.warning("cue task %s: %s", task_id, reason)
                        return ExecutionResult(
                            exit_code=124,
                            summary=reason,
                            session_ref=base_ref,
                            allow_fallback_advance=False,
                        )

                sleep_sec = self.state_poll_interval_sec
                if not graph and last_activity_mono is None and effective_ack_timeout > 0:
                    sleep_sec = min(
                        sleep_sec, max(0.01, effective_ack_timeout - (now - started_mono))
                    )
                elif not graph and last_activity_mono is not None and self.idle_timeout_sec > 0:
                    sleep_sec = min(
                        sleep_sec,
                        max(0.01, self.idle_timeout_sec - (now - last_activity_mono)),
                    )

                try:
                    await asyncio.wait_for(settled_event.wait(), timeout=sleep_sec)
                except asyncio.TimeoutError:
                    pass
        finally:
            self._settled_events.pop(execution_id, None)
            self._settled_states.pop(execution_id, None)

    async def close(self) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None
