"""AgentTodo worker daemon: heartbeats, claims tasks, runs adapters, finalizes."""

from __future__ import annotations

import argparse
import asyncio
import logging
import platform
import signal
from datetime import UTC, datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from shared.agent_plugin import VERSION as PLUGIN_VERSION
from shared.models import PushCheckpoint

from .adapters.antigravity import AntigravityAdapter, AntigravityCliAdapter
from .adapters.app_server import CodexAppServerAdapter, CodexPilot
from .adapters.base import ExecutorAdapter
from .adapters.codex import CodexAdapter
from .adapters.cue_webhook import (
    SETTLED_TASK_STATUSES,
    CueWebhookAdapter,
    _parse_iso_utc,
    sanitize_text,
)
from .config import WorkerConfig, load_worker_config
from .hub_client import HubClient
from .graph_attempt_journal import GraphAttemptJournal
from .lifecycle_cleanup import TerminalArtifactCleaner, disk_report
from .merger import MergeCoordinator
from .progress import ProgressReporter
from .prompt import build_graph_prompt, build_prompt
from .worktree import FinalizePushError, WorktreeError, WorktreeHandle, WorktreeManager

log = logging.getLogger("agent_todo.worker")
GRAPH_RESULT_RETRY_DELAYS = (1.0, 2.0, 4.0, 8.0)


def _graph_server_ops_allowed(claim: dict[str, Any], config: WorkerConfig) -> bool:
    """Bind host access to the Hub-authorized Node and this worker, never task routing."""
    node = claim["node"]
    if (
        claim["task_id"] != claim["task"]["id"]
        or node.get("task_id") != claim["task_id"]
        or node.get("node_id") != claim["node_id"]
        or node.get("permission_mode") != claim["permission_mode"]
        or claim["worker_id"] != config.worker_id
    ):
        raise PermissionError("graph claim does not match the task, Node or worker")

    required = node.get("required_capabilities")
    granted = claim.get("capabilities")  # Hub snapshot of agent and worker capabilities.
    return (
        node["permission_mode"] == "workspace-write"
        and isinstance(required, list) and "server-ops" in required
        and isinstance(granted, list) and "server-ops" in granted
        and "server-ops" in config.capabilities
    )


def _merge_artifacts(
    base: dict[str, Any], extra: dict[str, Any]
) -> dict[str, Any]:
    merged = {**base, **extra}
    if "output_files" in base or "output_files" in extra:
        seen: list[str] = []
        for src in (base.get("output_files"), extra.get("output_files")):
            if isinstance(src, list):
                for item in src:
                    if isinstance(item, str) and item and item not in seen:
                        seen.append(item)
        if seen:
            merged["output_files"] = seen
    return merged


def build_adapters(
    config: WorkerConfig, hub: HubClient | None = None
) -> dict[str, ExecutorAdapter]:
    adapters: dict[str, ExecutorAdapter] = {}
    caps = set(config.capabilities)
    if "codex" in caps:
        assert config.agent_mcp_token is not None
        cli = CodexAdapter(
            codex_bin=config.codex_bin,
            hub_url=config.hub_url,
            agent_mcp_token=config.agent_mcp_token,
            write_sandbox=config.codex_write_sandbox,
            env_passthrough=config.adapter_env_passthrough.get("codex", []),
        )
        adapters["codex"] = cli
        if config.codex_provider == "keyruo":
            assert config.keyruo_codex_home is not None
            adapters["codex"] = CodexPilot(
                CodexAppServerAdapter(cli, config.keyruo_codex_home), config.keyruo_task_ids,
            )
    if "antigravity" in caps:
        assert config.agent_mcp_token is not None
        if config.antigravity_mode == "cli":
            adapters["antigravity"] = AntigravityCliAdapter(
                agy_bin=config.antigravity_bin,
                hub_url=config.hub_url,
                agent_mcp_token=config.agent_mcp_token,
                default_model=config.antigravity_default_model,
                env_passthrough=config.adapter_env_passthrough.get("antigravity", []),
            )
        else:
            adapters["antigravity"] = AntigravityAdapter(
                hub_url=config.hub_url,
                agent_mcp_token=config.agent_mcp_token,
                default_model=config.antigravity_default_model,
                max_sessions=config.antigravity_max_sessions,
                idle_ttl_sec=float(config.antigravity_session_ttl_sec),
            )
    if "cue" in caps:
        assert config.cue_webhook_url is not None
        cue_hub = hub or HubClient(config.hub_url, config.worker_token)
        adapters["cue"] = CueWebhookAdapter(
            hub=cue_hub,
            worker_id=config.worker_id,
            webhook_url=config.cue_webhook_url,
            webhook_token=config.cue_webhook_token,
            ca_bundle=config.cue_webhook_ca_bundle,
            verify_tls=config.cue_webhook_verify_tls,
            dispatch_timeout_sec=config.cue_dispatch_timeout_sec,
            dispatch_max_retries=config.cue_dispatch_max_retries,
            ack_timeout_sec=config.cue_ack_timeout_sec,
            idle_timeout_sec=config.cue_idle_timeout_sec,
            state_poll_interval_sec=config.cue_state_poll_interval_sec,
            inflight_state_path=config.cue_inflight_state_path,
        )
    return adapters


class WorkerDaemon:
    def __init__(
        self,
        config: WorkerConfig,
        hub: HubClient,
        worktrees: WorktreeManager,
        adapters: dict[str, ExecutorAdapter],
    ) -> None:
        self.config = config
        self.hub = hub
        self.worktrees = worktrees
        self.merger = MergeCoordinator(worktrees.repos, config.worktree_root, hub, config.worker_id)
        self.cleaner = TerminalArtifactCleaner(config, hub)
        self.adapters = adapters
        self._running: dict[str, asyncio.Task[None]] = {}
        self._running_executors: dict[str, str] = {}
        self._graph_claims: dict[str, dict[str, Any]] = {}
        self.graph_journal = GraphAttemptJournal(config.scratch_root, config.worker_id)
        # Finalizing tasks remain in _running so their leases are renewed until
        # the Hub has acknowledged completion, and drain waits for that request.
        self._finalizing: set[str] = set()
        self._claim_lock = asyncio.Lock()
        self._remotely_aborted: set[str] = set()
        self._shutting_down = False
        self._drain_marker_mtime: float | None = None
        self._drain_started_at: str | None = None

    def _secrets(self) -> tuple[str | None, ...]:
        return (
            self.config.worker_token,
            self.config.agent_mcp_token,
            self.config.cue_webhook_token,
        )

    async def _report_graph_result_with_retry(
        self,
        task_id: str,
        node_id: str,
        *,
        attempt_id: str,
        fence: int,
        exit_code: int,
        summary: str,
        verdict: str | None,
        session_ref: dict[str, Any],
    ) -> bool:
        """Retry transient result failures while the graph claim remains renewable."""
        max_attempts = len(GRAPH_RESULT_RETRY_DELAYS) + 1
        for index in range(max_attempts):
            try:
                response = await self.hub.report_requirement_graph_node_result(
                    task_id, node_id,
                    worker_id=self.config.worker_id,
                    attempt_id=attempt_id,
                    fence=fence,
                    exit_code=exit_code,
                    summary=summary,
                    verdict=verdict,
                    session_ref=session_ref,
                )
            except Exception as exc:  # noqa: BLE001
                status_code = getattr(
                    getattr(exc, "response", None), "status_code", None,
                )
                retryable = status_code is None or status_code >= 500 or status_code in {408, 429}
                safe_error = sanitize_text(str(exc), self._secrets())
                if not retryable:
                    log.error(
                        "graph result rejected task=%s node=%s attempt=%s status=%s error=%s",
                        task_id, node_id, attempt_id, status_code, safe_error,
                    )
                    return False
                if index >= len(GRAPH_RESULT_RETRY_DELAYS):
                    log.error(
                        "graph result submission exhausted task=%s node=%s attempt=%s after %s attempts; journal retained: %s",
                        task_id, node_id, attempt_id, max_attempts, safe_error,
                    )
                    return False
                delay = GRAPH_RESULT_RETRY_DELAYS[index]
                log.warning(
                    "graph result submission retry task=%s node=%s attempt=%s retry=%s/%s delay=%.1fs error=%s",
                    task_id, node_id, attempt_id, index + 1, len(GRAPH_RESULT_RETRY_DELAYS),
                    delay, safe_error,
                )
                await asyncio.sleep(delay)
                continue

            if response.get("ok") is True:
                return True
            log.error(
                "Hub declined graph result task=%s node=%s attempt=%s reason=%s",
                task_id, node_id, attempt_id, response.get("reason") or "unspecified",
            )
            return False
        return False

    def _executor_name(self, executor_name: str) -> str:
        if executor_name == "auto" or not executor_name:
            for candidate in ("codex", "antigravity"):
                if candidate in self.adapters:
                    return candidate
        return executor_name

    def _pick_adapter(self, executor_name: str) -> ExecutorAdapter:
        executor_name = self._executor_name(executor_name)
        if executor_name in self.adapters:
            return self.adapters[executor_name]
        raise RuntimeError(
            f"no adapter configured for executor {executor_name!r} "
            f"(available: {sorted(self.adapters)})"
        )

    def running_by_executor(self) -> dict[str, int]:
        counts = dict.fromkeys(self.adapters, 0)
        for tid in set(self._running) | set(self._graph_claims):
            executor = self._running_executors.get(tid)
            if executor is None:
                continue
            counts[executor] = counts.get(executor, 0) + 1
        return counts

    def _read_drain_marker(self) -> str | None:
        marker_path = self.config.drain_marker_path
        if marker_path is None:
            self._drain_marker_mtime = None
            self._drain_started_at = None
            return None
        try:
            marker_stat = Path(marker_path).stat()
        except FileNotFoundError:
            self._drain_marker_mtime = None
            self._drain_started_at = None
            return None
        except OSError:
            log.exception("could not inspect worker drain marker %s", marker_path)
            # Fail closed: do not take new work while the drain instruction is
            # inaccessible, and keep the original deadline if one was observed.
            if self._drain_started_at is None:
                self._drain_started_at = datetime.now(UTC).isoformat()
            return self._drain_started_at

        if marker_stat.st_mtime != self._drain_marker_mtime:
            self._drain_marker_mtime = marker_stat.st_mtime
            self._drain_started_at = datetime.fromtimestamp(marker_stat.st_mtime, UTC).isoformat()
        return self._drain_started_at

    def _drain_timed_out(self, started_at: str | None) -> bool:
        if started_at is None:
            return False
        try:
            started = datetime.fromisoformat(started_at)
        except ValueError:
            return False
        if started.tzinfo is None:
            started = started.replace(tzinfo=UTC)
        elapsed = (datetime.now(UTC) - started).total_seconds()
        return elapsed >= self.config.drain_timeout_sec

    def available_executors(self) -> list[str]:
        if len(set(self._running) | set(self._graph_claims)) >= self.config.concurrency_limit:
            return []
        counts = self.running_by_executor()
        limits = self.config.executor_concurrency
        return [
            executor
            for executor in self.adapters
            if executor not in limits or counts[executor] < limits[executor]
        ]

    async def heartbeat_once(self) -> None:
        drain_started_at = self._read_drain_marker()
        running_task_ids = list(self._running)
        hb = await self.hub.heartbeat(
            worker_id=self.config.worker_id,
            name=self.config.name,
            capabilities=self.config.capabilities,
            max_concurrency=self.config.concurrency_limit,
            running_task_ids=[tid for tid in running_task_ids if tid not in self._graph_claims],
            executor_concurrency=self.config.executor_concurrency,
            running_by_executor=self.running_by_executor(),
            metadata={
                "platform": platform.system().lower(), "disk": disk_report(self.config),
                "plugin_version": PLUGIN_VERSION,
            },
            draining=drain_started_at is not None,
            drain_started_at=drain_started_at,
            drain_timed_out=bool(running_task_ids)
            and self._drain_timed_out(drain_started_at),
            drain_timeout_sec=self.config.drain_timeout_sec,
        )
        for tid in hb.settled_task_ids:
            state = hb.task_states.get(tid)
            for adapter in self.adapters.values():
                notify = getattr(adapter, "notify_settled", None)
                if callable(notify):
                    notify(tid, state)
        for tid in hb.abort_task_ids:
            t = self._running.get(tid)
            if t is not None and not t.done() and tid not in self._finalizing:
                log.warning("aborting task %s per hub instruction", tid)
                self._remotely_aborted.add(tid)
                t.cancel()
        for execution_id, claim in list(self._graph_claims.items()):
            if claim.get("result_committed"):
                continue
            try:
                lease = await self.hub.heartbeat_requirement_graph_node(
                    claim["task_id"], claim["node_id"],
                    worker_id=self.config.worker_id,
                    attempt_id=claim["attempt_id"], fence=claim["fence"],
                )
            except Exception as exc:  # noqa: BLE001
                status_code = getattr(getattr(exc, "response", None), "status_code", None)
                if status_code in {400, 404}:
                    log.warning("graph attempt %s lost its Hub lease: %s", claim["attempt_id"], exc)
                    lease = {"ok": False, "reason": "stale_attempt"}
                else:
                    log.warning("could not renew graph attempt %s: %s", claim["attempt_id"], exc)
                    continue
            if not lease.get("ok"):
                task = self._running.get(execution_id)
                if task is not None and not task.done():
                    # A result commit can finish while a lease renewal request is
                    # in flight. The Hub then correctly rejects that renewal,
                    # but cancelling here would interrupt the worker's result
                    # acknowledgement/finalize path after the attempt settled.
                    if execution_id in self._finalizing:
                        log.info(
                            "graph attempt lease ended while finalizing task=%s node=%s attempt=%s",
                            claim["task_id"], claim["node_id"], claim["attempt_id"],
                        )
                        continue
                    adapter = self.adapters.get(self._executor_name(claim.get("executor") or "auto"))
                    if getattr(adapter, "external_execution", False):
                        # Cue may have submitted or been revoked between polls.
                        # Let its fenced monitor read the durable outcome rather
                        # than cancelling before it can observe the verdict.
                        adapter.notify_settled(execution_id)
                        continue
                    self._remotely_aborted.add(execution_id)
                    task.cancel()

    def _resume_external_graph_monitor(self, adapter: Any, entry: dict[str, Any]) -> bool:
        graph = entry["graph_execution"]
        attempt_id = graph["attempt_id"]
        execution_id = f"graph:{attempt_id}"
        if graph["worker_id"] != self.config.worker_id or execution_id in self._running:
            return False
        claim = {
            **graph, "task_id": entry["task_id"], "execution_id": execution_id,
            "executor": adapter.name,
            "node": {"require_verdict": entry.get("require_verdict", False)},
        }
        self._graph_claims[execution_id] = claim
        self._running_executors[execution_id] = adapter.name
        task = {"id": entry["task_id"], "timeout_sec": entry.get("timeout_sec"),
                "_graph_execution": graph}
        self._running[execution_id] = asyncio.create_task(
            self._execute_graph_node(claim, task, recovered_entry=entry),
            name=f"graph-attempt-{attempt_id}",
        )
        return True

    async def recover_graph_attempts(self) -> list[str]:
        """Reconcile locally journaled graph attempts before accepting new work."""
        try:
            entries = self.graph_journal.load()
        except (OSError, ValueError) as exc:
            log.error("could not read graph attempt journal: %s", exc)
            return []
        recovered: list[str] = []
        active_attempt_ids = {
            str(claim.get("attempt_id"))
            for execution_id, claim in self._graph_claims.items()
            if (running := self._running.get(execution_id)) is not None and not running.done()
        }
        for attempt_id, entry in entries.items():
            if attempt_id in active_attempt_ids:
                continue
            required = ("task_id", "node_id", "fence")
            if any(key not in entry for key in required):
                log.error("ignoring incomplete graph journal entry %s", attempt_id)
                continue
            args = {
                "worker_id": self.config.worker_id,
                "attempt_id": attempt_id,
                "fence": int(entry["fence"]),
            }
            task_id, node_id = str(entry["task_id"]), str(entry["node_id"])
            adapter = self.adapters.get(self._executor_name(str(entry.get("executor") or "auto")))
            cue_entry = None
            if getattr(adapter, "external_execution", False) and hasattr(adapter, "journal"):
                cue_entries = adapter.journal.load()
                cue_entry = cue_entries.get(f"graph:{attempt_id}")
                if cue_entry is None:
                    # Before graph-aware Cue journaling, graph attempts were
                    # keyed by root task id. Rehydrate node identity from the
                    # worker journal and keep the same fenced monitor.
                    legacy_entry = cue_entries.get(task_id)
                    if legacy_entry and legacy_entry.get("claim_id") == attempt_id:
                        cue_entry = dict(legacy_entry)
                        cue_entry["graph_execution"] = {
                            "node_id": node_id,
                            "attempt_id": attempt_id,
                            "fence": args["fence"],
                            "worker_id": self.config.worker_id,
                        }
                        cue_entry["_legacy_graph_journal"] = True
                        adapter.journal.upsert(f"graph:{attempt_id}", cue_entry)
                        adapter.journal.remove(task_id)
                identity = (cue_entry or {}).get("graph_execution") or {}
                if (identity.get("attempt_id") != attempt_id or identity.get("node_id") != node_id
                        or identity.get("fence") != args["fence"]
                        or identity.get("worker_id") != self.config.worker_id
                        or (cue_entry or {}).get("task_id") != task_id):
                    cue_entry = None
            try:
                state = await self.hub.get_requirement_graph_attempt_state(
                    task_id, node_id, **args,
                )
            except Exception as exc:  # noqa: BLE001
                status_code = getattr(getattr(exc, "response", None), "status_code", None)
                if status_code == 404:
                    self.graph_journal.remove(attempt_id)
                    execution_id = f"graph:{attempt_id}"
                    self._graph_claims.pop(execution_id, None)
                    self._running_executors.pop(execution_id, None)
                    recovered.append(attempt_id)
                else:
                    log.warning(
                        "could not reconcile graph attempt task=%s node=%s attempt=%s: %s",
                        task_id, node_id, attempt_id,
                        sanitize_text(str(exc), self._secrets()),
                    )
                continue

            if cue_entry is not None and cue_entry.get("graph_execution"):
                if cue_entry.pop("_legacy_graph_journal", False):
                    cue_entry["require_verdict"] = bool(state.get("require_verdict", False))
                else:
                    cue_entry.setdefault("require_verdict", bool(state.get("require_verdict", False)))
            if cue_entry is not None and "exit_code" not in entry:
                if self._resume_external_graph_monitor(adapter, cue_entry):
                    recovered.append(attempt_id)
                continue

            if state.get("outcome") == "running":
                # Preserve a journaled result and keep renewing while submission
                # retries run. A journal without a completed result represents an
                # interrupted adapter session, which is safely failed for retry.
                execution_id = f"graph:{attempt_id}"
                self._graph_claims.setdefault(execution_id, {
                    "task_id": task_id,
                    "node_id": node_id,
                    "attempt_id": attempt_id,
                    "fence": args["fence"],
                })
                self._running_executors.setdefault(
                    execution_id, self._executor_name(str(entry.get("executor") or "auto")),
                )
                try:
                    await self.heartbeat_once()
                except Exception as exc:  # noqa: BLE001
                    log.warning(
                        "could not renew recovered graph attempt task=%s node=%s attempt=%s: %s",
                        task_id, node_id, attempt_id,
                        sanitize_text(str(exc), self._secrets()),
                    )

                has_saved_result = "exit_code" in entry
                result_exit_code = int(entry.get("exit_code", 1))
                result_summary = str(entry.get("summary") or "")
                if not has_saved_result:
                    result_summary = (
                        "A previous graph attempt could not be reconciled. "
                        "It was safely abandoned for retry."
                    )
                reported = await self._report_graph_result_with_retry(
                    task_id, node_id,
                    attempt_id=attempt_id,
                    fence=args["fence"],
                    exit_code=result_exit_code,
                    summary=result_summary,
                    verdict=(
                        entry.get("verdict")
                        if result_exit_code == 0 or entry.get("verdict") == "blocked"
                        else None
                    ),
                    session_ref=entry.get("session_ref") or {},
                )
                if reported:
                    self._graph_claims[execution_id]["result_committed"] = True
                if not reported:
                    log.error(
                        "recovered graph result remains pending task=%s node=%s attempt=%s; journal retained",
                        task_id, node_id, attempt_id,
                    )
                    try:
                        state = await self.hub.get_requirement_graph_attempt_state(
                            task_id, node_id, **args,
                        )
                    except Exception as exc:  # noqa: BLE001
                        log.warning(
                            "could not inspect pending graph result task=%s node=%s attempt=%s: %s",
                            task_id, node_id, attempt_id,
                            sanitize_text(str(exc), self._secrets()),
                        )
                        continue
                    if state.get("outcome") == "running":
                        continue

            try:
                finalized = await self.hub.finalize_requirement_graph_node(
                    task_id, node_id, **args,
                )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "could not confirm recovered graph attempt task=%s node=%s attempt=%s: %s",
                    task_id, node_id, attempt_id,
                    sanitize_text(str(exc), self._secrets()),
                )
                try:
                    state = await self.hub.get_requirement_graph_attempt_state(
                        task_id, node_id, **args,
                    )
                except Exception:  # noqa: BLE001
                    continue
                if state.get("outcome") == "running":
                    continue
            else:
                if not finalized.get("ok") and finalized.get("reason") != "stale_attempt":
                    continue
            self.graph_journal.remove(attempt_id)
            if getattr(adapter, "external_execution", False):
                adapter.clear_inflight(f"graph:{attempt_id}")
            execution_id = f"graph:{attempt_id}"
            self._graph_claims.pop(execution_id, None)
            self._running_executors.pop(execution_id, None)
            recovered.append(attempt_id)
        return recovered

    async def recover_inflight_tasks(self) -> list[str]:
        """Re-attach monitors for persisted external tasks still owned by this worker."""
        recovered: list[str] = []
        for executor, adapter in self.adapters.items():
            journal = getattr(adapter, "journal", None)
            monitor_fn = getattr(adapter, "monitor_recovered", None)
            if journal is None or not callable(monitor_fn):
                continue
            entries = journal.load()
            for tid, entry in entries.items():
                if entry.get("graph_execution"):
                    graph = entry["graph_execution"]
                    saved = self.graph_journal.load().get(graph["attempt_id"], {})
                    # A saved worker result has priority over monitor recovery.
                    if "exit_code" not in saved and self._resume_external_graph_monitor(adapter, entry):
                        recovered.append(tid)
                    continue
                if tid in self._running:
                    continue
                stage = entry.get("stage") or "execute"
                claim_id = entry.get("claim_id")
                dispatch_id = entry.get("dispatch_id")
                try:
                    state = await self.hub.get_task_state(tid)
                except Exception as exc:  # noqa: BLE001
                    resp = getattr(exc, "response", None)
                    status_code = getattr(resp, "status_code", None)
                    if status_code in {400, 404}:
                        journal.remove(tid)
                    else:
                        log.warning(
                            "could not verify inflight task %s during startup: %s",
                            tid,
                            sanitize_text(str(exc), self._secrets()),
                        )
                    continue

                status = state.get("status")
                cur_stage = state.get("current_stage")
                owner = state.get("locked_by_worker_id")
                cur_claim = state.get("claim_id")

                if (
                    status == "running"
                    and owner == self.config.worker_id
                    and cur_stage == stage
                    and (not claim_id or cur_claim == claim_id)
                ):
                    self._running_executors[tid] = executor
                    self._running[tid] = asyncio.create_task(
                        self._execute_recovered_task(adapter, entry),
                        name=f"task-{tid}",
                    )
                    recovered.append(tid)
                elif status in SETTLED_TASK_STATUSES or (
                    cur_stage != stage and status in {"queued", "running"}
                ):
                    try:
                        await self.hub.finalize(
                            tid,
                            worker_id=self.config.worker_id,
                            exit_code=0,
                            stage=stage,
                            stage_attempt_id=claim_id,
                            session_ref={
                                "executor": getattr(adapter, "name", "cue"),
                                "dispatch_id": dispatch_id,
                                "settled_status": status,
                            },
                            allow_fallback_advance=False,
                        )
                    except Exception:  # noqa: BLE001
                        log.exception("post-restart finalize failed for %s", tid)
                    journal.remove(tid)
                else:
                    journal.remove(tid)
        return recovered

    async def poll_once(self) -> bool:
        # Reserve the local slot before another poll can issue a claim.  Counts
        # include claimed tasks even before their adapter coroutine starts.
        async with self._claim_lock:
            await self.recover_graph_attempts()
            # Draining stops new claims, but pending graph results must keep
            # replaying so their journals and leases can settle before exit.
            if self._read_drain_marker() is not None:
                return False
            available = self.available_executors()
            if not available:
                return False
            graph_claim = await self.hub.claim_requirement_graph_node(
                self.config.worker_id, available_executors=available,
            )
            if graph_claim is not None:
                task = dict(graph_claim["task"])
                node = graph_claim["node"]
                attempt_id = graph_claim["attempt_id"]
                execution_id = f"graph:{attempt_id}"
                stage_config = node.get("legacy_stage_config") or {}
                task.update({
                    "current_stage": stage_config.get("name") or node.get("node_key"),
                    "stage_executor": graph_claim["executor"],
                    "permission_mode": graph_claim["permission_mode"],
                    "_graph_execution": {
                        "workspace_policy": node.get("workspace_policy", "auto"),
                        "code_input": node.get("code_input", "auto"),
                        "code_output": node.get("code_output", "auto"),
                        "node_id": graph_claim["node_id"],
                        "attempt_id": attempt_id,
                        "fence": graph_claim["fence"],
                        "worker_id": graph_claim["worker_id"],
                        "legacy_stage_config": stage_config,
                        "require_verdict": node.get("require_verdict", False),
                        "upstream_artifacts": graph_claim.get("upstream_artifacts", []),
                        "current_delivery": graph_claim.get("current_delivery"),
                        "upstream_approval_conditions": graph_claim.get(
                            "upstream_approval_conditions", [],
                        ),
                        "child_requirement": graph_claim.get("child_requirement"),
                    },
                })
                for field in ("model", "effort", "timeout_sec", "max_turns"):
                    if stage_config.get(field) is not None:
                        task[field] = stage_config[field]
                graph_claim["execution_id"] = execution_id
                self._graph_claims[execution_id] = graph_claim
                self._running_executors[execution_id] = self._executor_name(
                    graph_claim["executor"],
                )
                try:
                    self.graph_journal.put(attempt_id, {
                        "task_id": graph_claim["task_id"],
                        "node_id": graph_claim["node_id"],
                        "fence": graph_claim["fence"],
                        "executor": graph_claim["executor"],
                        "session_ref": {},
                        "attempt_id": attempt_id,
                        "worker_id": self.config.worker_id,
                        "graph_execution": {
                            "node_id": graph_claim["node_id"],
                            "attempt_id": attempt_id,
                            "fence": graph_claim["fence"],
                            "worker_id": self.config.worker_id,
                        },
                        "require_verdict": bool(node.get("require_verdict")),
                    })
                except OSError as exc:
                    self._graph_claims.pop(execution_id, None)
                    self._running_executors.pop(execution_id, None)
                    await self.hub.report_requirement_graph_node_result(
                        graph_claim["task_id"], graph_claim["node_id"],
                        worker_id=self.config.worker_id,
                        attempt_id=attempt_id, fence=graph_claim["fence"],
                        exit_code=1, summary=f"Could not persist local attempt journal: {exc}",
                    )
                    await self.hub.finalize_requirement_graph_node(
                        graph_claim["task_id"], graph_claim["node_id"],
                        worker_id=self.config.worker_id,
                        attempt_id=attempt_id, fence=graph_claim["fence"],
                    )
                    return True
                log.info(
                    "claimed graph Node %s for task %s (attempt=%s, executor=%s)",
                    graph_claim["node_id"], graph_claim["task_id"],
                    attempt_id, graph_claim["executor"],
                )
                self._running[execution_id] = asyncio.create_task(
                    self._execute_graph_node(graph_claim, task),
                    name=f"graph-attempt-{attempt_id}",
                )
                return True
            task = await self.hub.claim(
                self.config.worker_id, self.config.capabilities,
                available_executors=available,
            )
            if task is None:
                return False
            tid = task["id"]
            executor = self._executor_name(task.get("stage_executor") or "auto")
            log.info(
                "claimed %s (stage=%s, executor=%s)",
                tid, task.get("current_stage"), executor,
            )
            self._running_executors[tid] = executor
            self._running[tid] = asyncio.create_task(
                self._execute_task(task), name=f"task-{tid}"
            )
            return True

    async def _finish_drain_if_idle(self, stop_event: asyncio.Event) -> bool:
        """Exit cleanly once all sessions and their Hub finalizers have settled."""
        async with self._claim_lock:
            marker_started_at = self._read_drain_marker()
            if marker_started_at is None or self._running or self._graph_claims or self._finalizing:
                return False

            # Publish draining even when the marker was created while idle and
            # the daemon is about to exit before its regular heartbeat tick.
            await self.heartbeat_once()
            if (
                self._read_drain_marker() is None
                or self._running
                or self._graph_claims
                or self._finalizing
            ):
                return False

            marker_path = Path(self.config.drain_marker_path)  # type: ignore[arg-type]
            try:
                marker_path.unlink()
            except FileNotFoundError:
                return False
            except OSError:
                log.exception("could not clear worker drain marker %s", marker_path)
                return False

            self._read_drain_marker()  # Clear the cached deadline before shutdown.
            log.info("worker drained with no active tasks; requesting supervisor restart")
            stop_event.set()
            return True

    async def _run_graph_adapter(
        self, claim: dict[str, Any], task: dict[str, Any],
        adapter: ExecutorAdapter, session_ref: dict[str, Any],
    ) -> tuple[ExecutionResult, WorktreeHandle, str | None]:
        task["_graph_execution"]["server_ops"] = _graph_server_ops_allowed(claim, self.config)
        upstream = claim.get("upstream_artifacts")
        current_delivery = claim.get("current_delivery")
        node = claim["node"]
        observed_head = None
        expected_sources = [
            {key: delivery.get(key) for key in ("node_id", "attempt_id", "fence")}
            for delivery in upstream or []
        ]
        requires_delivery = node.get("code_input") == "inherit" or isinstance(
            node.get("code_input"), dict,
        )
        try:
            if (node.get("depends_on") and task.get("repo")
                    and (upstream is None or "current_delivery" not in claim
                         or not claim.get("input_digest"))):
                raise WorktreeError("Hub did not provide a frozen graph input contract")
            if requires_delivery and not upstream:
                raise WorktreeError("Hub is missing frozen upstream delivery required by the Node")
            if upstream and (
                not isinstance(current_delivery, dict)
                or current_delivery.get("repo") != task.get("repo")
                or current_delivery.get("commit_sha") != upstream[0].get("commit_sha")
                or current_delivery.get("source_attempts") != expected_sources
            ):
                raise WorktreeError("Hub current delivery does not match its upstream artifacts")
            if not upstream and current_delivery is not None:
                raise WorktreeError("Hub provided a current delivery without upstream artifacts")
            handle = await self.worktrees.prepare(task)
            if upstream and node.get("workspace_policy") != "none":
                observed_head = await self.worktrees.verify_code_input_head(
                    handle, current_delivery["commit_sha"],
                )
            if node.get("code_output") == "none" and handle.is_git:
                handle.non_code_input_head = await self.worktrees.verify_code_input_head(handle, observed_head)
        except WorktreeError:
            session_ref["code_input_error"] = True
            raise
        task["_graph_execution"]["observed_head"] = observed_head
        self.graph_journal.put(claim["attempt_id"], {
            "task_id": claim["task_id"], "node_id": claim["node_id"],
            "fence": claim["fence"], "executor": claim["executor"],
            "session_ref": session_ref, "workdir": str(handle.workdir),
            "output_dir": str(handle.output_dir) if handle.output_dir else None,
            "attempt_id": claim["attempt_id"], "worker_id": claim["worker_id"],
            "graph_execution": {
                "node_id": claim["node_id"], "attempt_id": claim["attempt_id"],
                "fence": claim["fence"], "worker_id": claim["worker_id"],
            },
            "require_verdict": bool(node.get("require_verdict")),
        })
        prompt = build_graph_prompt(
            task, node, handle, attempt_id=claim["attempt_id"], fence=claim["fence"],
            worker_id=claim["worker_id"],
        )
        # Graph Nodes remain live while their worker lease is renewed. A wall-clock
        # timeout would discard a healthy long-running session, so the Hub's
        # no-progress watchdog owns reminders and checkpointed human holds.
        result = await adapter.run(
            task, handle, prompt, is_resume=False, session_ref={}, on_progress=None,
        )
        return result, handle, observed_head

    async def _execute_graph_node(
        self, claim: dict[str, Any], task: dict[str, Any],
        *, recovered_entry: dict[str, Any] | None = None,
    ) -> None:
        execution_id = claim["execution_id"]
        attempt_id = claim["attempt_id"]
        task_id = claim["task_id"]
        node_id = claim["node_id"]
        fence = claim["fence"]
        node = claim["node"]
        exit_code = 1
        summary = ""
        verdict: str | None = None
        session_ref: dict[str, Any] = {}
        handle: WorktreeHandle | None = None
        adapter: ExecutorAdapter | None = None
        skip_result = False
        result_pending = False
        preserve_inflight = False

        try:
            adapter = self._pick_adapter(claim["executor"])
            if recovered_entry is not None:
                observed_head = recovered_entry.get("observed_head")
                result = await adapter.monitor_recovered(recovered_entry)
            else:
                result, handle, observed_head = await self._run_graph_adapter(claim, task, adapter, session_ref)
            exit_code = result.exit_code
            summary = result.summary
            session_ref = dict(result.session_ref)
            # Only the worker can attest a checkout or a published delivery.
            for key in ("published_branch", "commit_sha", "observed_head", "code_input_error",
                        "no_code_changes_verified"):
                session_ref.pop(key, None)
            if observed_head:
                session_ref["observed_head"] = observed_head
            verdict = result.verdict if (node.get("require_verdict") or result.verdict == "blocked") else None
            external = getattr(adapter, "external_execution", False)
            if external and result.skip_finalize:
                skip_result = True
            if (
                exit_code == 0
                and not skip_result
                and node.get("require_verdict")
                and verdict not in {"approved", "changes_requested", "blocked"}
            ):
                exit_code = 1
                summary = (
                    f"{summary}\nNode requires an explicit approved or changes_requested verdict."
                    if summary else
                    "Node requires an explicit approved or changes_requested verdict."
                )
            if result.skip_finalize and not external:
                exit_code = 1
                summary = summary or "Graph Nodes must finalize through the worker attempt fence."
            if exit_code == 0 and handle is not None and not getattr(adapter, "external_execution", False):
                try:
                    lease = await self.hub.heartbeat_requirement_graph_node(
                        task_id, node_id, worker_id=self.config.worker_id,
                        attempt_id=attempt_id, fence=fence,
                    )
                except httpx.HTTPStatusError as exc:
                    # expand_plan and parent rework settle the attempt in MCP.
                    # Never publish or journal a second result for a yielded fence.
                    if exc.response.status_code != 400 or (
                        exc.response.json().get("error", {}).get("code") != "stale_attempt"
                    ):
                        raise
                    lease = {"ok": False}
                if not lease.get("ok"):
                    skip_result = True
                    self._remotely_aborted.add(execution_id)
                else:
                    published = await self.worktrees.publish(handle, task, require_remote=True)
                    if published.get("no_code_changes_verified") is True:
                        session_ref["no_code_changes_verified"] = True
                    if published.get("commit_sha"):
                        session_ref["published_branch"] = published.get("branch_name")
                        session_ref["commit_sha"] = published["commit_sha"]
                        session_ref["changed_files"] = published.get("changed_files", [])
        except FinalizePushError as exc:
            exit_code = 1
            summary = str(exc)
            log.warning("graph attempt %s could not publish: %s", attempt_id, summary)
        except WorktreeError as exc:
            exit_code = 1
            session_ref["code_input_error"] = True
            summary = f"graph Node checkout contract failed: {exc}"
            log.warning("graph attempt %s cannot use its checkout: %s", attempt_id, summary)
        except asyncio.TimeoutError:
            exit_code = 124
            summary = "graph adapter operation timed out"
            log.warning("graph attempt %s timed out", attempt_id)
        except asyncio.CancelledError:
            if execution_id in self._remotely_aborted:
                skip_result = True
            elif self._shutting_down and getattr(adapter, "external_execution", False):
                skip_result = True
                preserve_inflight = True
            else:
                exit_code = 1
                summary = "worker stopped before the graph Node completed"
            # Finalize the interrupted attempt when the Hub lease is still live.
        except Exception as exc:  # noqa: BLE001
            exit_code = 1
            summary = f"graph Node execution error: {sanitize_text(str(exc), self._secrets())}"
            log.exception("graph attempt %s failed", attempt_id)
        finally:
            if execution_id in self._remotely_aborted:
                skip_result = True
                self._remotely_aborted.discard(execution_id)
            if not skip_result:
                try:
                    journal_entry = {
                        "task_id": task_id,
                        "node_id": node_id,
                        "fence": fence,
                        "executor": claim["executor"],
                        "session_ref": session_ref,
                        "attempt_id": attempt_id,
                        "worker_id": self.config.worker_id,
                        "graph_execution": {
                            "node_id": node_id, "attempt_id": attempt_id,
                            "fence": fence, "worker_id": self.config.worker_id,
                        },
                        "require_verdict": bool(node.get("require_verdict")),
                        "exit_code": exit_code,
                        "summary": summary,
                        "verdict": verdict if exit_code == 0 or verdict == "blocked" else None,
                    }
                    self.graph_journal.put(attempt_id, journal_entry)
                except OSError:
                    log.exception("could not update graph attempt journal for %s", attempt_id)
                self._finalizing.add(execution_id)
                try:
                    reported = await self._report_graph_result_with_retry(
                        task_id, node_id,
                        attempt_id=attempt_id,
                        fence=fence,
                        exit_code=exit_code,
                        summary=summary,
                        verdict=verdict if exit_code == 0 or verdict == "blocked" else None,
                        session_ref=session_ref,
                    )
                    if reported:
                        self._graph_claims[execution_id]["result_committed"] = True
                        try:
                            finalized = await self.hub.finalize_requirement_graph_node(
                                task_id, node_id, worker_id=self.config.worker_id,
                                attempt_id=attempt_id, fence=fence,
                            )
                            if finalized.get("ok") or finalized.get("reason") == "stale_attempt":
                                try:
                                    self.graph_journal.remove(attempt_id)
                                except OSError:
                                    log.exception("could not remove graph journal entry %s", attempt_id)
                        except Exception as exc:  # noqa: BLE001
                            log.warning(
                                "graph finalize confirmation failed for task=%s node=%s attempt=%s: %s",
                                task_id, node_id, attempt_id,
                                sanitize_text(str(exc), self._secrets()),
                            )
                            try:
                                state = await self.hub.get_requirement_graph_attempt_state(
                                    task_id, node_id, worker_id=self.config.worker_id,
                                    attempt_id=attempt_id, fence=fence,
                                )
                            except Exception as state_exc:  # noqa: BLE001
                                status_code = getattr(
                                    getattr(state_exc, "response", None), "status_code", None,
                                )
                                if status_code == 404:
                                    try:
                                        self.graph_journal.remove(attempt_id)
                                    except OSError:
                                        log.exception(
                                            "could not remove missing graph journal entry %s", attempt_id,
                                        )
                                else:
                                    log.warning(
                                        "could not inspect graph attempt task=%s node=%s attempt=%s after finalize error: %s",
                                        task_id, node_id, attempt_id,
                                        sanitize_text(str(state_exc), self._secrets()),
                                    )
                            else:
                                if state.get("outcome") != "running":
                                    try:
                                        self.graph_journal.remove(attempt_id)
                                    except OSError:
                                        log.exception(
                                            "could not remove settled graph journal entry %s", attempt_id,
                                        )
                    else:
                        result_pending = True
                        log.error(
                            "graph result remains uncommitted task=%s node=%s attempt=%s; attempt journal retained",
                            task_id, node_id, attempt_id,
                        )
                finally:
                    self._finalizing.discard(execution_id)
            else:
                if not preserve_inflight:
                    try:
                        self.graph_journal.remove(attempt_id)
                    except OSError:
                        log.exception("could not remove stale graph journal entry %s", attempt_id)
            if (not preserve_inflight and not result_pending
                    and getattr(adapter, "external_execution", False)):
                adapter.clear_inflight(execution_id)
            self._running.pop(execution_id, None)
            self._running_executors.pop(execution_id, None)
            if not result_pending:
                self._graph_claims.pop(execution_id, None)

    async def _execute_recovered_task(
        self, adapter: Any, entry: dict[str, Any]
    ) -> None:
        tid = entry["task_id"]
        stage = entry.get("stage") or "execute"
        claim_id = entry.get("claim_id")
        exit_code = 1
        summary = ""
        session_ref: dict[str, Any] = {
            "executor": getattr(adapter, "name", "cue"),
            "dispatch_id": entry.get("dispatch_id"),
        }
        artifacts: dict[str, Any] = {}
        reporter: ProgressReporter | None = None
        skip_finalize = False

        try:
            timeout_sec = float(entry.get("timeout_sec") or 3600)
            dispatched_dt = _parse_iso_utc(entry.get("dispatched_at"))
            elapsed = 0.0
            if dispatched_dt is not None:
                elapsed = max(
                    0.0, (datetime.now(timezone.utc) - dispatched_dt).total_seconds()
                )
            remaining = max(0.01, timeout_sec - elapsed)

            reporter = ProgressReporter(
                self.hub,
                task_id=tid,
                worker_id=self.config.worker_id,
                stage=stage,
                interval_sec=self.config.progress_interval_sec,
            )
            reporter.start()

            res = await asyncio.wait_for(
                adapter.monitor_recovered(entry, on_progress=reporter.emit),
                timeout=remaining,
            )
            exit_code = res.exit_code
            summary = res.summary
            session_ref = dict(res.session_ref)
            artifacts = dict(res.artifacts)
            skip_finalize = res.skip_finalize
        except asyncio.TimeoutError:
            exit_code = 124
            summary = f"timed out after {entry.get('timeout_sec')}s"
            log.warning("recovered external task %s timed out", tid)
            clear_fn = getattr(adapter, "clear_inflight", None)
            if callable(clear_fn):
                clear_fn(tid)
        except asyncio.CancelledError:
            if tid in self._remotely_aborted:
                clear_fn = getattr(adapter, "clear_inflight", None)
                if callable(clear_fn):
                    clear_fn(tid)
                skip_finalize = True
            elif self._shutting_down:
                log.info(
                    "worker shutting down; preserving recovered external task %s",
                    tid,
                )
                skip_finalize = True
            else:
                clear_fn = getattr(adapter, "clear_inflight", None)
                if callable(clear_fn):
                    clear_fn(tid)
                summary = "worker shutting down"
            raise
        except Exception as exc:  # noqa: BLE001
            exit_code = 1
            summary = f"worker execution error: {sanitize_text(str(exc), self._secrets())}"
            log.exception("recovered task %s failed", tid)
            clear_fn = getattr(adapter, "clear_inflight", None)
            if callable(clear_fn):
                clear_fn(tid)
        finally:
            if reporter is not None:
                await reporter.stop()
            self._finalizing.add(tid)
            aborted = tid in self._remotely_aborted
            self._remotely_aborted.discard(tid)
            try:
                if not aborted and not skip_finalize:
                    try:
                        await self.hub.finalize(
                            tid,
                            worker_id=self.config.worker_id,
                            exit_code=exit_code,
                            stage=stage,
                            stage_attempt_id=claim_id,
                            session_ref=session_ref or None,
                            artifacts=artifacts or None,
                            summary=summary or None,
                            allow_fallback_advance=False,
                        )
                    except Exception:  # noqa: BLE001
                        log.exception("finalize failed for recovered %s", tid)
            finally:
                self._running.pop(tid, None)
                self._running_executors.pop(tid, None)
                self._finalizing.discard(tid)

    async def _execute_task(self, task: dict[str, Any]) -> None:
        tid = task["id"]
        stage = task.get("current_stage") or "execute"
        exit_code = 1
        summary = ""
        session_ref: dict[str, Any] = {}
        artifacts: dict[str, Any] = {}
        handle: WorktreeHandle | None = None
        reporter: ProgressReporter | None = None
        adapter: ExecutorAdapter | None = None
        is_external = False
        allow_fallback_advance = True
        skip_finalize = False
        push_checkpoint: PushCheckpoint | None = None

        try:
            adapter = self._pick_adapter(task.get("stage_executor") or "auto")
            is_external = bool(getattr(adapter, "external_execution", False))
            if is_external:
                allow_fallback_advance = False

            existing_ref = (task.get("session_refs") or {}).get(stage, {})
            is_resume = bool(
                existing_ref.get("thread_id") or existing_ref.get("session_id")
            )
            if adapter.name == "codex" and existing_ref.get("provider") == "keyruo" and (
                not isinstance(adapter, CodexPilot) or not adapter.selected(task)
            ):
                # Rebuild the full prompt on explicit rollback to a different Codex home.
                existing_ref, is_resume = {}, False
            if is_external and self.config.cue_worktree_mode == "disabled":
                handle = None
                prompt = ""
            else:
                if self.config.terminal_cleanup_enabled:
                    await self.hub.register_workspace(tid, self.config.worker_id)
                handle = await self.worktrees.prepare(task)
                prompt = build_prompt(task, handle, is_resume=is_resume)
            timeout = float(task.get("timeout_sec") or 3600)

            reporter = ProgressReporter(
                self.hub,
                task_id=tid,
                worker_id=self.config.worker_id,
                stage=stage,
                interval_sec=self.config.progress_interval_sec,
            )
            reporter.start()

            res = await asyncio.wait_for(
                adapter.run(
                    task,
                    handle,  # type: ignore[arg-type]
                    prompt,
                    is_resume=is_resume,
                    session_ref=existing_ref,
                    on_progress=reporter.emit,
                ),
                timeout=timeout,
            )
            exit_code = res.exit_code
            summary = res.summary
            session_ref = dict(res.session_ref)
            artifacts = dict(res.artifacts)
            allow_fallback_advance = res.allow_fallback_advance and not is_external
            skip_finalize = res.skip_finalize

            if exit_code == 0 and handle is not None and not is_external:
                pub = await self.worktrees.publish(handle, task, require_remote=True)
                artifacts = _merge_artifacts(artifacts, pub)
                if pub.get("push_checkpoint"):
                    push_checkpoint = PushCheckpoint.model_validate(pub["push_checkpoint"])
        except FinalizePushError as exc:
            exit_code = 1
            push_checkpoint = exc.checkpoint
            artifacts = _merge_artifacts(artifacts, exc.artifacts)
            summary = str(exc)
            log.warning("task %s: %s", tid, summary)
        except asyncio.TimeoutError:
            exit_code = 124
            summary = f"timed out after {task.get('timeout_sec')}s"
            log.warning("task %s timed out", tid)
            if is_external and adapter is not None:
                clear_fn = getattr(adapter, "clear_inflight", None)
                if callable(clear_fn):
                    clear_fn(tid)
        except asyncio.CancelledError:
            if is_external:
                if tid in self._remotely_aborted:
                    if adapter is not None:
                        clear_fn = getattr(adapter, "clear_inflight", None)
                        if callable(clear_fn):
                            clear_fn(tid)
                    skip_finalize = True
                elif self._shutting_down:
                    log.info(
                        "worker shutting down; preserving in-flight external task %s",
                        tid,
                    )
                    skip_finalize = True
                else:
                    if adapter is not None:
                        clear_fn = getattr(adapter, "clear_inflight", None)
                        if callable(clear_fn):
                            clear_fn(tid)
                    summary = "worker shutting down"
            elif tid not in self._remotely_aborted:
                summary = "worker shutting down"
            raise
        except Exception as exc:  # noqa: BLE001
            exit_code = 1
            summary = f"worker execution error: {sanitize_text(str(exc), self._secrets())}"
            log.exception("task %s failed", tid)
            if is_external and adapter is not None:
                clear_fn = getattr(adapter, "clear_inflight", None)
                if callable(clear_fn):
                    clear_fn(tid)
        finally:
            if reporter is not None:
                await reporter.stop()
            self._finalizing.add(tid)
            try:
                artifacts["disk"] = disk_report(self.config)
            except OSError:
                log.exception("could not measure task %s disk usage", tid)
            aborted = tid in self._remotely_aborted
            self._remotely_aborted.discard(tid)
            try:
                if not aborted and not skip_finalize:
                    try:
                        await self.hub.finalize(
                            tid,
                            worker_id=self.config.worker_id,
                            exit_code=exit_code,
                            stage=stage,
                            stage_attempt_id=(task.get("session_refs") or {}).get(stage, {}).get("claim_id"),
                            session_ref=session_ref or None,
                            artifacts=artifacts or None,
                            summary=summary or None,
                            allow_fallback_advance=allow_fallback_advance,
                            push_checkpoint=push_checkpoint,
                        )
                    except Exception:  # noqa: BLE001
                        log.exception("finalize failed for %s", tid)
            finally:
                self._running.pop(tid, None)
                self._running_executors.pop(tid, None)
                self._finalizing.discard(tid)

    async def _heartbeat_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.heartbeat_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("heartbeat error")
            try:
                await asyncio.wait_for(
                    stop_event.wait(), timeout=self.config.heartbeat_interval_sec
                )
            except asyncio.TimeoutError:
                pass

    async def _poll_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            claimed = False
            try:
                if await self._finish_drain_if_idle(stop_event):
                    return
                claimed = await self.poll_once()
                if await self._finish_drain_if_idle(stop_event):
                    return
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("poll error")
            if claimed and self.available_executors():
                continue
            try:
                await asyncio.wait_for(
                    stop_event.wait(), timeout=self.config.poll_interval_sec
                )
            except asyncio.TimeoutError:
                pass

    async def _merge_loop(self, phase: str, stop_event: asyncio.Event) -> None:
        await self.merger.run(phase, stop_event)

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        self._shutting_down = False
        await self.recover_graph_attempts()
        await self.recover_inflight_tasks()
        hb = asyncio.create_task(self._heartbeat_loop(stop_event))
        pl = asyncio.create_task(self._poll_loop(stop_event))
        precheck = asyncio.create_task(self._merge_loop("precheck", stop_event))
        merge = asyncio.create_task(self._merge_loop("merge", stop_event))
        cleanup = (asyncio.create_task(self.cleaner.run_loop(stop_event, self._running))
                   if self.config.terminal_cleanup_enabled else None)
        try:
            await stop_event.wait()
        finally:
            self._shutting_down = True
            hb.cancel()
            pl.cancel()
            precheck.cancel()
            merge.cancel()
            if cleanup is not None:
                cleanup.cancel()
            for t in list(self._running.values()):
                t.cancel()
            await asyncio.gather(hb, pl, precheck, merge, *([cleanup] if cleanup else []),
                                 *self._running.values(), return_exceptions=True)
            for adapter in self.adapters.values():
                await adapter.close()
            await self.hub.close()


async def _amain(config_path: str) -> None:
    config = load_worker_config(config_path)
    hub = HubClient(config.hub_url, config.worker_token)
    worktrees = WorktreeManager(
        repos=config.repos,
        worktree_root=config.worktree_root,
        scratch_root=config.scratch_root,
        auto_push=config.auto_push_branch,
        auto_commit=config.auto_commit,
    )
    adapters = build_adapters(config, hub)
    daemon = WorkerDaemon(config, hub, worktrees, adapters)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:  # pragma: no cover
            pass

    log.info(
        "starting worker %s (%s) -> %s",
        config.worker_id,
        ",".join(config.capabilities),
        config.hub_url,
    )
    await daemon.run_forever(stop_event)


def cli() -> None:
    parser = argparse.ArgumentParser(description="AgentTodo Worker Daemon")
    parser.add_argument(
        "--config",
        required=True,
        help="Path to worker TOML configuration file",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    asyncio.run(_amain(args.config))


if __name__ == "__main__":
    cli()
