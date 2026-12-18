"""Async REST client for Worker -> Todo Hub communication."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import httpx

from shared.models import PushCheckpoint, WorkerMergeClaimRequest, WorkerMergeLease, WorkerMergeResult
from shared.version import get_runtime_version


@dataclass
class HeartbeatResult:
    abort_task_ids: list[str] = field(default_factory=list)
    settled_task_ids: list[str] = field(default_factory=list)
    task_states: dict[str, dict[str, Any]] = field(default_factory=dict)


class HubClient:
    def __init__(
        self,
        hub_url: str,
        worker_token: str,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.hub_url = hub_url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {worker_token}"}
        self.version = get_runtime_version()
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            base_url=self.hub_url, timeout=30.0
        )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def heartbeat(
        self,
        *,
        worker_id: str,
        name: str | None,
        capabilities: list[str],
        max_concurrency: int,
        running_task_ids: list[str],
        executor_concurrency: dict[str, int] | None = None,
        running_by_executor: dict[str, int] | None = None,
        metadata: dict[str, Any] | None = None,
        draining: bool = False,
        drain_started_at: str | None = None,
        drain_timed_out: bool = False,
        drain_timeout_sec: int | None = None,
    ) -> HeartbeatResult:
        resp = await self._client.post(
            "/api/workers/heartbeat",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "name": name,
                "capabilities": capabilities,
                "max_concurrency": max_concurrency,
                "running_task_ids": running_task_ids,
                "executor_concurrency": executor_concurrency or {},
                "running_by_executor": running_by_executor or {},
                "metadata": metadata or {},
                "version": self.version.model_dump(),
                "draining": draining,
                "drain_started_at": drain_started_at,
                "drain_timed_out": drain_timed_out,
                "drain_timeout_sec": drain_timeout_sec,
            },
        )
        resp.raise_for_status()
        data = resp.json()
        return HeartbeatResult(
            abort_task_ids=list(data.get("abort_task_ids", [])),
            settled_task_ids=list(data.get("settled_task_ids", [])),
            task_states=dict(data.get("task_states", {})),
        )

    async def get_task_state(self, task_id: str) -> dict[str, Any]:
        resp = await self._client.get(
            f"/api/workers/tasks/{task_id}/state",
            headers=self.headers,
        )
        resp.raise_for_status()
        return resp.json()

    async def claim(
        self, worker_id: str, capabilities: list[str],
        *, available_executors: list[str] | None = None,
    ) -> dict[str, Any] | None:
        resp = await self._client.post(
            "/api/workers/claim",
            headers=self.headers,
            json={"worker_id": worker_id, "capabilities": capabilities,
                  "available_executors": available_executors,
                  "finalize_push_check": True},
        )
        resp.raise_for_status()
        return resp.json().get("task")

    async def claim_requirement_graph_node(
        self, worker_id: str, *, available_executors: list[str],
    ) -> dict[str, Any] | None:
        resp = await self._client.post(
            "/api/workers/requirement-graph/claim",
            headers=self.headers,
            json={"worker_id": worker_id, "available_executors": available_executors},
        )
        resp.raise_for_status()
        return resp.json().get("claim")

    async def heartbeat_requirement_graph_node(
        self, task_id: str, node_id: str, *, worker_id: str,
        attempt_id: str, fence: int,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/nodes/{node_id}/heartbeat",
            headers=self.headers,
            json={"worker_id": worker_id, "attempt_id": attempt_id, "fence": fence},
        )
        resp.raise_for_status()
        return resp.json()

    async def report_requirement_graph_node_result(
        self, task_id: str, node_id: str, *, worker_id: str,
        attempt_id: str, fence: int, exit_code: int, summary: str,
        verdict: str | None = None, session_ref: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/nodes/{node_id}/result",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "attempt_id": attempt_id,
                "fence": fence,
                "exit_code": exit_code,
                "summary": summary,
                "verdict": verdict,
                "session_ref": session_ref or {},
            },
        )
        resp.raise_for_status()
        return resp.json()

    async def finalize_requirement_graph_node(
        self, task_id: str, node_id: str, *, worker_id: str,
        attempt_id: str, fence: int,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/nodes/{node_id}/finalize",
            headers=self.headers,
            json={"worker_id": worker_id, "attempt_id": attempt_id, "fence": fence},
        )
        resp.raise_for_status()
        return resp.json()

    async def get_requirement_graph_attempt_state(
        self, task_id: str, node_id: str, *, worker_id: str,
        attempt_id: str, fence: int,
    ) -> dict[str, Any]:
        resp = await self._client.get(
            f"/api/workers/tasks/{task_id}/nodes/{node_id}/attempts/{attempt_id}",
            headers=self.headers,
            params={"worker_id": worker_id, "fence": fence},
        )
        resp.raise_for_status()
        return resp.json()

    async def report_progress(
        self,
        task_id: str,
        *,
        worker_id: str,
        message: str,
        stage: str | None = None,
        event_kind: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/progress",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "message": message,
                "stage": stage,
                "event_kind": event_kind,
                "metadata": metadata or {},
            },
        )
        resp.raise_for_status()
        return resp.json()

    async def finalize(
        self,
        task_id: str,
        *,
        worker_id: str,
        exit_code: int,
        stage: str | None = None,
        stage_attempt_id: str | None = None,
        session_ref: dict[str, Any] | None = None,
        artifacts: dict[str, Any] | None = None,
        summary: str | None = None,
        allow_fallback_advance: bool = True,
        push_checkpoint: PushCheckpoint | None = None,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/finalize",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "exit_code": exit_code,
                "stage": stage,
                "stage_attempt_id": stage_attempt_id,
                "session_ref": session_ref,
                "artifacts": artifacts,
                "summary": summary,
                "allow_fallback_advance": allow_fallback_advance,
                "push_checkpoint": push_checkpoint.model_dump() if push_checkpoint else None,
            },
        )
        resp.raise_for_status()
        return resp.json().get("task", {})

    async def cleanup_candidates(self) -> dict[str, Any]:
        resp = await self._client.get("/api/workers/cleanup/candidates", headers=self.headers)
        resp.raise_for_status()
        return resp.json()

    async def register_workspace(self, task_id: str, worker_id: str) -> None:
        resp = await self._client.post(f"/api/workers/tasks/{task_id}/workspace", headers=self.headers,
                                       json={"worker_id": worker_id})
        resp.raise_for_status()

    async def lifecycle_candidates(self, worker_id: str) -> dict[str, Any]:
        resp = await self._client.get("/api/workers/cleanup/lifecycle", headers=self.headers,
                                      params={"worker_id": worker_id})
        resp.raise_for_status()
        return resp.json()

    async def preserve_cleanup(self, task_id: str, *, worker_id: str, reservation_id: str,
                               refs: list[dict[str, str]]) -> None:
        resp = await self._client.post(f"/api/workers/tasks/{task_id}/cleanup/preserve", headers=self.headers,
                                       json={"worker_id": worker_id, "reservation_id": reservation_id, "refs": refs})
        resp.raise_for_status()

    async def begin_cleanup(self, task_id: str, *, worker_id: str, finished_at: str, lifecycle: bool = False) -> str:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/cleanup/begin", headers=self.headers,
            json={"worker_id": worker_id, "finished_at": finished_at, "lifecycle": lifecycle},
        )
        resp.raise_for_status()
        return resp.json()["reservation_id"]

    async def finish_cleanup(
        self, task_id: str, *, worker_id: str, reservation_id: str,
        removed: list[dict[str, Any]], errors: list[str], released_bytes: int,
        disk: list[dict[str, Any]] | None = None,
    ) -> None:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/cleanup/finish", headers=self.headers,
            json={"worker_id": worker_id, "reservation_id": reservation_id,
                  "removed": removed, "errors": errors, "released_bytes": released_bytes, "disk": disk or []},
        )
        resp.raise_for_status()

    async def claim_merge_job(self, *, worker_id: str, repos: list[str],
                              phase: str) -> dict[str, Any] | None:
        req = WorkerMergeClaimRequest(worker_id=worker_id, repos=repos, phase=phase)
        resp = await self._client.post("/api/workers/merge-jobs/claim", headers=self.headers,
                                       json=req.model_dump())
        resp.raise_for_status()
        return resp.json().get("job")

    async def report_merge_job(self, job_id: int, result: WorkerMergeResult) -> dict[str, Any]:
        resp = await self._client.post(f"/api/workers/merge-jobs/{job_id}/result",
                                       headers=self.headers, json=result.model_dump())
        resp.raise_for_status()
        return resp.json().get("job", {})

    async def renew_merge_job(self, job_id: int, lease: WorkerMergeLease) -> dict[str, Any]:
        resp = await self._client.post(f"/api/workers/merge-jobs/{job_id}/lease",
                                       headers=self.headers, json=lease.model_dump())
        resp.raise_for_status()
        return resp.json().get("job", {})
