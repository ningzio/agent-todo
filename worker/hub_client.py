"""Async REST client for Worker -> Todo Hub communication."""

from __future__ import annotations

from typing import Any

import httpx


class HubClient:
    def __init__(
        self,
        hub_url: str,
        worker_token: str,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.hub_url = hub_url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {worker_token}"}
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
        metadata: dict[str, Any] | None = None,
    ) -> list[str]:
        resp = await self._client.post(
            "/api/workers/heartbeat",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "name": name,
                "capabilities": capabilities,
                "max_concurrency": max_concurrency,
                "running_task_ids": running_task_ids,
                "metadata": metadata or {},
            },
        )
        resp.raise_for_status()
        return list(resp.json().get("abort_task_ids", []))

    async def claim(
        self, worker_id: str, capabilities: list[str]
    ) -> dict[str, Any] | None:
        resp = await self._client.post(
            "/api/workers/claim",
            headers=self.headers,
            json={"worker_id": worker_id, "capabilities": capabilities},
        )
        resp.raise_for_status()
        return resp.json().get("task")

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
            },
        )
        resp.raise_for_status()
        return resp.json().get("task", {})

    async def cleanup_candidates(self) -> dict[str, Any]:
        resp = await self._client.get("/api/workers/cleanup/candidates", headers=self.headers)
        resp.raise_for_status()
        return resp.json()

    async def begin_cleanup(self, task_id: str, *, worker_id: str, finished_at: str) -> str:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/cleanup/begin", headers=self.headers,
            json={"worker_id": worker_id, "finished_at": finished_at},
        )
        resp.raise_for_status()
        return resp.json()["reservation_id"]

    async def finish_cleanup(
        self, task_id: str, *, worker_id: str, reservation_id: str,
        removed: list[dict[str, Any]], errors: list[str], released_bytes: int,
    ) -> None:
        resp = await self._client.post(
            f"/api/workers/tasks/{task_id}/cleanup/finish", headers=self.headers,
            json={"worker_id": worker_id, "reservation_id": reservation_id,
                  "removed": removed, "errors": errors, "released_bytes": released_bytes},
        )
        resp.raise_for_status()
