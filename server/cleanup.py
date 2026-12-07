"""Artifact retention. Core task records, results and events are never deleted."""

from __future__ import annotations

import hmac
import shutil
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from shared.models import TERMINAL_STATUSES, EventType, WorkerCleanupFinish
from shared.storage import plan_confirmation, tree_bytes

from .db import iso, now_dt, now_iso

if TYPE_CHECKING:
    from .engine import TaskEngine

SYSTEM_EVENTS = "_system"


class ArtifactCleanup:
    def __init__(self, engine: TaskEngine):
        self.engine = engine
        self.db = engine.db
        self.settings = engine.settings

    def eligible(self, task: dict[str, Any]) -> bool:
        if task["status"] not in TERMINAL_STATUSES or not task.get("finished_at"):
            return False
        try:
            finished = datetime.fromisoformat(task["finished_at"])
            if finished.tzinfo is None:
                return False
            return finished < now_dt() - timedelta(days=self.settings.artifact_retention_days)
        except ValueError:
            return False

    def candidates(self) -> dict[str, Any]:
        cutoff = iso(now_dt() - timedelta(days=self.settings.artifact_retention_days))
        return {
            "retention_days": self.settings.artifact_retention_days,
            "task_record_retention": self.settings.task_record_retention,
            "tasks": [
                {k: t[k] for k in ("id", "repo", "status", "finished_at")}
                for t in self.db.expired_artifact_tasks(cutoff)
                if self.eligible(t) and not self.db.cleanup_reservation(t["id"])
            ],
        }

    def _plan(self) -> dict[str, Any]:
        candidates = self.candidates()
        items, errors = [], []
        for task in candidates["tasks"]:
            try:
                path = self.engine.attachments.task_dir(task["id"])
                records = self.db.list_attachments(task["id"])
                r2_objects = []
                for record in records:
                    if record["storage_backend"] == "r2":
                        backend, key = self.engine.attachments.r2_location(record)
                        r2_objects.append({
                            "attachment_id": record["id"], "bucket": backend.bucket,
                            "key": key, "size_bytes": record["size_bytes"],
                        })
                    elif record["storage_backend"] != "local":
                        raise ValueError("unsupported attachment storage backend")
                if path.exists() or records:
                    if path.exists() and not path.is_dir():
                        raise ValueError("attachment task path is not a directory")
                    items.append({
                        "task_id": task["id"], "status": task["status"],
                        "finished_at": task["finished_at"], "path": str(path),
                        "local_bytes": tree_bytes(path), "r2_objects": r2_objects,
                        "r2_bytes": sum(r["size_bytes"] for r in r2_objects),
                        "estimated_bytes": tree_bytes(path) + sum(r["size_bytes"] for r in r2_objects),
                        "attachment_count": len(records),
                    })
            except (ValueError, OSError) as exc:
                errors.append({"task_id": task["id"], "error": str(exc)})
        return {
            "dry_run": True, "retention_days": candidates["retention_days"],
            "task_record_retention": self.settings.task_record_retention,
            "items": items, "errors": errors,
            "estimated_bytes": sum(i["estimated_bytes"] for i in items),
            "confirmation": plan_confirmation(items, retention_days=candidates["retention_days"], scope="hub"),
        }

    def run(self, dry_run: bool = True, confirmation: str | None = None) -> dict[str, Any]:
        # Object/local deletion and the status recheck share one transaction. A failed
        # task cannot be requeued while its attachments are being removed.
        with self.db.transaction():
            plan = self._plan()
            if dry_run:
                self.db.add_event(SYSTEM_EVENTS, "admin", EventType.ARTIFACT_CLEANUP,
                                  "Hub cleanup preview", plan)
                return plan
            if not confirmation or not hmac.compare_digest(confirmation, plan["confirmation"]):
                raise ValueError("cleanup requires the confirmation from a fresh dry-run (plan changed or missing)")
            results = []
            for item in plan["items"]:
                tid = item["task_id"]
                if not self.eligible(self.engine._get(tid)):
                    raise ValueError(f"task {tid} is no longer eligible for cleanup")
                path = self.engine.attachments.task_dir(tid)
                before = tree_bytes(path)
                error = None
                r2_released = 0
                try:
                    for record in self.db.list_attachments(tid):
                        if record["storage_backend"] == "r2":
                            backend, key = self.engine.attachments.r2_location(record)
                            backend.delete(key)
                            r2_released += record["size_bytes"]
                    if path.exists():
                        shutil.rmtree(path)
                except (OSError, ValueError) as exc:
                    error = str(exc)
                released = max(0, before - tree_bytes(path)) + r2_released
                if error is None and not path.exists():
                    self.db.delete_attachments(tid)
                result = {**item, "released_bytes": released,
                          "r2_released_bytes": r2_released, "error": error}
                results.append(result)
                self.db.add_event(tid, "admin", EventType.ARTIFACT_CLEANUP,
                                  f"Hub attachments cleanup: {released} bytes", result)
            report = {**plan, "dry_run": False, "results": results,
                      "released_bytes": sum(r["released_bytes"] for r in results)}
            self.db.add_event(SYSTEM_EVENTS, "admin", EventType.ARTIFACT_CLEANUP,
                              "Hub cleanup executed", report)
            return report

    def begin_worker(self, task_id: str, worker_id: str, finished_at: str) -> dict[str, Any]:
        with self.db.transaction() as c:
            task = self.engine._get(task_id)
            if not self.eligible(task) or task["finished_at"] != finished_at:
                raise ValueError("task is no longer eligible for artifact cleanup; preview again")
            if self.db.cleanup_reservation(task_id):
                raise ValueError("artifact cleanup already reserved; finish/release the existing reservation first")
            reservation_id = uuid4().hex
            c.execute(
                "INSERT INTO artifact_cleanup_reservations VALUES (?,?,?,?)",
                (task_id, reservation_id, worker_id, now_iso()),
            )
            self.db.add_event(task_id, f"worker:{worker_id}", EventType.ARTIFACT_CLEANUP,
                              "Worker artifact cleanup reserved", {"reservation_id": reservation_id})
            return {"reservation_id": reservation_id}

    def finish_worker(self, task_id: str, req: WorkerCleanupFinish) -> dict[str, Any]:
        with self.db.transaction() as c:
            reservation = self.db.cleanup_reservation(task_id)
            if not reservation or reservation["worker_id"] != req.worker_id or reservation["reservation_id"] != req.reservation_id:
                raise ValueError("invalid artifact cleanup reservation")
            payload = req.model_dump()
            self.db.add_event(task_id, f"worker:{req.worker_id}", EventType.ARTIFACT_CLEANUP,
                              f"Worker cleanup: {req.released_bytes} bytes", payload)
            self.db.add_event(SYSTEM_EVENTS, f"worker:{req.worker_id}", EventType.ARTIFACT_CLEANUP,
                              f"Worker cleanup for {task_id}", {"task_id": task_id, **payload})
            c.execute("DELETE FROM artifact_cleanup_reservations WHERE task_id=?", (task_id,))
        return {"ok": True}

    def release_worker(self, task_id: str, confirmation: str) -> dict[str, Any]:
        """Admin recovery only, after the interrupted cleanup process has stopped."""
        with self.db.transaction() as c:
            reservation = self.db.cleanup_reservation(task_id)
            if not reservation or confirmation != reservation["reservation_id"]:
                raise ValueError("confirm with the current cleanup reservation_id")
            self.db.add_event(task_id, "admin", EventType.ARTIFACT_CLEANUP,
                              "Admin released interrupted cleanup reservation", reservation)
            c.execute("DELETE FROM artifact_cleanup_reservations WHERE task_id=?", (task_id,))
        return {"ok": True}
