"""Artifact retention. Core task records, results and events are never deleted."""

from __future__ import annotations

import hmac
import json
import shutil
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from shared.models import TERMINAL_STATUSES, EventType, WorkerCleanupFinish, WorkerCleanupPreserve
from shared.storage import plan_confirmation, tree_bytes

from .db import iso, now_dt, now_iso

if TYPE_CHECKING:
    from .engine import TaskEngine

SYSTEM_EVENTS = "_system"
CLEANUP_MAX_ATTEMPTS = 8


class ArtifactCleanup:
    def __init__(self, engine: TaskEngine):
        self.engine = engine
        self.db = engine.db
        self.settings = engine.settings

    @staticmethod
    def terminal(task: dict[str, Any]) -> bool:
        try:
            return (task["status"] in TERMINAL_STATUSES and bool(task.get("finished_at"))
                    and datetime.fromisoformat(task["finished_at"]).tzinfo is not None)
        except (ValueError, TypeError):
            return False

    def register_workspace(self, task_id: str, worker_id: str) -> dict[str, Any]:
        """Record every worker that prepared files, including earlier stages."""
        with self.db.transaction() as c:
            task = self.engine._get(task_id)
            owners = {h.get("worker_id") for h in task["stage_history"]}
            owners.update(r.get("worker_id") for r in task["session_refs"].values() if isinstance(r, dict))
            owners.add(task.get("locked_by_worker_id"))
            if worker_id not in owners:
                raise ValueError("only a recorded task owner may register its workspace")
            if self.db.cleanup_reservation(task_id):
                raise ValueError("artifact cleanup in progress")
            c.execute(
                "INSERT INTO worker_workspaces(task_id,worker_id,status,updated_at) VALUES(?,?,?,?) "
                "ON CONFLICT(task_id,worker_id) DO UPDATE SET status=excluded.status, "
                "attempts=0,next_retry_at=NULL,last_error=NULL,updated_at=excluded.updated_at",
                (task_id, worker_id, "pending" if self.terminal(task) else "active", now_iso()),
            )
        return {"ok": True}

    def mark_terminal(self, task_id: str) -> None:
        """Called by TaskEngine at the terminal transition, never changes task state."""
        task = self.engine._get(task_id)
        if self.terminal(task):
            with self.db.transaction() as c:
                c.execute("UPDATE worker_workspaces SET status='pending',next_retry_at=NULL,updated_at=? "
                          "WHERE task_id=? AND status='active'", (now_iso(), task_id))

    def lifecycle_candidates(self, worker_id: str) -> dict[str, Any]:
        with self.db.transaction() as c:
            # Graph claims record the physical worker in the immutable top-level
            # session ref. The owner_id is an agent, and a task may have run on
            # several workers. Never infer ownership from adapter-supplied refs.
            graph_tasks = {
                row["task_id"] for row in c.execute(
                    "SELECT DISTINCT task_id FROM attempt_history WHERE owner_kind='agent' "
                    "AND json_extract(session_ref_json,'$.worker_id')=?", (worker_id,),
                )
            }
            # Event hooks only register tasks that pass through a worker after
            # the lifecycle cleaner is deployed. Discover legacy terminal workspaces
            # from immutable ownership history so the periodic owner loop can
            # drain their already-existing local scratch/worktrees too.
            for task in self.db.terminal_tasks():
                if not self.terminal(task):
                    continue
                owners = {
                    row.get("worker_id")
                    for row in task.get("stage_history", [])
                    if isinstance(row, dict)
                }
                owners.update(
                    ref.get("worker_id")
                    for ref in task.get("session_refs", {}).values()
                    if isinstance(ref, dict)
                )
                owners.add(task.get("locked_by_worker_id"))
                if worker_id not in owners and task["id"] not in graph_tasks:
                    continue
                c.execute(
                    "INSERT OR IGNORE INTO worker_workspaces(task_id,worker_id,status,updated_at) "
                    "VALUES(?,?,?,?)",
                    (task["id"], worker_id, "pending", now_iso()),
                )

            tasks = []
            for workspace in self.db.worker_workspaces(worker_id=worker_id):
                task = self.engine._get(workspace["task_id"])
                if not self.terminal(task) or workspace["status"] in {"cleaned", "cleanup_failed"}:
                    continue
                if workspace["status"] == "active":
                    c.execute("UPDATE worker_workspaces SET status='pending',updated_at=? "
                              "WHERE task_id=? AND worker_id=?", (now_iso(), task["id"], worker_id))
                if workspace["attempts"] >= CLEANUP_MAX_ATTEMPTS and workspace["status"] != "cleaning":
                    c.execute("UPDATE worker_workspaces SET status='cleanup_failed',next_retry_at=NULL,updated_at=? "
                              "WHERE task_id=? AND worker_id=?",
                              (now_iso(), task["id"], worker_id))
                    continue
                if workspace["next_retry_at"] and workspace["next_retry_at"] > now_iso():
                    continue
                reservation = self.db.cleanup_reservation(task["id"])
                if reservation and reservation["worker_id"] != worker_id:
                    continue
                # A same-owner reservation is recoverable only while the worker
                # holds its host cleanup lock. Legacy manual reservations stay manual.
                if reservation and workspace["status"] != "cleaning":
                    continue
                tasks.append({k: task[k] for k in ("id", "repo", "status", "finished_at", "base_branch")})
            tasks.sort(key=lambda t: t["finished_at"])
            return {"tasks": tasks, "retention_days": 0, "task_record_retention": "forever"}

    def preserve_worker(self, task_id: str, req: WorkerCleanupPreserve) -> dict[str, Any]:
        with self.db.transaction() as c:
            self._reservation(task_id, req.worker_id, req.reservation_id)
            if not self.terminal(self.engine._get(task_id)):
                raise ValueError("task is no longer terminal")
            records = self.db.worker_workspaces(task_id, req.worker_id)
            if not records or records[0]["status"] != "cleaning":
                raise ValueError("lifecycle cleanup reservation required")
            refs = records[0]["preserved_refs"]
            for ref in req.refs:
                if ref not in refs:
                    refs.append(ref)
            c.execute("UPDATE worker_workspaces SET preserved_refs_json=?,updated_at=? "
                      "WHERE task_id=? AND worker_id=?",
                      (json.dumps(refs), now_iso(), task_id, req.worker_id))
            task = self.engine._get(task_id)
            artifacts = dict(task["artifacts"])
            saved = list(artifacts.get("cleanup_preserved_refs", []))
            saved.extend(r for r in req.refs if r not in saved)
            self.db.update_task(task_id, artifacts={**artifacts, "cleanup_preserved_refs": saved})
            self.db.add_event(task_id, f"worker:{req.worker_id}", EventType.ARTIFACT_CLEANUP,
                              "Cleanup remote refs verified before local deletion", req.model_dump())
        return {"ok": True}

    def _reservation(self, task_id: str, worker_id: str, reservation_id: str) -> dict[str, Any]:
        reservation = self.db.cleanup_reservation(task_id)
        if not reservation or reservation["worker_id"] != worker_id or reservation["reservation_id"] != reservation_id:
            raise ValueError("invalid artifact cleanup reservation")
        return reservation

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
                if path.exists() or records:
                    if path.exists() and not path.is_dir():
                        raise ValueError("attachment task path is not a directory")
                    items.append({
                        "task_id": task["id"], "status": task["status"],
                        "finished_at": task["finished_at"], "path": str(path),
                        "estimated_bytes": tree_bytes(path), "attachment_count": len(records),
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
        # Local deletion and the status recheck share one transaction. A failed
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
                try:
                    if path.exists():
                        shutil.rmtree(path)
                except OSError as exc:
                    error = str(exc)
                released = max(0, before - tree_bytes(path))
                if not path.exists():
                    self.db.delete_attachments(tid)
                result = {**item, "released_bytes": released, "error": error}
                results.append(result)
                self.db.add_event(tid, "admin", EventType.ARTIFACT_CLEANUP,
                                  f"Hub attachments cleanup: {released} bytes", result)
            report = {**plan, "dry_run": False, "results": results,
                      "released_bytes": sum(r["released_bytes"] for r in results)}
            self.db.add_event(SYSTEM_EVENTS, "admin", EventType.ARTIFACT_CLEANUP,
                              "Hub cleanup executed", report)
            return report

    def begin_worker(self, task_id: str, worker_id: str, finished_at: str, *, lifecycle: bool = False) -> dict[str, Any]:
        with self.db.transaction() as c:
            task = self.engine._get(task_id)
            if not (self.terminal(task) if lifecycle else self.eligible(task)) or task["finished_at"] != finished_at:
                raise ValueError("task is no longer eligible for artifact cleanup; preview again")
            workspaces = self.db.worker_workspaces(task_id, worker_id) if lifecycle else []
            if lifecycle and not workspaces:
                raise ValueError("workspace must be registered by its owner first")
            reservation = self.db.cleanup_reservation(task_id)
            if (lifecycle and reservation and reservation["worker_id"] == worker_id
                    and workspaces[0]["status"] == "cleaning"):
                return {"reservation_id": reservation["reservation_id"]}
            if lifecycle and workspaces[0]["attempts"] >= CLEANUP_MAX_ATTEMPTS:
                raise ValueError("worker cleanup retry limit reached")
            if reservation:
                raise ValueError("artifact cleanup already reserved; finish/release the existing reservation first")
            reservation_id = uuid4().hex
            c.execute(
                "INSERT INTO artifact_cleanup_reservations VALUES (?,?,?,?)",
                (task_id, reservation_id, worker_id, now_iso()),
            )
            if lifecycle:
                c.execute("UPDATE worker_workspaces SET status='cleaning',attempts=attempts+1,updated_at=? "
                          "WHERE task_id=? AND worker_id=?", (now_iso(), task_id, worker_id))
            self.db.add_event(task_id, f"worker:{worker_id}", EventType.ARTIFACT_CLEANUP,
                              "Worker artifact cleanup reserved", {"reservation_id": reservation_id})
            return {"reservation_id": reservation_id}

    def finish_worker(self, task_id: str, req: WorkerCleanupFinish) -> dict[str, Any]:
        with self.db.transaction() as c:
            self._reservation(task_id, req.worker_id, req.reservation_id)
            payload = req.model_dump()
            records = self.db.worker_workspaces(task_id, req.worker_id)
            attempts = records[0]["attempts"] if records else 0
            exhausted = bool(req.errors) and attempts >= CLEANUP_MAX_ATTEMPTS
            if exhausted:
                content = (f"Worker cleanup exhausted retry limit ({CLEANUP_MAX_ATTEMPTS} attempts): "
                           f"{' ; '.join(req.errors)}")
            elif req.errors:
                content = f"Worker cleanup pending retry: {'; '.join(req.errors)}"
            else:
                content = f"Worker cleanup completed: {req.released_bytes} bytes"
            self.db.add_event(task_id, f"worker:{req.worker_id}", EventType.ARTIFACT_CLEANUP,
                              content, payload)
            self.db.add_event(SYSTEM_EVENTS, f"worker:{req.worker_id}", EventType.ARTIFACT_CLEANUP,
                              f"Worker cleanup for {task_id}", {"task_id": task_id, **payload})
            if records and records[0]["status"] == "cleaning":
                status = "cleanup_failed" if exhausted else ("retry_wait" if req.errors else "cleaned")
                retry = iso(now_dt() + timedelta(seconds=min(3600, 30 * 2 ** min(records[0]["attempts"], 7))))
                c.execute("UPDATE worker_workspaces SET status=?,next_retry_at=?,last_error=?,updated_at=? "
                          "WHERE task_id=? AND worker_id=?",
                          (status, retry if req.errors and not exhausted else None,
                           "; ".join(req.errors) or None, now_iso(), task_id, req.worker_id))
                # Resume IDs point at deleted files. Retain their history and
                # worker affinity, but a later failed-task rework starts fresh.
                task = self.engine._get(task_id)
                artifacts = {**task["artifacts"], "worker_cleanup": {
                    **task["artifacts"].get("worker_cleanup", {}),
                    req.worker_id: {"status": status, "attempts": records[0]["attempts"],
                                    "max_attempts": CLEANUP_MAX_ATTEMPTS, **payload},
                }}
                self.db.update_task(task_id, artifacts=artifacts)
                if req.removed or not req.errors:
                    artifacts = {**artifacts, "cleanup": payload,
                                 "cleaned_session_refs": task["artifacts"].get("cleaned_session_refs", task["session_refs"])}
                    self.db.update_task(task_id, artifacts=artifacts)
                    for stage in task["session_refs"]:
                        self.engine._clear_reusable_session_keys(self.engine._get(task_id), stage)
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
