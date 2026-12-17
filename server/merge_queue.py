"""Hub-owned queue protocol; all mutations run as methods of TaskEngine.

Git runs only on allowlisted workers. A merge claim has a renewable lease;
expired owners are fenced off before the queue can hand that job to a worker.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import uuid4

from shared.models import WorkerMergeClaimRequest, WorkerMergeLease, WorkerMergeResult
from shared.workflows import next_task_stage, pending_human_gate

from .db import iso, now_dt, now_iso
from .github import target_base, task_pr_branch

ACTIVE = ("pending", "prechecking", "queued", "running")
STATUSES = (*ACTIVE, "succeeded", "failed", "conflict", "superseded")


def public_job(job: dict[str, Any] | None) -> dict[str, Any] | None:
    if job is None:
        return None
    return {k: v for k, v in job.items() if k not in {"claim_token", "lease_expires_at"}}


def final_code_review(task: dict[str, Any]) -> bool:
    return bool(task["status"] == "in_review" and task_pr_branch(task)
                and not pending_human_gate(task) and next_task_stage(task) is None)


def valid_branch(branch: str) -> bool:
    # Same branch-only rules as check-ref-format refs/heads/<branch>. Workers
    # additionally ask Git before constructing fetch refspecs.
    return bool(isinstance(branch, str) and branch and not branch.startswith(("-", "/"))
                and not branch.endswith(("/", ".")) and branch != "@"
                and not any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in branch)
                and not any(c in branch for c in "~^:?*[\\")
                and not any(x in branch for x in ("..", "@{", "//"))
                and all(not p.startswith(".") and not p.endswith(".lock") for p in branch.split("/")))


class MergeQueueMixin:
    def _merge_event(self, job: dict[str, Any], actor: str = "system") -> None:
        status = job["status"]
        event = {"pending": "merge_pending", "prechecking": "merge_prechecking",
                 "queued": "merge_queued", "running": "merge_running",
                 "succeeded": "merge_succeeded", "conflict": "merge_conflict", "failed": "merge_failed",
                 "superseded": "merge_superseded"}[status]
        files = job["precheck"].get("conflict_files", [])
        content = f"Merge job #{job['id']} {status}: {job['source_branch']} -> {job['target_branch']}"
        if files:
            content += "\nConflict files:\n" + "\n".join(files)
        if job.get("error"):
            content += "\n" + job["error"]
        if job.get("merge_commit_sha"):
            content += "\nMerge commit: " + job["merge_commit_sha"]
        if status == "superseded":
            content += "\n" + job["precheck"].get("superseded_reason", "External PR merge superseded queue work")
        self.db.add_event(job["task_id"], actor, event, content, {"merge_job": public_job(job)})
        task = self._get(job["task_id"])
        if task["merge_job_id"] == job["id"]:
            self.db.update_task(task["id"], merge_status=status,
                                merge_commit_sha=job.get("merge_commit_sha"))

    def _current_merge(self, job: dict[str, Any]) -> bool:
        task = self._get(job["task_id"])
        return (final_code_review(task) and task["merge_job_id"] == job["id"]
                and task_pr_branch(task) == job["source_branch"]
                and target_base(task) == job["target_branch"]
                and task.get("review_entry_id") == job["review_entry_id"]
                and (bool(job.get("retry_of_id")) or not job.get("source_sha")
                     or not task["artifacts"].get("commit_sha")
                     or task["artifacts"]["commit_sha"] == job["source_sha"]))

    def _fail_merge(self, job: dict[str, Any], reason: str) -> dict[str, Any]:
        updated = self.db.update_merge_job(job["id"], status="failed", error=reason,
                                           finished_at=now_iso(), lease_expires_at=None)
        self._merge_event(updated)
        return updated

    def _ensure_no_running_merge(self, task: dict[str, Any]) -> None:
        if self.db.list_merge_jobs(task["id"], "running", 1):
            raise ValueError("merge is running; wait for its owner to finish/reconcile before changing the task")

    def _ensure_no_active_merge(self, task: dict[str, Any]) -> None:
        jobs = self.db.list_merge_jobs(task["id"], limit=100)
        if any(job["status"] in ACTIVE for job in jobs):
            raise ValueError("merge job is still pending or running; wait for it to finish before completing the task")

    def invalidate_pending_merge_jobs(self, task_id: str, reason: str,
                                      *, reject_running: bool = True, superseded: bool = False) -> None:
        jobs = self.db.list_merge_jobs(task_id, limit=100)
        for job in jobs:
            if job["status"] == "running":
                if reject_running:
                    raise ValueError("merge is running; wait for its owner to finish/reconcile before changing the task")
                continue
            if job["status"] in {"pending", "prechecking", "queued"}:
                fields = ({"claim_token": None,
                           "precheck": {**job["precheck"], "superseded_reason": reason}}
                          if superseded else {})
                updated = self.db.update_merge_job(
                    job["id"], status="superseded" if superseded else "failed",
                    error=None if superseded else reason,
                    lease_expires_at=None, finished_at=now_iso(), **fields,
                )
                self._merge_event(updated)

    def _ensure_review_merge_job(self, task_id: str) -> dict[str, Any] | None:
        task = self._get(task_id)
        if not final_code_review(task) or task["pr_state"] in {"merged", "not_required"}:
            return None
        if task["artifacts"].get("pushed") is not True:
            return None
        jobs = self.db.list_merge_jobs(task_id, limit=1)
        if jobs and jobs[0]["review_entry_id"] == task.get("review_entry_id"):
            # Automatic entry is idempotent; failed/conflict work needs an
            # explicit retry, after the source has been repaired and published.
            return public_job(jobs[0])
        return self.enqueue_merge(task_id, actor="system")

    def enqueue_merge(self, task_id: str, *, actor: str = "muse",
                      retry_of_id: int | None = None,
                      source_sha: str | None = None) -> dict[str, Any]:
        with self.db.transaction() as c:
            task = self._get(task_id)
            if not final_code_review(task):
                raise ValueError("merge enqueue requires final in_review with a published code branch")
            if task["pr_state"] == "not_required":
                raise ValueError("merge enqueue is not applicable because the published branch has no code diff")
            source, target = task_pr_branch(task), target_base(task)
            if not valid_branch(source) or not valid_branch(target) or source == target:
                raise ValueError("merge requires distinct, valid source and target branch names")
            if source_sha is not None and (len(source_sha) not in {40, 64}
                                           or any(c not in "0123456789abcdef" for c in source_sha)):
                raise ValueError("source_sha must be a full lowercase Git object ID")
            active = c.execute("SELECT id FROM merge_jobs WHERE task_id=? AND status IN (?,?,?,?)",
                               (task_id, *ACTIVE)).fetchone()
            if active:
                return public_job(self.db.get_merge_job(active["id"]))
            jobs = self.db.list_merge_jobs(task_id, limit=1)
            previous = jobs[0] if jobs else None
            expected_source = source_sha or task["artifacts"].get("commit_sha")
            if retry_of_id is not None:
                if not previous or previous["id"] != retry_of_id or previous["status"] not in {"failed", "conflict"}:
                    raise ValueError("only the latest failed/conflict merge job can be retried")
            elif previous and previous["review_entry_id"] == task.get("review_entry_id"):
                if previous["status"] not in {"failed", "conflict"} or previous.get("source_sha") == expected_source:
                    return public_job(previous)
                retry_of_id = previous["id"]
            if retry_of_id is not None and previous and previous["status"] not in {"failed", "conflict"}:
                raise ValueError("only failed/conflict merge jobs can be retried")
            if task["pr_state"] == "merged" and retry_of_id is None:
                raise ValueError("task is already merged")
            ts = now_iso()
            cursor = c.execute(
                "INSERT INTO merge_jobs(task_id, repo, source_branch, target_branch, source_sha, "
                "review_entry_id, status, retry_of_id, created_at, updated_at) VALUES (?,?,?,?,?,?,'pending',?,?,?)",
                (task_id, task["repo"], source, target,
                 None if retry_of_id and source_sha is None else expected_source,
                 task.get("review_entry_id"), retry_of_id, ts, ts),
            )
            job_id = cursor.lastrowid
            self.db.update_task(task_id, merge_job_id=job_id, merge_status="pending", merge_commit_sha=None)
            job = self.db.get_merge_job(job_id)
            self._merge_event(job, actor)
            return public_job(job)

    def retry_merge_job(self, job_id: int, actor: str = "muse",
                        source_sha: str | None = None) -> dict[str, Any]:
        job = self.db.get_merge_job(job_id)
        if job is None:
            raise ValueError("merge job not found")
        return self.enqueue_merge(job["task_id"], actor=actor, retry_of_id=job_id,
                                  source_sha=source_sha)

    def list_merge_jobs(self, task_id: str | None = None, status: str | None = None,
                        limit: int = 50) -> list[dict[str, Any]]:
        if status is not None and status not in STATUSES:
            raise ValueError("invalid merge job status")
        if not 1 <= limit <= 100:
            raise ValueError("merge job limit must be 1..100")
        if task_id:
            self._get(task_id)
        return [public_job(job) for job in self.db.list_merge_jobs(task_id, status, limit)]

    def claim_merge_job(self, req: WorkerMergeClaimRequest) -> dict[str, Any] | None:
        if not req.repos:
            return None
        with self.db.transaction() as c:
            # Both phases are fenced by claim tokens. Read-only prechecks have a
            # short lease; merge workers renew their longer lease while Git runs.
            # Expired workers may be recovered because pushes are ordinary
            # fast-forward updates and every callback is token-fenced.
            for row in c.execute("SELECT id FROM merge_jobs WHERE status='prechecking' AND lease_expires_at<?",
                                 (now_iso(),)).fetchall():
                job = self.db.update_merge_job(row["id"], status="pending", worker_id=None,
                                               claim_token=None, lease_expires_at=None)
                self._merge_event(job)
            for row in c.execute("SELECT id FROM merge_jobs WHERE status='running' AND lease_expires_at<?",
                                 (now_iso(),)).fetchall():
                job = self.db.update_merge_job(row["id"], status="queued", worker_id=None,
                                               claim_token=None, lease_expires_at=None, error=None,
                                               finished_at=None)
                self._merge_event(job)
            state = "prechecking" if req.phase == "precheck" else "running"
            owned = c.execute("SELECT id FROM merge_jobs WHERE status=? AND worker_id=? ORDER BY id LIMIT 1",
                              (state, req.worker_id)).fetchone()
            if owned:
                job = self.db.get_merge_job(owned["id"])
                return job if job["repo"] in req.repos else None
            if req.phase == "merge" and c.execute("SELECT 1 FROM merge_jobs WHERE status='running'").fetchone():
                return None
            if req.phase == "precheck":
                marks = ",".join("?" for _ in req.repos)
                rows = c.execute(f"SELECT id FROM merge_jobs WHERE status='pending' AND repo IN ({marks}) ORDER BY id",
                                 req.repos).fetchall()
            else:
                # The earliest unfinished request must finish its precheck
                # before later requests may merge, including across repos.
                rows = c.execute("SELECT id FROM merge_jobs WHERE status IN (?,?,?,?) ORDER BY id LIMIT 1", ACTIVE).fetchall()
            for row in rows:
                job = self.db.get_merge_job(row["id"])
                if not self._current_merge(job):
                    self._fail_merge(job, "Task/review/source changed; request is no longer current")
                    continue
                if job["repo"] not in req.repos or (req.phase == "merge" and job["status"] != "queued"):
                    return None
                job = self.db.update_merge_job(
                    job["id"], status=state, worker_id=req.worker_id, claim_token=uuid4().hex,
                    lease_expires_at=iso(now_dt() + timedelta(seconds=120 if req.phase == "precheck" else 180)),
                )
                self._merge_event(job, f"worker:{req.worker_id}")
                return job
        return None

    def renew_merge_job(self, job_id: int, req: WorkerMergeLease) -> dict[str, Any]:
        with self.db.transaction():
            job = self.db.get_merge_job(job_id)
            if (job is None or job["status"] != "running" or job["worker_id"] != req.worker_id
                    or job["claim_token"] != req.claim_token):
                raise ValueError("stale or foreign merge job lease")
            renewed = self.db.update_merge_job(
                job_id, lease_expires_at=iso(now_dt() + timedelta(seconds=180)),
            )
            return public_job(renewed)

    def report_merge_job(self, job_id: int, req: WorkerMergeResult) -> dict[str, Any]:
        with self.db.transaction():
            job = self.db.get_merge_job(job_id)
            if job is None:
                raise ValueError("merge job not found")
            if job["worker_id"] != req.worker_id or job["claim_token"] != req.claim_token:
                raise ValueError("stale or foreign merge job claim")
            if job["status"] in {"queued", "succeeded", "conflict", "failed", "superseded"}:
                return public_job(job)  # lost response / repeated callback
            precheck = job["status"] == "prechecking"
            if (precheck and req.status not in {"clean", "conflict", "failed"}) or (
                    not precheck and (job["status"] != "running" or req.status not in {"succeeded", "conflict", "failed"})):
                raise ValueError("result does not match merge job phase")
            if not self._current_merge(job):
                return public_job(self._fail_merge(job, "Task/review/source changed during precheck"))
            if req.status in {"clean", "succeeded", "conflict"}:
                if not req.source_sha or not req.target_sha or (job["source_sha"] and job["source_sha"] != req.source_sha):
                    raise ValueError("merge result requires the pinned source and target SHA")
            if req.status == "succeeded" and not req.merge_commit_sha:
                raise ValueError("successful merge requires merge_commit_sha")
            if req.status == "failed" and not req.error:
                raise ValueError("failed merge requires a reason")
            status = "queued" if req.status == "clean" else req.status
            fields = dict(status=status, error=req.error, lease_expires_at=None,
                          finished_at=None if status == "queued" else now_iso())
            if req.source_sha:
                fields["source_sha"] = req.source_sha
            if req.target_sha:
                fields["target_sha"] = req.target_sha
            if precheck or req.status == "conflict":
                fields["precheck"] = {"status": req.status, "source_sha": req.source_sha,
                                      "target_sha": req.target_sha, "conflict_files": req.conflict_files,
                                      "error": req.error, "checked_at": now_iso()}
            if req.merge_commit_sha:
                fields["merge_commit_sha"] = req.merge_commit_sha
            job = self.db.update_merge_job(job_id, **fields)
            if precheck and req.status == "clean":
                task = self._get(job["task_id"])
                artifacts = {**task["artifacts"], "commit_sha": req.source_sha, "pushed": True}
                self.db.update_task(task["id"], artifacts=artifacts)
            self._merge_event(job, f"worker:{req.worker_id}")
            if status == "succeeded":
                task = self._get(job["task_id"])
                self.db.update_task(task["id"], pr_state="merged")
                if task["pr_state"] != "merged":
                    self.db.add_event(task["id"], "system", "pr_merged",
                                      f"Merge queue verified published merge {req.merge_commit_sha}",
                                      {"merge_job_id": job_id, "merge_commit_sha": req.merge_commit_sha})
            return public_job(job)
