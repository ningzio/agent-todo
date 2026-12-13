"""Deterministic Git prechecks and merges in disposable, detached checkouts.

The Hub serializes mutating claims globally. A host lock also fences duplicate
worker processes with the same worker ID, including restarts after a lost reply.
No local task/main branch is checked out, reset or rewritten by this runner.
"""
from __future__ import annotations

import asyncio
import fcntl
import hashlib
import os
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from shared.models import WorkerMergeLease, WorkerMergeResult


class MergeError(RuntimeError):
    pass


class MergeCoordinator:
    def __init__(self, repos: dict[str, str | Path], root: str | Path,
                 hub, worker_id: str) -> None:
        self.repos = {name: Path(path).expanduser().resolve() for name, path in repos.items()}
        self.root = Path(root).expanduser().resolve() / ".merge-queue"
        self.hub = hub
        self.worker_id = worker_id
        self._locks = {phase: asyncio.Lock() for phase in ("precheck", "merge")}

    @asynccontextmanager
    async def _host_lock(self, phase: str):
        self.root.mkdir(parents=True, exist_ok=True)
        name = hashlib.sha256(self.worker_id.encode()).hexdigest()[:24]
        with (self.root / f"{name}-{phase}.lock").open("a") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                yield True
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    async def _git(self, cwd: Path, *args: str, check: bool = True) -> tuple[int, str]:
        env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_MERGE_AUTOEDIT": "no"}
        # Inherit SSH credentials, but never inherited Git-dir/worktree overrides.
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
            env.pop(key, None)
        proc = await asyncio.create_subprocess_exec(
            "git", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
            *args, cwd=str(cwd), env=env, start_new_session=True,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=45)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            import signal
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await proc.wait()
            raise
        result = out.decode("utf-8", errors="replace")
        if check and proc.returncode:
            # Git stderr can echo credential-bearing remote URLs. Return an
            # operation name and exit code, never its uncontrolled diagnostics.
            raise MergeError(f"git {args[0]} failed (exit {proc.returncode})")
        return proc.returncode or 0, result

    async def _init_repository(self, cwd: Path, repo_path: Path) -> None:
        """Create the isolated merge checkout with the repository SSH identity.

        Merge jobs run from a fresh temporary repository.  A remote URL alone
        is insufficient for private GitHub remotes: the allowlisted checkout
        may pin its deploy key via ``core.sshCommand``, which Git would
        otherwise never see in the temporary repository.
        """
        _, remote = await self._git(repo_path, "remote", "get-url", "origin")
        rc, ssh_command = await self._git(
            repo_path, "config", "--null", "--get", "core.sshCommand", check=False
        )
        if rc not in (0, 1):
            raise MergeError(f"git config failed (exit {rc})")
        await self._git(cwd, "init", "-q")
        await self._git(cwd, "remote", "add", "origin", remote.strip())
        if rc == 0:
            # Copy only the effective SSH command.  Other local settings (for
            # example hooks and credential helpers) must stay out of the
            # isolated merge checkout.
            await self._git(cwd, "config", "core.sshCommand", ssh_command.removesuffix("\0"))

    async def _fetch(self, cwd: Path, job: dict[str, Any]) -> tuple[str, str]:
        for key in ("source_branch", "target_branch"):
            branch = job[key]
            if not isinstance(branch, str) or branch.startswith("-"):
                raise MergeError("invalid merge branch")
            await self._git(cwd, "check-ref-format", f"refs/heads/{branch}")
        if job["source_branch"] == job["target_branch"]:
            raise MergeError("source and target branches must differ")
        await self._git(cwd, "fetch", "--no-tags", "origin",
                        f"+refs/heads/{job['source_branch']}:refs/merge-queue/source",
                        f"+refs/heads/{job['target_branch']}:refs/merge-queue/target")
        _, source = await self._git(cwd, "rev-parse", "refs/merge-queue/source^{commit}")
        _, target = await self._git(cwd, "rev-parse", "refs/merge-queue/target^{commit}")
        source, target = source.strip(), target.strip()
        if job.get("source_sha") and job["source_sha"] != source:
            raise MergeError("published source branch changed; publish its task commit and retry")
        return source, target

    async def _precheck(self, cwd: Path, source: str, target: str) -> tuple[bool, list[str]]:
        rc, out = await self._git(cwd, "merge-tree", "--write-tree", "--name-only", "-z",
                                  target, source, check=False)
        if rc not in (0, 1):
            raise MergeError(f"git merge-tree failed (exit {rc})")
        # With -z: tree NUL, one conflict path per NUL, empty NUL,
        # then informational messages. Paths may contain tabs/newlines.
        parts = out.split("\0")
        files = []
        if rc == 1:
            for part in parts[1:]:
                if not part:
                    break
                if part not in files:
                    files.append(part)
        return rc == 0, files

    async def execute(self, job: dict[str, Any]) -> WorkerMergeResult:
        result = dict(worker_id=self.worker_id, claim_token=job["claim_token"])
        if job["repo"] not in self.repos:
            return WorkerMergeResult(**result, status="failed", error="repo is not in worker allowlist")
        repo_path = self.repos[job["repo"]]
        self.root.mkdir(parents=True, exist_ok=True)
        # A private repository means reset/abort and object writes never affect
        # an agent checkout or the worker's main checkout, even during failure.
        with tempfile.TemporaryDirectory(prefix=f"job-{job['id']}-", dir=self.root) as tmp:
            cwd = Path(tmp)
            original = None
            try:
                await self._init_repository(cwd, repo_path)
                source, target = await self._fetch(cwd, job)
                original = target
                result.update(source_sha=source, target_sha=target)
                if job["status"] == "running":
                    rc, _ = await self._git(cwd, "merge-base", "--is-ancestor", source, target, check=False)
                    if rc == 0:
                        # Push succeeded before the daemon/Hub acknowledgement
                        # was lost (or an orchestrator merged externally).
                        return WorkerMergeResult(**result, status="succeeded", merge_commit_sha=target)
                clean, files = await self._precheck(cwd, source, target)
                if not clean:
                    return WorkerMergeResult(**result, status="conflict", conflict_files=files,
                                             error="merge-tree detected conflicts")
                if job["status"] == "prechecking":
                    return WorkerMergeResult(**result, status="clean")
                if job["status"] != "running":
                    raise MergeError("unsupported merge phase")
                await self._git(cwd, "checkout", "--detach", target)
                await self._git(cwd, "-c", "user.name=AgentTodo", "-c", "user.email=agent-todo@local",
                                "-c", "commit.gpgSign=false", "merge", "--no-ff", "--no-edit", source,
                                "-m", f"merge: {job['task_id']} (merge job {job['id']})")
                _, merged = await self._git(cwd, "rev-parse", "HEAD")
                merged = merged.strip()
                # Ordinary push only. A concurrently advanced target rejects
                # the push, leaving the remote untouched and the job failed.
                rc, _ = await self._git(cwd, "push", "origin",
                                       f"{merged}:refs/heads/{job['target_branch']}", check=False)
                if rc:
                    # A failed client reply may still mean the push reached
                    # origin. Reconcile via fetched ancestry before reporting.
                    await self._git(cwd, "fetch", "--no-tags", "origin",
                                    f"+refs/heads/{job['target_branch']}:refs/merge-queue/verify")
                    rc_ancestor, _ = await self._git(cwd, "merge-base", "--is-ancestor",
                                                    merged, "refs/merge-queue/verify", check=False)
                    if rc_ancestor:
                        raise MergeError("target push rejected or failed; remote target was not overwritten")
                return WorkerMergeResult(**result, status="succeeded", merge_commit_sha=merged)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if original:
                    await self._git(cwd, "merge", "--abort", check=False)
                    await self._git(cwd, "reset", "--hard", original, check=False)
                reason = str(exc) if isinstance(exc, MergeError) else f"merge operation failed ({type(exc).__name__})"
                return WorkerMergeResult(**result, status="failed", error=reason)

    async def run_once(self, phase: str) -> bool:
        if not self.repos:
            return False
        async with self._locks[phase]:
            async with self._host_lock(phase) as acquired:
                if not acquired:
                    return False
                job = await self.hub.claim_merge_job(worker_id=self.worker_id,
                                                      repos=list(self.repos), phase=phase)
                if job is None:
                    return False
                if phase == "merge":
                    execute_task = asyncio.create_task(self.execute(job))
                    lease_task = asyncio.create_task(self._renew_lease(job))
                    try:
                        done, _ = await asyncio.wait(
                            {execute_task, lease_task}, return_when=asyncio.FIRST_COMPLETED,
                        )
                        if execute_task in done:
                            result = await execute_task
                        else:
                            lease_task.result()
                            raise MergeError("merge job lease renewal stopped unexpectedly")
                    except asyncio.CancelledError:
                        execute_task.cancel()
                        await asyncio.gather(execute_task, return_exceptions=True)
                        raise
                    except Exception:
                        execute_task.cancel()
                        await asyncio.gather(execute_task, return_exceptions=True)
                        result = WorkerMergeResult(
                            worker_id=self.worker_id, claim_token=job["claim_token"],
                            status="failed", error="merge job lease could not be renewed",
                        )
                    finally:
                        lease_task.cancel()
                        await asyncio.gather(lease_task, return_exceptions=True)
                else:
                    result = await self.execute(job)
                # Retrying a lost callback reclaims the same owner/job; the Git
                # ancestry fast path recovers a push without a second merge.
                await self.hub.report_merge_job(job["id"], result)
                return True

    async def _renew_lease(self, job: dict[str, Any]) -> None:
        lease = WorkerMergeLease(worker_id=self.worker_id, claim_token=job["claim_token"])
        while True:
            await asyncio.sleep(30)
            await self.hub.renew_merge_job(job["id"], lease)

    async def run(self, phase: str, stop_event: asyncio.Event) -> None:
        import logging
        log = logging.getLogger("agent_todo.merger")
        while not stop_event.is_set():
            try:
                if await self.run_once(phase):
                    continue
            except asyncio.CancelledError:
                raise
            except Exception:
                # HTTP exception text can contain request details; don't echo it.
                log.warning("merge queue %s request failed; will reconcile on next poll", phase)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
