"""Owner-side terminal cleanup. Remote preservation is acknowledged before deletion."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import logging
import os
import re
import shutil
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from shared.storage import task_directory_name, tree_bytes

from .cleanup import WorkerArtifactCleaner
from .merger import MergeCoordinator

log = logging.getLogger("agent_todo.worker.cleanup")


def disk_report(config) -> list[dict[str, Any]]:
    result, devices = [], set()
    for configured in (config.worktree_root, config.scratch_root):
        path = Path(configured).expanduser()
        while not path.exists():
            path = path.parent
        device = path.stat().st_dev
        if device in devices:
            continue
        devices.add(device)
        usage = shutil.disk_usage(path)
        percent = round(usage.used / usage.total * 100, 2)
        warning = percent >= config.disk_warning_percent
        result.append({"path": str(path), "total_bytes": usage.total, "used_bytes": usage.used,
                       "free_bytes": usage.free, "used_percent": percent,
                       "warning_percent": config.disk_warning_percent, "warning": warning})
        if warning:
            log.warning("disk usage %.2f%% >= %.2f%% at %s; %d bytes free",
                        percent, config.disk_warning_percent, path, usage.free)
    return result


def assert_scratch_disposable(path: Path, *, linked_worktree: bool = False) -> None:
    # Scratch may contain independently cloned repos or linked worktrees. They
    # need their own Git preservation review; never recurse through them blindly.
    for parent, dirs, files in os.walk(path, followlinks=False):
        directory = Path(parent)
        git_marker = ".git" in dirs or ".git" in files
        nested_git = git_marker and (directory != path or not linked_worktree)
        bare_git = {"HEAD", "objects", "refs"} <= set(dirs + files)
        if nested_git or bare_git:
            raise ValueError(f"nested repository requires separate preservation: {directory}")
    assert_not_in_use(path)


def assert_not_in_use(path: Path) -> None:
    """Fail closed for a process cwd or open descriptor inside the product on Linux."""
    proc = Path("/proc")
    if not proc.is_dir():
        return
    for process in proc.iterdir():
        if not process.name.isdecimal():
            continue
        try:
            links = [process / "cwd", *list((process / "fd").iterdir())]
        except (PermissionError, FileNotFoundError, ProcessLookupError):
            continue
        for link in links:
            try:
                target = Path(os.readlink(link))
            except (PermissionError, FileNotFoundError, ProcessLookupError, OSError):
                continue
            if target == path or target.is_relative_to(path):
                raise ValueError(f"artifact is still in use by process {process.name}: {path}")


class TerminalArtifactCleaner(WorkerArtifactCleaner):
    def __init__(self, config, hub):
        super().__init__(config, hub)
        # Reuse the bounded, cancellable Git runner. It kills and reaps children
        # before the host lock can be released on timeout or daemon shutdown.
        self.git_runner = MergeCoordinator(self.manager.repos, config.worktree_root, hub, config.worker_id)

    async def _git(self, path: Path, *args: str, check: bool = True) -> tuple[int, str]:
        rc, output = await self.git_runner._git(path, *args, check=check)
        return rc, output.strip()

    async def _registered_worktrees(self, repo: Path) -> str:
        _, output = await self._git(repo, "worktree", "list", "--porcelain", "-z")
        return output

    async def remote_head(self, repo: Path, branch: str) -> str:
        _, output = await self._git(repo, "ls-remote", "--exit-code", "origin", f"refs/heads/{branch}")
        rows = [line.split() for line in output.splitlines()]
        exact = [row[0] for row in rows if len(row) == 2 and row[1] == f"refs/heads/{branch}"]
        if len(exact) != 1:
            raise ValueError("cannot identify exact remote cleanup ref")
        return exact[0]

    @contextmanager
    def host_lock(self):
        root = self.manager.worktree_root
        root.mkdir(parents=True, exist_ok=True)
        name = hashlib.sha256(self.config.worker_id.encode()).hexdigest()[:24]
        with (root / f".cleanup-{name}.lock").open("a") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                # A daemon killed with SIGKILL cannot reap its Git subprocess.
                # Let Git inherit the flock fd so restart recovery waits for
                # that child to finish too, even after the parent disappears.
                self.git_runner.git_pass_fds = (lock.fileno(),)
                yield True
            finally:
                self.git_runner.git_pass_fds = ()
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    async def products(self, task: dict[str, Any]) -> list[dict[str, Any]]:
        tid = task_directory_name(task["id"])
        products = []
        repo = task.get("repo")
        if repo in self.manager.repos:
            parent = self.manager.worktree_root / repo
            # Custom configured stage names also get detached worktrees.
            for path in sorted(parent.glob(f"{tid}*")):
                if path.name == tid or path.name.startswith(f"{tid}-"):
                    products.append(await self._describe(tid, {"kind": "worktree", "path": str(path), "repo": repo}))
        scratch = self.manager.scratch_root / tid
        if scratch.exists() or scratch.is_symlink():
            products.append(await self._describe(tid, {"kind": "scratch", "path": str(scratch)}))
        return products

    async def preserve(self, tid: str, task: dict[str, Any], product: dict[str, Any]) -> dict[str, str]:
        path, repo = Path(product["path"]), self.manager.repos[product["repo"]]
        _, branch = await self._git(path, "symbolic-ref", "--quiet", "--short", "HEAD", check=False)
        _, status = await self._git(path, "status", "--porcelain=v1", "--untracked-files=all")
        if branch:
            graph_branch = re.fullmatch(
                rf"agent/{re.escape(tid)}/nodes/[A-Za-z0-9_-]+/[0-9a-f]{{32}}", branch,
            )
            if branch != f"agent/{tid}" and graph_branch is None:
                raise ValueError("unexpected cleanup branch")
            if status:
                # Same write-stage auto-commit contract as publish(), with hooks
                # disabled by the cleanup Git runner; ignored files stay ignored.
                await self._git(path, "add", "-A")
                await self._git(path, "-c", "user.name=AgentTodo", "-c", "user.email=agent-todo@local",
                                "commit", "-m", f"wip({tid}): pre-cleanup snapshot")
        elif status:
            raise ValueError(f"dirty detached worktree requires manual preservation: {path}")
        _, sha = await self._git(path, "rev-parse", "HEAD")
        base = task.get("base_branch") or "main"
        await self._git(repo, "check-ref-format", f"refs/heads/{base}")
        # Pin the advertised SHA before fetching. Other task preparation/merge
        # loops share this clone and may overwrite FETCH_HEAD concurrently.
        base_sha = await self.remote_head(repo, base)
        await self._git(repo, "fetch", "--no-tags", "origin", base_sha)
        merged, _ = await self._git(repo, "merge-base", "--is-ancestor", sha, base_sha, check=False)
        if merged not in (0, 1):
            raise ValueError("cannot verify Git ancestry")
        if merged == 0 and task["status"] == "done":
            return {"repo": product["repo"], "head_sha": sha, "merged_into_sha": base_sha, "disposition": "merged"}
        if not branch:
            graph_marker = f"{tid}-node-"
            if path.name.startswith(graph_marker):
                scope = path.name[len(graph_marker):]
                node_slug, separator, attempt_id = scope.rpartition("-")
                if not separator or not node_slug or not attempt_id:
                    raise ValueError("cannot identify detached graph attempt worktree")
                branch = f"agent/{tid}/nodes/{node_slug}/{attempt_id}"
                _, advertised = await self._git(
                    repo, "ls-remote", "--heads", "origin", f"refs/heads/{branch}"
                )
                if not advertised:
                    await self._git(repo, "push", "origin", f"{sha}:refs/heads/{branch}")
                remote = await self.remote_head(repo, branch)
                await self._git(repo, "fetch", "--no-tags", "origin", remote)
                contains, _ = await self._git(repo, "merge-base", "--is-ancestor", sha, remote, check=False)
                if contains != 0:
                    raise ValueError("detached graph attempt HEAD is not preserved on its attempt branch")
                return {"repo": product["repo"], "head_sha": sha,
                        "preserved_ref": f"refs/heads/{branch}", "disposition": "preserved"}
            # A detached review of an unmerged task must already be durable in
            # the task ref; never move that branch backwards from a stale review.
            branch = f"agent/{tid}"
            _, advertised = await self._git(repo, "ls-remote", "--heads", "origin", f"refs/heads/{branch}")
            if not advertised:
                # Cancelled/failed readonly research may never have created a
                # task branch. Preserve its clean detached HEAD with a normal
                # push; an existing advanced ref cannot be overwritten.
                await self._git(repo, "push", "origin", f"{sha}:refs/heads/{branch}")
            remote = await self.remote_head(repo, branch)
            await self._git(repo, "fetch", "--no-tags", "origin", remote)
            contains, _ = await self._git(repo, "merge-base", "--is-ancestor", sha, remote, check=False)
            if contains != 0:
                raise ValueError("detached worktree HEAD is not preserved on the task branch")
        else:
            await self._git(repo, "push", "origin", f"{sha}:refs/heads/{branch}")
            _, remote = await self._git(repo, "ls-remote", "--exit-code", "origin", f"refs/heads/{branch}")
            if remote.split()[0] != sha:
                raise ValueError("remote task branch does not match cleanup HEAD")
        return {"repo": product["repo"], "head_sha": sha, "preserved_ref": f"refs/heads/{branch}",
                "disposition": "preserved"}

    async def clean_task(self, task: dict[str, Any]) -> dict[str, Any]:
        tid = task["id"]
        reservation = await self.hub.begin_cleanup(tid, worker_id=self.config.worker_id,
                                                   finished_at=task["finished_at"], lifecycle=True)
        removed, errors = [], []
        try:
            products = await self.products(task)
            # Validate all products and preserve all code before deleting any.
            # This also blocks a scratch with nested repos from partial removal.
            refs = []
            for product in products:
                path = Path(product["path"])
                assert_scratch_disposable(path, linked_worktree=product["kind"] == "worktree")
            preserved_heads = {}
            for product in products:
                if product["kind"] == "worktree":
                    ref = await self.preserve(tid, task, product)
                    refs.append(ref)
                    preserved_heads[product["path"]] = ref["head_sha"]
            await self.hub.preserve_cleanup(tid, worker_id=self.config.worker_id,
                                            reservation_id=reservation, refs=refs)
            for product in products:
                path = Path(product["path"])
                # Recheck registration/branch/path safety immediately before deletion.
                await self._describe(tid, product)
                assert_not_in_use(path)
                if product["kind"] == "worktree":
                    _, head = await self._git(path, "rev-parse", "HEAD")
                    _, status = await self._git(path, "status", "--porcelain=v1", "--untracked-files=all")
                    if head != preserved_heads[product["path"]] or status:
                        raise ValueError("worktree changed after remote preservation; retry without deleting")
                try:
                    if product["kind"] == "worktree":
                        await self._git(self.manager.repos[product["repo"]], "worktree", "remove", "--force", str(path))
                    else:
                        shutil.rmtree(path)
                finally:
                    removed.append({**product, "removed": not path.exists(),
                                    "released_bytes": max(0, product["estimated_bytes"] - tree_bytes(path))})
        except Exception as exc:
            errors.append(str(exc))
            log.warning("task %s cleanup will retry: %s", tid, exc)
        # Cancellation deliberately retains the reservation. The next daemon
        # holding this host lock can recover it after Git children have stopped.
        report = {"task_id": tid, "removed": removed, "errors": errors,
                  "released_bytes": sum(p["released_bytes"] for p in removed), "disk": disk_report(self.config)}
        await self.hub.finish_cleanup(tid, worker_id=self.config.worker_id, reservation_id=reservation,
                                      **{k: report[k] for k in ("removed", "errors", "released_bytes", "disk")})
        return report

    async def run_once(self, running: dict | set[str],
                       graph_claims: dict[str, dict[str, Any]] | None = None) -> list[dict[str, Any]]:
        with self.host_lock() as acquired:
            if not acquired:
                return []
            candidates = await self.hub.lifecycle_candidates(self.config.worker_id)
            results = []
            for task in candidates["tasks"]:
                if len(results) >= self.config.cleanup_batch_size:
                    break
                # Graph executions are keyed by attempt, not task. A cancelled
                # task can still have a local process winding down.
                if task["id"] in running or any(
                    claim["task_id"] == task["id"] for claim in (graph_claims or {}).values()
                ):
                    continue
                try:
                    results.append(await self.clean_task(task))
                except Exception:
                    log.exception("cleanup reservation/report failed for %s; files remain retryable", task["id"])
            return results

    async def run_loop(self, stop: asyncio.Event, running: dict,
                       graph_claims: dict[str, dict[str, Any]] | None = None) -> None:
        while not stop.is_set():
            try:
                await self.run_once(running, graph_claims)
            except Exception:
                log.exception("terminal cleanup loop failed; retrying next cycle")
            try:
                await asyncio.wait_for(stop.wait(), self.config.cleanup_interval_sec)
            except asyncio.TimeoutError:
                pass
