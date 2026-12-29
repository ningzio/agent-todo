"""Git worktree & independent feature-branch manager for AgentTodo workers."""

from __future__ import annotations

import asyncio
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from shared.models import PushCheckpoint
from shared.requirement_graph import GraphCodeDelivery, graph_attempt_branch, graph_node_slug
from shared.workflows import development_task_stage, task_stage


class WorktreeError(RuntimeError):
    """Raised on repo allowlist violations or git worktree failures."""


class FinalizePushError(WorktreeError):
    """A completed checkout could not be verified on origin."""

    def __init__(self, checkpoint: PushCheckpoint, artifacts: dict[str, Any]) -> None:
        self.checkpoint = checkpoint
        self.artifacts = artifacts
        super().__init__(
            f"finalize_push_failed: branch={checkpoint.branch_name}; "
            f"local_sha={checkpoint.local_sha}; {checkpoint.error}"
        )


@dataclass
class WorktreeHandle:
    workdir: Path
    repo_path: Path | None
    branch_name: str | None
    is_git: bool
    output_dir: Path | None = None
    non_code_input_head: str | None = None


def is_strictly_readonly(task: dict[str, Any], handle: WorktreeHandle) -> bool:
    """True only when the executor must not write files anywhere (e.g. repo review)."""
    if task.get("permission_mode") != "readonly":
        return False
    if (
        not handle.is_git
        or handle.output_dir is not None
        or task.get("current_stage") == "research"
    ):
        return False
    return True


def is_readonly_graph_repo(task: dict[str, Any], handle: WorktreeHandle) -> bool:
    """Whether this graph attempt's repository checkout must stay read-only."""
    return bool(
        task.get("_graph_execution")
        and task.get("permission_mode") == "readonly"
        and handle.is_git
        and handle.repo_path is not None
    )


def has_isolated_graph_output(task: dict[str, Any], handle: WorktreeHandle) -> bool:
    """Whether a graph output directory is disjoint from its source checkout."""
    if not is_readonly_graph_repo(task, handle) or handle.output_dir is None:
        return False
    output_dir = handle.output_dir.resolve()
    protected_roots = [handle.workdir.resolve()]
    if handle.repo_path is not None:
        protected_roots.append(handle.repo_path.resolve())
    return all(
        output_dir != root
        and not output_dir.is_relative_to(root)
        and not root.is_relative_to(output_dir)
        for root in protected_roots
    )


def collect_output_files(output_dir: Path) -> list[str]:
    """Return sorted absolute paths of regular non-hidden files under output_dir."""
    if not output_dir.exists() or not output_dir.is_dir():
        return []
    files: list[str] = []
    for path in output_dir.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(output_dir)
        if any(part.startswith(".") for part in rel.parts):
            continue
        files.append(str(path.resolve()))
    files.sort()
    return files


class WorktreeManager:
    def __init__(
        self,
        repos: dict[str, str],
        worktree_root: str | Path,
        scratch_root: str | Path,
        auto_push: bool = True,
        auto_commit: bool = True,
    ) -> None:
        self.repos = {k: Path(v).expanduser().resolve() for k, v in repos.items()}
        self.worktree_root = Path(worktree_root).expanduser().resolve()
        self.scratch_root = Path(scratch_root).expanduser().resolve()
        self.auto_push = auto_push
        self.auto_commit = auto_commit

    # ------------------------------------------------------------ git helpers

    async def _git(
        self, cwd: Path, *args: str, check: bool = True
    ) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            "git",
            *args,
            cwd=str(cwd),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out_b, err_b = await proc.communicate()
        out = out_b.decode(errors="replace").strip()
        err = err_b.decode(errors="replace").strip()
        rc = proc.returncode if proc.returncode is not None else 1
        if check and rc != 0:
            raise WorktreeError(f"git {' '.join(args)} failed ({rc}): {err or out}")
        return rc, out, err

    async def _ref_exists(self, repo_path: Path, ref: str) -> bool:
        rc, _, _ = await self._git(
            repo_path, "rev-parse", "--verify", "--quiet", ref, check=False
        )
        return rc == 0

    async def _has_origin(self, repo_path: Path) -> bool:
        rc, _, _ = await self._git(
            repo_path, "remote", "get-url", "origin", check=False
        )
        return rc == 0

    async def _fetch_origin(self, repo_path: Path) -> bool:
        if not await self._has_origin(repo_path):
            return False
        await self._git(repo_path, "fetch", "origin", "--prune", check=False)
        return True

    async def _resolve_base_ref(
        self, repo_path: Path, base_branch: str | None
    ) -> str:
        candidates: list[str] = []
        if base_branch:
            candidates.extend([f"origin/{base_branch}", base_branch])
        candidates.extend(["origin/main", "main", "origin/master", "master", "HEAD"])
        for ref in candidates:
            if await self._ref_exists(repo_path, ref):
                return ref
        raise WorktreeError(f"cannot resolve any base ref in {repo_path}")

    async def _published_task_ref(
        self, repo_path: Path, task: dict[str, Any], branch_name: str
    ) -> str:
        """Resolve a freshly fetched task branch to the submitted commit."""
        remote_ref = f"refs/remotes/origin/{branch_name}"
        label = f"origin/{branch_name}"
        context = f"cannot prepare {task['id']} {task.get('current_stage')}: published branch {label}"
        if not await self._has_origin(repo_path):
            raise WorktreeError(f"{context} is unavailable (no origin remote); publish it before retrying")
        # Fetch the exact branch, including on clones with a restricted refspec.
        # A failed fetch must never authorize a cached or local branch checkout.
        rc, out, err = await self._git(
            repo_path, "fetch", "--no-tags", "origin",
            f"refs/heads/{branch_name}:{remote_ref}", check=False,
        )
        if rc != 0:
            raise WorktreeError(
                f"{context} could not be fetched ({rc}): {err or out}; "
                "publish it before retrying"
            )
        _, sha, _ = await self._git(repo_path, "rev-parse", "--verify", f"{remote_ref}^{{commit}}")
        expected = (task.get("artifacts") or {}).get("commit_sha")
        if not expected:
            dev_stage = development_task_stage(task).name if task.get("plan") else (
                "develop" if task.get("workflow_type") == "design_first" else "dev"
            )
            expected = ((task.get("session_refs") or {}).get(dev_stage) or {}).get("commit_sha")
        if expected and sha != expected:
            raise WorktreeError(
                f"{context} is at {sha}, expected commit {expected}; "
                "publish the expected commit before retrying"
            )
        # Pin checkout to the verified object even if another stage fetches later.
        return sha

    async def _auto_commit_warnings(
        self, handle: WorktreeHandle, status: str, base_ref: str
    ) -> list[str]:
        """Flag untracked task evidence, except in existing static asset trees."""
        suspicious: list[Path] = []
        entries = iter(status.split("\0"))
        for entry in entries:
            if entry.startswith("?? "):
                path = Path(entry[3:])
                name = path.name.lower()
                if (
                    path.suffix.lower() in {".png", ".jpg", ".jpeg", ".gif", ".webp"}
                    or ("report" in name and path.suffix.lower() == ".md")
                    or "screenshot" in name
                ):
                    suspicious.append(path)
            elif "R" in entry[:2] or "C" in entry[:2]:
                # Porcelain -z renames/copies have a second (source) pathname.
                next(entries, None)
        if not suspicious:
            return []

        _, tracked, _ = await self._git(
            handle.workdir, "ls-tree", "-r", "--name-only", "-z", base_ref
        )
        static_dirs: set[Path] = set()
        for filename in tracked.split("\0"):
            parts = Path(filename).parts
            for i, part in enumerate(parts[:-1]):
                if part.lower() in {"assets", "static", "public", "images", "img"}:
                    static_dirs.add(Path(*parts[: i + 1]))
        output_dir = handle.output_dir or self.scratch_root
        return [
            f"Auto-commit includes suspected task artifact {str(path)!r}; "
            f"save task evidence in {output_dir} and register output_files instead."
            for path in suspicious
            if not any(path.is_relative_to(root) for root in static_dirs)
        ]

    # ------------------------------------------------------------ lifecycle

    async def prepare(self, task: dict[str, Any]) -> WorktreeHandle:
        tid = task["id"]
        graph_execution = task.get("_graph_execution")
        workspace_policy = (graph_execution or {}).get("workspace_policy", "auto")
        code_input = (graph_execution or {}).get("code_input")
        graph_node = str((graph_execution or {}).get("node_id") or "")
        graph_attempt = str((graph_execution or {}).get("attempt_id") or "")
        graph_scope = None
        graph_worktree_name = None
        if graph_execution:
            if not graph_node or not graph_attempt:
                raise WorktreeError("graph worktree requires both node_id and attempt_id")
            node_slug = graph_node_slug(graph_node)
            graph_scope = Path("nodes") / node_slug / graph_attempt
            graph_worktree_name = f"{tid}-node-{node_slug}-{graph_attempt}"
        try:
            policy = task_stage(task) if task.get("plan") else None
        except KeyError:
            # Cleanup and older worker callers may inspect a detached artifact
            # by a historical stage not present in the task's enabled snapshot.
            policy = None
        stage_output = bool(graph_execution) or task.get("workflow_type") == "design_first" or bool(policy and policy.output_scope == "stage")
        repo_name = task.get("repo")
        if repo_name and repo_name not in self.repos:
            raise WorktreeError(f"repo {repo_name!r} is not in worker allowlist")
        refs = (graph_execution or {}).get("upstream_artifacts", [])
        if graph_execution:
            if (not isinstance(refs, list)
                    or ((code_input == "inherit" or isinstance(code_input, dict)) and not refs)):
                raise WorktreeError("missing frozen upstream code delivery")
            if (refs or workspace_policy == "isolated_checkout") and not repo_name:
                raise WorktreeError("code input requires a repository")
            if refs and (code_input == "none" or (
                code_input == "task_base" and not graph_execution.get("child_requirement")
            )):
                raise WorktreeError("frozen code delivery conflicts with the Node's input policy")
            if workspace_policy == "none" or code_input == "none":
                repo_name = None
        if not repo_name:
            workdir = self.scratch_root / tid
            if graph_scope is not None:
                workdir /= graph_scope
            if stage_output:
                if graph_scope is None:
                    workdir /= task.get("current_stage") or "design"
            workdir.mkdir(parents=True, exist_ok=True)
            return WorktreeHandle(
                workdir=workdir,
                repo_path=None,
                branch_name=None,
                is_git=False,
                output_dir=workdir,
            )

        repo_path = self.repos[repo_name]
        if not repo_path.exists():
            raise WorktreeError(f"repo path does not exist: {repo_path}")

        branch_name = (
            graph_attempt_branch(tid, graph_node, graph_attempt) if graph_scope is not None
            else f"agent/{tid}"
        )
        stage = task.get("current_stage") or "execute"
        readonly = task.get("permission_mode") == "readonly"
        base_branch = task.get("base_branch")

        graph_upstream_ref = None
        if refs:
            graph_upstream_ref = await self._fetch_graph_delivery(repo_path, tid, repo_name, refs)
            has_origin = True
        else:
            has_origin = await self._fetch_origin(repo_path)
        task_branch = graph_scope is None and readonly and (
            policy.workspace_ref == "task_branch" if policy else stage == "review"
        )
        if task_branch:
            target_ref = await self._published_task_ref(repo_path, task, branch_name)
        elif readonly:
            target_ref = graph_upstream_ref or await self._resolve_base_ref(repo_path, base_branch)

        if readonly:
            workdir = self.worktree_root / repo_name / (
                graph_worktree_name if graph_worktree_name is not None else f"{tid}-{stage}"
            )
            workdir.parent.mkdir(parents=True, exist_ok=True)
            if workdir.exists():
                await self._git(
                    repo_path, "worktree", "remove", "--force", str(workdir), check=False
                )
                shutil.rmtree(workdir, ignore_errors=True)
            await self._git(repo_path, "worktree", "prune", check=False)

            await self._git(
                repo_path, "worktree", "add", "--detach", str(workdir), target_ref
            )
            output_dir: Path | None = None
            if graph_scope is not None or stage in {"research", "design"} or (policy and policy.output_scope == "stage"):
                output_dir = self.scratch_root / tid
                if graph_scope is not None:
                    output_dir /= graph_scope
                elif stage_output:
                    output_dir /= stage
                output_dir.mkdir(parents=True, exist_ok=True)
            return WorktreeHandle(
                workdir=workdir,
                repo_path=repo_path,
                branch_name=branch_name if task_branch else None,
                is_git=True,
                output_dir=output_dir,
            )

        # Write stage: dedicated feature branch agent/<task_id>
        workdir = self.worktree_root / repo_name / (
            graph_worktree_name if graph_worktree_name is not None else tid
        )
        workdir.parent.mkdir(parents=True, exist_ok=True)
        output_dir = self.scratch_root / tid
        if graph_scope is not None:
            output_dir /= graph_scope
        elif stage_output:
            output_dir /= stage
        output_dir.mkdir(parents=True, exist_ok=True)

        if workdir.exists() and (workdir / ".git").exists():
            return WorktreeHandle(
                workdir=workdir,
                repo_path=repo_path,
                branch_name=branch_name,
                is_git=True,
                output_dir=output_dir,
            )

        if workdir.exists():
            shutil.rmtree(workdir, ignore_errors=True)
        await self._git(repo_path, "worktree", "prune", check=False)

        remote_branch = f"origin/{branch_name}"
        if has_origin and await self._ref_exists(repo_path, remote_branch):
            await self._git(
                repo_path,
                "worktree",
                "add",
                "-B",
                branch_name,
                str(workdir),
                remote_branch,
            )
        elif await self._ref_exists(repo_path, branch_name):
            await self._git(
                repo_path, "worktree", "add", str(workdir), branch_name
            )
        else:
            base_ref = graph_upstream_ref or await self._resolve_base_ref(repo_path, base_branch)
            await self._git(
                repo_path,
                "worktree",
                "add",
                "-b",
                branch_name,
                str(workdir),
                base_ref,
            )

        return WorktreeHandle(
            workdir=workdir,
            repo_path=repo_path,
            branch_name=branch_name,
            is_git=True,
            output_dir=output_dir,
        )

    async def _fetch_graph_delivery(
        self, repo_path: Path, task_id: str, repo: str, refs: list[dict[str, Any]],
    ) -> str:
        """Resolve only verified origin branches, even on a restricted or warm clone."""
        try:
            deliveries = [GraphCodeDelivery.model_validate(ref) for ref in refs]
            for item in deliveries:
                item.check_owner(task_id, repo)
        except ValueError as exc:
            raise WorktreeError("invalid upstream repository or delivery identity") from exc
        if len({item.commit_sha for item in deliveries}) != 1:
            raise WorktreeError("upstream code deliveries must identify one commit")
        if not await self._has_origin(repo_path):
            raise WorktreeError("cannot verify graph delivery without the configured origin remote")
        for item in deliveries:
            branch = item.branch_name
            await self._git(repo_path, "check-ref-format", f"refs/heads/{branch}")
            remote_ref = f"refs/remotes/origin/{branch}"
            await self._git(
                repo_path, "fetch", "--no-tags", "origin", f"refs/heads/{branch}:{remote_ref}",
            )
            _, actual, _ = await self._git(repo_path, "rev-parse", "--verify", f"{remote_ref}^{{commit}}")
            if actual != item.commit_sha:
                raise WorktreeError(
                    f"upstream branch {branch} is at {actual}, expected delivery SHA {item.commit_sha}"
                )
        return deliveries[0].commit_sha

    async def verify_code_input_head(self, handle: WorktreeHandle, expected_sha: str | None) -> str:
        """Check the actual checkout, including reused attempt directories, before launch."""
        if not handle.is_git or handle.repo_path is None:
            raise WorktreeError("code input requires a Git worktree")
        _, actual, _ = await self._git(handle.workdir, "rev-parse", "--verify", "HEAD")
        if expected_sha is not None and actual != expected_sha:
            raise WorktreeError(f"workspace HEAD {actual} does not match delivery SHA {expected_sha}")
        _, dirty, _ = await self._git(handle.workdir, "status", "--porcelain", "--untracked-files=all")
        if dirty:
            raise WorktreeError("checkout for the upstream code delivery is not clean")
        return actual

    async def publish(
        self, handle: WorktreeHandle, task: dict[str, Any], *, require_remote: bool = False
    ) -> dict[str, Any]:
        if (task.get("_graph_execution") or {}).get("code_output") == "none":
            if handle.is_git:
                if not handle.non_code_input_head:
                    raise WorktreeError("non-code Node has no frozen initial checkout HEAD")
                await self.verify_code_input_head(handle, handle.non_code_input_head)
            output_dir = handle.output_dir or (None if handle.is_git else handle.workdir)
            artifacts: dict[str, Any] = {"no_code_changes_verified": True}
            if output_dir is not None:
                files = collect_output_files(output_dir)
                if files:
                    artifacts.update({"output_dir": str(output_dir.resolve()), "output_files": files})
            return artifacts
        if not handle.is_git or handle.repo_path is None:
            output_dir = handle.output_dir or handle.workdir
            output_files = collect_output_files(output_dir)
            if output_files:
                return {
                    "output_dir": str(output_dir.resolve()),
                    "output_files": output_files,
                }
            return {}
        if task.get("permission_mode") == "readonly":
            artifacts: dict[str, Any] = {}
            if task.get("current_stage") == "review" and handle.branch_name:
                artifacts["branch_name"] = handle.branch_name
            if handle.output_dir is not None:
                output_files = collect_output_files(handle.output_dir)
                if output_files:
                    artifacts["output_dir"] = str(handle.output_dir.resolve())
                    artifacts["output_files"] = output_files
            return artifacts

        base_ref = await self._resolve_base_ref(
            handle.repo_path, task.get("base_branch")
        )
        artifacts = {"branch_name": handle.branch_name}
        auto_committed = False
        if self.auto_commit:
            _, st_out, _ = await self._git(
                handle.workdir, "status", "--porcelain=v1", "-z",
                "--untracked-files=all",
            )
            if st_out:
                warnings = await self._auto_commit_warnings(handle, st_out, base_ref)
                if warnings:
                    artifacts["auto_commit_warnings"] = warnings
                await self._git(handle.workdir, "add", "-A")
                _, name_out, _ = await self._git(
                    handle.workdir, "config", "--get", "user.name", check=False
                )
                _, email_out, _ = await self._git(
                    handle.workdir, "config", "--get", "user.email", check=False
                )
                commit_args: list[str] = []
                if not name_out:
                    commit_args.extend(["-c", "user.name=AgentTodo"])
                if not email_out:
                    commit_args.extend(["-c", "user.email=agent-todo@local"])
                stage = task.get("current_stage") or "execute"
                commit_args.extend(
                    ["commit", "-m", f"chore({task['id']}): auto-commit {stage} changes"]
                )
                await self._git(handle.workdir, *commit_args)
                auto_committed = True

        rc, sha, _ = await self._git(handle.workdir, "rev-parse", "HEAD", check=False)
        if rc != 0 or not sha:
            if require_remote and handle.branch_name:
                raise FinalizePushError(PushCheckpoint(
                    branch_name=handle.branch_name, error="cannot read local HEAD",
                ), {**artifacts, "auto_committed": auto_committed, "pushed": False})
            return {**artifacts, "auto_committed": auto_committed}

        graph = task.get("_graph_execution") or {}
        if graph.get("observed_head"):
            rc, _, _ = await self._git(
                handle.workdir, "merge-base", "--is-ancestor", graph["observed_head"], sha,
                check=False,
            )
            if rc:
                raise WorktreeError("publication discarded the pinned graph input")
        changed_files: list[str] = []
        rc_diff, diff_out, _ = await self._git(
            handle.workdir,
            "diff",
            "--name-only",
            f"{base_ref}...HEAD",
            check=False,
        )
        if rc_diff == 0 and diff_out:
            changed_files = [line for line in diff_out.splitlines() if line.strip()]
        else:
            rc_tree, tree_out, _ = await self._git(
                handle.workdir,
                "diff-tree",
                "--no-commit-id",
                "--name-only",
                "-r",
                "HEAD",
                check=False,
            )
            if rc_tree == 0 and tree_out:
                changed_files = [
                    line for line in tree_out.splitlines() if line.strip()
                ]

        artifacts.update({
            "commit_sha": sha,
            "changed_files": changed_files,
            "auto_committed": auto_committed,
            "pushed": False,
        })
        if handle.output_dir is not None:
            output_files = collect_output_files(handle.output_dir)
            if output_files:
                artifacts["output_dir"] = str(handle.output_dir.resolve())
                artifacts["output_files"] = output_files
        if require_remote and handle.branch_name:
            # Finalization is mandatory even when optional auto-push is disabled.
            checkpoint = await self.verify_pushed_head(handle, sha)
            artifacts["push_checkpoint"] = checkpoint.model_dump()
            artifacts["pushed"] = checkpoint.verified
            if not checkpoint.verified:
                raise FinalizePushError(checkpoint, artifacts)
            # The pinned-SHA push above cannot set an upstream itself. Preserve
            # publish's branch tracking rather than leaving it on origin/main.
            await self._git(
                handle.workdir, "branch", "--set-upstream-to",
                f"origin/{handle.branch_name}", handle.branch_name, check=False,
            )
        elif self.auto_push and handle.branch_name and await self._has_origin(handle.workdir):
            await self._git(
                handle.workdir, "push", "-u", "origin", handle.branch_name
            )
            artifacts["pushed"] = True
        return artifacts

    async def verify_pushed_head(
        self, handle: WorktreeHandle, local_sha: str
    ) -> PushCheckpoint:
        """Read origin directly, repair once without force, then read it again."""
        assert handle.branch_name is not None
        checkpoint = PushCheckpoint(branch_name=handle.branch_name, local_sha=local_sha)
        ref = f"refs/heads/{handle.branch_name}"

        async def read_remote() -> int:
            rc, out, _ = await self._git(
                handle.workdir, "ls-remote", "--heads", "origin", ref, check=False
            )
            checkpoint.remote_sha = next(
                (fields[0] for line in out.splitlines()
                 if len(fields := line.split()) == 2 and fields[1] == ref),
                None,
            ) if rc == 0 else None
            return rc

        rc = await read_remote()
        if rc != 0 or checkpoint.remote_sha != local_sha:
            # Pin the source commit, so a moving local ref cannot publish some
            # other commit and accidentally satisfy the checkpoint.
            rc, _, _ = await self._git(
                handle.workdir, "push", "origin", f"{local_sha}:{ref}", check=False
            )
            if rc != 0:
                checkpoint.error = f"git push failed (exit_code={rc})"
                return checkpoint
            rc = await read_remote()
            if rc != 0:
                checkpoint.error = f"git ls-remote failed after push (exit_code={rc})"
                return checkpoint
        rc, head, _ = await self._git(handle.workdir, "rev-parse", "HEAD", check=False)
        if rc != 0 or head != local_sha:
            checkpoint.error = "local HEAD changed or could not be read during push checkpoint"
        elif checkpoint.remote_sha != local_sha:
            checkpoint.error = "remote branch is missing or SHA differs after push"
        return checkpoint

    async def cleanup(self, handle: WorktreeHandle) -> None:
        if not handle.is_git or handle.repo_path is None:
            return
        if handle.workdir.exists():
            await self._git(
                handle.repo_path,
                "worktree",
                "remove",
                "--force",
                str(handle.workdir),
                check=False,
            )
            shutil.rmtree(handle.workdir, ignore_errors=True)
        await self._git(handle.repo_path, "worktree", "prune", check=False)
