"""Run on each worker host; the Hub never interprets remote filesystem paths."""

from __future__ import annotations

import argparse
import asyncio
import hmac
import json
import re
import shutil
from pathlib import Path
from typing import Any

import httpx

from shared.storage import controlled_path, plan_confirmation, task_directory_name, tree_bytes

from .config import WorkerConfig, load_worker_config
from .hub_client import HubClient
from .worktree import WorktreeManager


class WorkerArtifactCleaner:
    def __init__(self, config: WorkerConfig, hub: HubClient):
        self.config = config
        self.hub = hub
        for configured_root in (config.worktree_root, config.scratch_root):
            root = Path(configured_root)
            controlled_path(root, root, outside_git=True)
        self.manager = WorktreeManager(config.repos, config.worktree_root, config.scratch_root)

    def _safe_path(self, root: Path, path: Path) -> Path:
        controlled_path(root, root, outside_git=True)
        path = controlled_path(root, path)
        if path == root or any(repo.is_relative_to(path) for repo in self.manager.repos.values()):
            raise ValueError("refusing to clean a repository checkout or storage root")
        return path

    async def _registered_worktrees(self, repo: Path) -> str:
        _, output, _ = await self.manager._git(repo, "worktree", "list", "--porcelain", "-z")
        return output

    async def _describe(self, task_id: str, product: dict[str, Any]) -> dict[str, Any]:
        root = self.manager.scratch_root if product["kind"] == "scratch" else self.manager.worktree_root
        path = self._safe_path(root, Path(product["path"]))
        if not path.is_dir():
            raise ValueError(f"artifact directory missing: {path}")
        if product["kind"] == "worktree":
            if not (path / ".git").is_file() or (path / ".git").is_symlink():
                raise ValueError(f"not a managed linked worktree: {path}")
            repo = self.manager.repos[product["repo"]]
            output = await self._registered_worktrees(repo)
            records: list[dict[str, str]] = []
            for field in output.split("\0"):
                key, _, value = field.partition(" ")
                if key == "worktree":
                    records.append({"worktree": value})
                elif key and records:
                    records[-1][key] = value
            record = next((r for r in records if r["worktree"] == str(path)), None)
            branch = record.get("branch") if record else None
            allowed_branch = branch in (None, f"refs/heads/agent/{task_id}") or bool(
                branch and re.fullmatch(
                    rf"refs/heads/agent/{re.escape(task_id)}/nodes/[A-Za-z0-9_-]+/[0-9a-f]{{32}}",
                    branch,
                )
            )
            if not record or "locked" in record or not allowed_branch:
                raise ValueError(f"worktree is unregistered, locked, or on an unexpected branch: {path}")
            if path == repo or not ("branch" in record or "detached" in record):
                raise ValueError(f"refusing to clean the primary checkout: {path}")
        else:
            controlled_path(root, path, outside_git=True)
        return {**product, "estimated_bytes": tree_bytes(path)}

    async def plan(self) -> dict[str, Any]:
        candidates = await self.hub.cleanup_candidates()
        items, errors = [], []
        for task in candidates["tasks"]:
            try:
                tid = task_directory_name(task["id"])
                products: list[dict[str, Any]] = []
                scratch = self.manager.scratch_root / tid
                if scratch.exists() or scratch.is_symlink():
                    products.append({"kind": "scratch", "path": str(scratch)})
                repo = task.get("repo")
                if repo in self.manager.repos:
                    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", repo):
                        raise ValueError("unsafe repository name in worker allowlist")
                    parent = self.manager.worktree_root / repo
                    paths = {
                        parent / f"{tid}{suffix}"
                        for suffix in ("", "-review", "-research", "-design")
                    }
                    paths.update(parent.glob(f"{tid}-node-*"))
                    for path in sorted(paths):
                        if path.exists() or path.is_symlink():
                            products.append({"kind": "worktree", "path": str(path), "repo": repo})
                described = []
                for product in products:
                    described.append(await self._describe(tid, product))
                if described:
                    items.append({"task_id": tid, "status": task["status"],
                                  "finished_at": task["finished_at"], "products": described})
            except (ValueError, RuntimeError, OSError) as exc:
                errors.append({"task_id": task["id"], "error": str(exc)})
        scope = {"worker_id": self.config.worker_id, "hub_url": self.config.hub_url,
                 "retention_days": candidates["retention_days"]}
        return {"dry_run": True, **scope, "task_record_retention": candidates["task_record_retention"],
                "items": items, "errors": errors,
                "estimated_bytes": sum(p["estimated_bytes"] for i in items for p in i["products"]),
                "confirmation": plan_confirmation(items, **scope)}

    async def run(self, *, dry_run: bool = True, confirmation: str | None = None) -> dict[str, Any]:
        plan = await self.plan()
        if dry_run:
            return plan
        if not confirmation or not hmac.compare_digest(confirmation, plan["confirmation"]):
            raise ValueError("cleanup requires the confirmation from a fresh dry-run (plan changed or missing)")
        results = []
        for item in plan["items"]:
            tid = item["task_id"]
            removed: list[dict[str, Any]] = []
            errors: list[str] = []
            released_bytes = 0
            interrupted = False
            try:
                reservation_id = await self.hub.begin_cleanup(
                    tid, worker_id=self.config.worker_id, finished_at=item["finished_at"]
                )
            except Exception as exc:
                results.append({"task_id": tid, "released_bytes": 0, "errors": [str(exc)]})
                continue
            try:
                for product in item["products"]:
                    current = await self._describe(tid, product)
                    if current != product:
                        raise ValueError(f"artifact changed since preview: {product['path']}")
                    path = Path(product["path"])
                    try:
                        if product["kind"] == "worktree":
                            # git removes the registration too. Never delete branches,
                            # fall back to rmtree, or override a locked worktree.
                            await self.manager._git(
                                self.manager.repos[product["repo"]], "worktree", "remove", "--force", str(path)
                            )
                        else:
                            shutil.rmtree(path)
                    finally:
                        released = max(0, product["estimated_bytes"] - tree_bytes(path))
                        released_bytes += released
                        removed.append({**product, "released_bytes": released, "removed": not path.exists()})
            except Exception as exc:
                errors.append(str(exc))
            except BaseException:
                # A cancelled git subprocess may still be exiting. Keep the
                # reservation until an operator verifies cleanup has stopped.
                interrupted = True
                raise
            finally:
                if not interrupted:
                    try:
                        await self.hub.finish_cleanup(
                            tid, worker_id=self.config.worker_id, reservation_id=reservation_id,
                            removed=removed, errors=errors, released_bytes=released_bytes,
                        )
                    except Exception as exc:
                        # Keep the reservation: fail closed on network loss. Admin can
                        # release it after verifying this cleanup process has stopped.
                        errors.append(f"finish failed; reservation_id={reservation_id}: {exc}")
            results.append({"task_id": tid, "removed": removed, "errors": errors, "released_bytes": released_bytes})
        return {**plan, "dry_run": False, "results": results,
                "released_bytes": sum(r["released_bytes"] for r in results)}


async def _amain(args: argparse.Namespace) -> int:
    config = load_worker_config(args.config)
    hub = HubClient(config.hub_url, config.worker_token)
    try:
        report = await WorkerArtifactCleaner(config, hub).run(
            dry_run=not args.execute, confirmation=args.confirm
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return int(bool(report["errors"] or any(r["errors"] for r in report.get("results", []))))
    finally:
        await hub.close()


def cli() -> None:
    parser = argparse.ArgumentParser(description="Preview/confirm expired local worker artifacts (default: dry-run)")
    parser.add_argument("--config", required=True, help="Worker TOML configuration")
    parser.add_argument("--execute", action="store_true", help="Delete the reviewed plan")
    parser.add_argument("--confirm", help="Exact confirmation fingerprint from the dry-run")
    args = parser.parse_args()
    if args.execute != bool(args.confirm):
        parser.error("deletion requires both --execute and --confirm <dry-run fingerprint>")
    try:
        raise SystemExit(asyncio.run(_amain(args)))
    except (ValueError, OSError, httpx.HTTPError) as exc:
        parser.exit(1, f"cleanup failed: {exc}\n")


if __name__ == "__main__":
    cli()
