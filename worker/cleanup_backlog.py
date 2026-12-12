"""Confirmed, age-batched scratch inventory for workers with a pre-lifecycle Hub.

Only immutable done/cancelled tasks can be removed through this compatibility
entry point. Failed tasks need the lifecycle reservation to fence later rework.
Worktrees and nested repositories are always left for the lifecycle cleaner.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import shutil
import time
from pathlib import Path
from typing import Any

from shared.storage import plan_confirmation, task_directory_name, tree_bytes

from .config import load_worker_config
from .hub_client import HubClient
from .lifecycle_cleanup import TerminalArtifactCleaner, assert_scratch_disposable, disk_report


def snapshot(path: Path) -> dict[str, Any]:
    """Metadata fingerprint detects writes since preview; never follows links."""
    entries = []
    newest = path.lstat().st_mtime
    for parent, dirs, files in os.walk(path, followlinks=False):
        for name in sorted(dirs + files):
            entry = Path(parent) / name
            stat = entry.lstat()
            newest = max(newest, stat.st_mtime)
            entries.append((str(entry.relative_to(path)), stat.st_ino, stat.st_mode, stat.st_size, stat.st_mtime_ns))
    entries.sort()
    return {"estimated_bytes": tree_bytes(path), "newest_mtime": newest,
            "inode": path.lstat().st_ino,
            "fingerprint": hashlib.sha256(json.dumps(entries).encode()).hexdigest()}


class ScratchBacklogCleaner:
    def __init__(self, config, hub):
        self.config, self.hub = config, hub
        self.cleaner = TerminalArtifactCleaner(config, hub)

    async def plan(self, min_age_days: float = 1, batch_size: int = 20) -> dict[str, Any]:
        if min_age_days < 0 or batch_size < 1:
            raise ValueError("age must be nonnegative and batch size positive")
        root = self.cleaner.manager.scratch_root
        items = []
        for path in sorted(root.iterdir()):
            try:
                task_directory_name(path.name)
            except ValueError:
                continue
            item: dict[str, Any] = {"task_id": path.name, "path": str(path), "eligible": False}
            try:
                self.cleaner._safe_path(root, path)
                if not path.is_dir():
                    raise ValueError("not a task directory")
                item.update(snapshot(path))
                state = await self.hub.get_task_state(path.name)
                item["status"] = state["status"]
                item["age_days"] = round((time.time() - item["newest_mtime"]) / 86400, 3)
                if state["status"] not in {"done", "cancelled"}:
                    item["reason"] = "failed requires lifecycle reservation" if state["status"] == "failed" else "nonterminal"
                elif item["age_days"] < min_age_days:
                    item["reason"] = "younger than minimum age"
                else:
                    assert_scratch_disposable(path)
                    item["eligible"] = True
            except Exception as exc:
                # Do not include HTTP exception URLs or credentials in reports.
                item["reason"] = str(exc) if isinstance(exc, (ValueError, OSError)) else type(exc).__name__
            items.append(item)
        eligible = sorted((i for i in items if i["eligible"]), key=lambda i: (i["newest_mtime"], i["task_id"]))
        selected = eligible[:batch_size]
        scope = {"worker_id": self.config.worker_id, "scratch_root": str(root),
                 "min_age_days": min_age_days, "batch_size": batch_size}
        return {"dry_run": True, **scope, "items": items, "selected": selected,
                "age_basis": "latest local file/directory modification time",
                "estimated_bytes": sum(i["estimated_bytes"] for i in selected),
                "confirmation": plan_confirmation(selected, **scope), "disk_before": disk_report(self.config)}

    async def execute(self, plan: dict[str, Any], confirmation: str) -> dict[str, Any]:
        scope = {k: plan[k] for k in ("worker_id", "scratch_root", "min_age_days", "batch_size")}
        expected = plan_confirmation(plan["selected"], **scope)
        if (scope["worker_id"] != self.config.worker_id
                or scope["scratch_root"] != str(self.cleaner.manager.scratch_root)
                or not hmac.compare_digest(expected, confirmation)):
            raise ValueError("invalid or wrong-worker cleanup confirmation")
        results = []
        with self.cleaner.host_lock() as locked:
            if not locked:
                raise ValueError("worker cleanup is already active")
            for item in plan["selected"]:
                result = {"task_id": item["task_id"], "released_bytes": 0, "removed": False}
                try:
                    tid = task_directory_name(item["task_id"])
                    path = self.cleaner._safe_path(self.cleaner.manager.scratch_root,
                                                   self.cleaner.manager.scratch_root / tid)
                    if str(path) != item["path"] or not item["eligible"]:
                        raise ValueError("invalid selected path")
                    state = await self.hub.get_task_state(tid)
                    if state["status"] not in {"done", "cancelled"} or state["status"] != item["status"]:
                        raise ValueError("task state changed; preview again")
                    current = snapshot(path)
                    if any(current[k] != item[k] for k in current):
                        raise ValueError("scratch changed since preview")
                    assert_scratch_disposable(path)
                    try:
                        shutil.rmtree(path)
                    finally:
                        result.update(removed=not path.exists(), released_bytes=max(0, item["estimated_bytes"] - tree_bytes(path)))
                except Exception as exc:
                    result["error"] = str(exc) if isinstance(exc, (ValueError, OSError)) else type(exc).__name__
                results.append(result)
        return {**plan, "dry_run": False, "results": results,
                "released_bytes": sum(r["released_bytes"] for r in results), "disk_after": disk_report(self.config)}


async def amain(args) -> int:
    config = load_worker_config(args.config)
    hub = HubClient(config.hub_url, config.worker_token)
    try:
        cleaner = ScratchBacklogCleaner(config, hub)
        if args.execute:
            if not args.confirm or not args.plan:
                raise ValueError("execution requires --plan and --confirm")
            report = await cleaner.execute(json.loads(Path(args.plan).read_text()), args.confirm)
        else:
            report = await cleaner.plan(args.min_age_days, args.batch_size)
        Path(args.report).write_text(json.dumps(report, indent=2, ensure_ascii=False))
        print(json.dumps({k: report[k] for k in ("dry_run", "estimated_bytes", "confirmation")}, ensure_ascii=False))
        return int(any(r.get("error") for r in report.get("results", [])))
    finally:
        await hub.close()


def cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--report", required=True, help="Write JSON evidence outside the repository")
    parser.add_argument("--min-age-days", type=float, default=1)
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--plan")
    parser.add_argument("--confirm")
    args = parser.parse_args()
    if not args.execute and (args.plan or args.confirm):
        parser.error("--plan/--confirm require --execute")
    raise SystemExit(asyncio.run(amain(args)))


if __name__ == "__main__":
    cli()
