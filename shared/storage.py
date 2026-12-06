"""Path and size helpers for controlled artifact storage (never follow symlinks)."""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any


def task_directory_name(task_id: str) -> str:
    if not re.fullmatch(r"T-[1-9][0-9]*", task_id):
        raise ValueError("invalid task id")
    return task_id


def controlled_path(root: Path, path: Path, *, outside_git: bool = False) -> Path:
    """Validate lexically, before resolving: resolving would hide symlink escapes."""
    root = Path(os.path.abspath(root.expanduser()))
    path = Path(os.path.abspath(path.expanduser()))
    if root == Path(root.anchor) or not path.is_relative_to(root):
        raise ValueError("artifact path must be under a dedicated storage root")
    for part in (path, *path.parents):
        if part.is_symlink():
            raise ValueError(f"symlink in artifact path: {part}")
        if outside_git and ((part / ".git").exists() or (
            (part / "HEAD").is_file() and (part / "objects").is_dir() and (part / "refs").is_dir()
        )):
            raise ValueError(f"artifact storage must be outside git repositories: {part}")
    return path


def tree_bytes(path: Path) -> int:
    """Apparent bytes of files/links; directory allocation and git objects excluded."""
    if not path.exists() and not path.is_symlink():
        return 0
    if path.is_symlink() or not path.is_dir():
        return path.lstat().st_size
    total = 0
    for parent, dirs, files in os.walk(path, followlinks=False):
        for name in [*dirs, *files]:
            entry = Path(parent) / name
            if entry.is_symlink() or not entry.is_dir():
                total += entry.lstat().st_size
    return total


def plan_confirmation(items: list[dict[str, Any]], **scope: Any) -> str:
    value = json.dumps({"items": items, **scope}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(value.encode()).hexdigest()
