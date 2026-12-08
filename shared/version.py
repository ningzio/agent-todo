"""The code and package version loaded by a running Hub or worker process."""

from __future__ import annotations

from functools import cache
from importlib import metadata
from pathlib import Path
import re
import subprocess

from pydantic import BaseModel, ConfigDict, Field

UNKNOWN = "unknown"
SHORT_SHA_LENGTH = 12
_SHA = re.compile(r"[0-9a-fA-F]{7,64}")


class VersionInfo(BaseModel):
    model_config = ConfigDict(frozen=True)

    sha: str = Field(default=UNKNOWN, max_length=64)
    package_version: str = Field(default=UNKNOWN, max_length=128)


def _short_sha(value: str) -> str | None:
    value = value.strip()
    return value[:SHORT_SHA_LENGTH].lower() if _SHA.fullmatch(value) else None


def resolve_version(*, code_dir: Path, work_dir: Path) -> VersionInfo:
    """Prefer the source checkout, then the working directory, then VERSION.

    Only invoke git at an explicit .git directory/file; this also supports git
    worktrees and avoids accidentally identifying an unrelated ancestor repo.
    VERSION contains a plain (short or full) commit SHA for git-free deployments.
    """
    roots = list(dict.fromkeys((code_dir.resolve(), work_dir.resolve())))
    sha = None
    for root in roots:
        if not (root / ".git").exists():
            continue
        try:
            result = subprocess.run(
                ["git", "-C", str(root), "rev-parse", f"--short={SHORT_SHA_LENGTH}", "HEAD"],
                check=True, capture_output=True, text=True, timeout=3,
            )
            sha = _short_sha(result.stdout)
        except (OSError, subprocess.SubprocessError):
            pass
        if sha:
            break
    if not sha:
        for root in roots:
            try:
                sha = _short_sha((root / "VERSION").read_text(encoding="utf-8"))
            except (OSError, UnicodeError):
                pass
            if sha:
                break
    try:
        package_version = metadata.version("agent-todo")
    except metadata.PackageNotFoundError:
        package_version = UNKNOWN
    return VersionInfo(sha=sha or UNKNOWN, package_version=package_version)


@cache
def get_runtime_version() -> VersionInfo:
    """Snapshot once at process startup; later checkout changes need a restart."""
    return resolve_version(code_dir=Path(__file__).resolve().parents[1], work_dir=Path.cwd())


def versions_differ(worker: VersionInfo | None, hub: VersionInfo) -> bool | None:
    """SHA wins over the package version; None means there is no comparison."""
    if worker is None:
        return None
    worker_sha, hub_sha = _short_sha(worker.sha), _short_sha(hub.sha)
    if worker_sha and hub_sha:
        # A deployment may stamp a shorter unambiguous SHA than git returns.
        return not (worker_sha.startswith(hub_sha) or hub_sha.startswith(worker_sha))
    worker_package, hub_package = worker.package_version.strip(), hub.package_version.strip()
    if all(value and value.lower() != UNKNOWN for value in (worker_package, hub_package)):
        return worker_package != hub_package
    return None
