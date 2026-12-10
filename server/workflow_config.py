"""Hub-owned, last-known-good workflow catalog with lazy file reloads."""
from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from pathlib import Path
from threading import RLock
from typing import Any

from shared.workflows import DEFAULT_CONFIG, WorkflowCatalog, load_catalog

log = logging.getLogger("agent_todo.workflows")


@dataclass(frozen=True)
class CatalogSnapshot:
    catalog: WorkflowCatalog
    configured_path: Path
    active_path: Path
    last_error: str | None = None

    @property
    def status(self) -> dict[str, Any]:
        return {
            "configured_path": str(self.configured_path),
            "active_path": str(self.active_path),
            "using_template": self.active_path == DEFAULT_CONFIG,
            "last_error": self.last_error,
        }


def _signature(path: Path) -> tuple[int, ...] | None:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    # Also detect atomic replacements and edits preserving mtime/length.
    return stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size


class WorkflowConfig:
    def __init__(self, path: str | Path | None):
        self.path = Path(path).expanduser().absolute() if path else DEFAULT_CONFIG
        self._template = load_catalog()
        self._snapshot = CatalogSnapshot(self._template, self.path, DEFAULT_CONFIG)
        self._signature: object = object()
        self._lock = RLock()
        self.get()

    def _reject(self, exc: Exception) -> CatalogSnapshot:
        error = f"{type(exc).__name__}: {exc}"
        self._snapshot = replace(self._snapshot, last_error=error)
        log.error(
            "workflow_config_reload_failed: %s; retaining active configuration %s: %s",
            self.path, self._snapshot.active_path, error,
        )
        return self._snapshot

    def get(self) -> CatalogSnapshot:
        """Check on every catalog read; publish only completely validated snapshots."""
        with self._lock:
            try:
                signature = _signature(self.path)
            except OSError as exc:
                signature = (type(exc).__name__, exc.errno, str(exc))
                if signature == self._signature:
                    return self._snapshot
                self._signature = signature
                return self._reject(exc)
            if signature == self._signature:
                return self._snapshot
            if signature is None:
                self._signature = signature
                self._snapshot = CatalogSnapshot(self._template, self.path, DEFAULT_CONFIG)
                log.info("workflow_config_loaded: %s absent; using template %s", self.path, DEFAULT_CONFIG)
                return self._snapshot
            try:
                catalog = load_catalog(self.path)
                if _signature(self.path) != signature:
                    # A concurrent writer changed the file during validation.
                    # Leave the signature unacknowledged so the next read retries.
                    return self._reject(ValueError("configuration changed while loading; retrying on next read"))
            except (OSError, ValueError) as exc:
                self._signature = signature
                return self._reject(exc)
            self._signature = signature
            self._snapshot = CatalogSnapshot(catalog, self.path, self.path)
            log.info("workflow_config_loaded: %s", self.path)
            return self._snapshot
