"""Durable local journal for graph attempts owned by this worker."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any


class GraphAttemptJournal:
    """Persist attempt identity so daemon restarts can reconcile with the Hub."""

    def __init__(self, scratch_root: str | Path, worker_id: str) -> None:
        safe_worker_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", worker_id)[:80] or "worker"
        self.path = Path(scratch_root).expanduser() / ".graph-attempts" / f"{safe_worker_id}.json"

    def load(self) -> dict[str, dict[str, Any]]:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        if not isinstance(data, dict):
            raise ValueError(f"invalid graph attempt journal at {self.path}")
        entries = data.get("attempts", {})
        if not isinstance(entries, dict):
            raise ValueError(f"invalid graph attempt journal at {self.path}")
        return {
            str(attempt_id): entry
            for attempt_id, entry in entries.items()
            if isinstance(entry, dict)
        }

    def put(self, attempt_id: str, entry: dict[str, Any]) -> None:
        entries = self.load()
        entries[attempt_id] = dict(entry)
        self._write(entries)

    def remove(self, attempt_id: str) -> None:
        entries = self.load()
        if attempt_id not in entries:
            return
        entries.pop(attempt_id)
        self._write(entries)

    def _write(self, entries: dict[str, dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = self.path.with_name(f"{self.path.name}.{os.getpid()}.tmp")
        payload = json.dumps(
            {"version": 1, "attempts": entries},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        file_fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(file_fd, "w", encoding="utf-8") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp_path, self.path)
            if os.name == "posix":
                directory_fd = os.open(
                    self.path.parent,
                    os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
                )
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        finally:
            temp_path.unlink(missing_ok=True)
