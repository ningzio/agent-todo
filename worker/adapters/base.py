"""Common ExecutorAdapter protocol, ExecutionResult model, and summary helpers."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
import re
from typing import Any, Protocol

from ..worktree import WorktreeHandle

MAX_SUMMARY_CHARS = 50_000
_VERDICT_MARKER = re.compile(
    r"(?im)^\s*AgentTodo verdict\s*:\s*(approved|changes_requested)\s*$"
)
ProgressCallback = Callable[[str, str | None], None]


def extract_explicit_verdict(text: str) -> str | None:
    """Read only the explicit final verdict marker emitted for graph Nodes."""
    matches = list(_VERDICT_MARKER.finditer(text or ""))
    return matches[-1].group(1) if matches else None


def finalize_summary(
    text: str,
    *,
    output_dir: Path | None = None,
    max_chars: int = MAX_SUMMARY_CHARS,
    filename: str = "summary_full.md",
) -> tuple[str, dict[str, Any]]:
    """Keep full reports up to max_chars; spill oversized fallback output to disk."""
    cleaned = (text or "").strip()
    if len(cleaned) <= max_chars:
        return cleaned, {}

    artifacts: dict[str, Any] = {}
    note = f"\n\n[Truncated at {max_chars} chars]"
    if output_dir is not None:
        try:
            output_dir.mkdir(parents=True, exist_ok=True)
            saved = (output_dir / filename).resolve()
            saved.write_text(cleaned, encoding="utf-8")
            saved_str = str(saved)
            artifacts = {
                "summary_file": saved_str,
                "output_dir": str(output_dir.resolve()),
                "output_files": [saved_str],
            }
            note = f"\n\n[Truncated at {max_chars} chars; full output saved to {saved_str}]"
        except OSError:
            pass
    return cleaned[:max_chars] + note, artifacts


@dataclass
class ExecutionResult:
    exit_code: int
    summary: str = ""
    session_ref: dict[str, Any] = field(default_factory=dict)
    artifacts: dict[str, Any] = field(default_factory=dict)
    allow_fallback_advance: bool = True
    settled_remotely: bool = False
    skip_finalize: bool = False
    verdict: str | None = None


class ExecutorAdapter(Protocol):
    name: str

    async def run(
        self,
        task: dict[str, Any],
        handle: WorktreeHandle,
        prompt: str,
        *,
        is_resume: bool,
        session_ref: dict[str, Any],
        on_progress: ProgressCallback | None = None,
    ) -> ExecutionResult: ...

    async def close(self) -> None: ...
