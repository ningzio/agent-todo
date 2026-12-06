"""Common ExecutorAdapter protocol and ExecutionResult model."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

from ..worktree import WorktreeHandle


@dataclass
class ExecutionResult:
    exit_code: int
    summary: str = ""
    session_ref: dict[str, Any] = field(default_factory=dict)
    artifacts: dict[str, Any] = field(default_factory=dict)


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
    ) -> ExecutionResult: ...

    async def close(self) -> None: ...
