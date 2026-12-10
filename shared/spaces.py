"""Fixed v1 spaces derived from task repository names."""

from __future__ import annotations

from typing import Any


SPACES: tuple[dict[str, str], ...] = (
    {"id": "agenthub", "name": "AgentHub", "mark": "A", "source": "agent-todo"},
    {"id": "mandou", "name": "漫读", "mark": "漫", "source": "rss-pipeline"},
    {"id": "testbox", "name": "测试", "mark": "测", "source": "testbox"},
    {"id": "inbox", "name": "未归类", "mark": "未", "source": "其他 repo"},
)

_SPACE_BY_REPO = {
    "agent-todo": "agenthub",
    "rss-pipeline": "mandou",
    "testbox": "testbox",
}
_SPACE_IDS = {space["id"] for space in SPACES}


def space_for_repo(repo: str | None) -> str:
    """Return the fixed space id for a repo, including missing and unknown repos."""
    return _SPACE_BY_REPO.get(repo or "", "inbox")


def is_space_id(space_id: str) -> bool:
    return space_id in _SPACE_IDS


def tasks_in_space(tasks: list[dict[str, Any]], space_id: str) -> list[dict[str, Any]]:
    if not is_space_id(space_id):
        raise ValueError(f"unknown space id: {space_id}")
    return [task for task in tasks if space_for_repo(task.get("repo")) == space_id]
