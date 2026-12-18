"""Read-only database entry point for the legacy-to-graph shadow projection."""

from __future__ import annotations

from shared.legacy_graph import GraphShadowObservation, observe_legacy_task

from .db import Database


def observe_task_shadow(db: Database, task_id: str) -> GraphShadowObservation:
    """Observe one legacy task without inserting graph rows or mutating state."""

    task = db.get_task(task_id)
    if task is None:
        raise KeyError(task_id)
    return observe_legacy_task(task)
