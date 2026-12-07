"""Workflow templates: ordered stages with default executor and permission."""

from __future__ import annotations

from dataclasses import dataclass

from .models import WorkflowType


@dataclass(frozen=True)
class StageDef:
    name: str
    default_executor: str  # "codex" | "antigravity" | "auto" | "human"
    default_permission: str  # "readonly" | "workspace-write"
    human_gate: bool = False


WORKFLOWS: dict[str, tuple[StageDef, ...]] = {
    WorkflowType.SIMPLE.value: (StageDef("execute", "codex", "workspace-write"),),
    WorkflowType.RESEARCH.value: (StageDef("research", "antigravity", "readonly"),),
    WorkflowType.DEV_REVIEW.value: (
        StageDef("dev", "codex", "workspace-write"),
        StageDef("review", "antigravity", "readonly"),
    ),
    WorkflowType.DESIGN_FIRST.value: (
        StageDef("design", "codex", "readonly"),
        StageDef("design_review", "human", "readonly", human_gate=True),
        StageDef("develop", "codex", "workspace-write"),
        StageDef("review", "antigravity", "readonly"),
    ),
}


def get_initial_stage(workflow_type: str) -> StageDef:
    return WORKFLOWS[workflow_type][0]


def get_stage_def(workflow_type: str, stage: str) -> StageDef:
    for s in WORKFLOWS[workflow_type]:
        if s.name == stage:
            return s
    raise KeyError(f"unknown stage {stage!r} for workflow {workflow_type!r}")


def get_next_stage(
    workflow_type: str, stage: str, *, include_review: bool = False
) -> StageDef | None:
    if workflow_type == WorkflowType.DESIGN_FIRST.value and stage == "develop" and not include_review:
        return None
    stages = WORKFLOWS[workflow_type]
    for i, s in enumerate(stages):
        if s.name == stage:
            return stages[i + 1] if i + 1 < len(stages) else None
    raise KeyError(f"unknown stage {stage!r} for workflow {workflow_type!r}")


def get_development_stage(workflow_type: str) -> StageDef:
    """Development rework keeps an approved design intact."""
    if workflow_type == WorkflowType.DESIGN_FIRST.value:
        return get_stage_def(workflow_type, "develop")
    return get_initial_stage(workflow_type)


def effective_capabilities(
    required: list[str],
    stage_executor: str,
    *,
    workflow_type: str,
    current_stage: str,
) -> set[str]:
    """Require machine pins only for the initial stage, including its rework.

    Later stages can run on another machine with their own executor capability.
    """
    caps = (
        set(required)
        if current_stage == get_initial_stage(workflow_type).name
        else set()
    )
    if stage_executor and stage_executor != "auto":
        caps.add(stage_executor)
    return caps
