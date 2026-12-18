"""Versioned Requirement template labels and the legacy workflow bridge.

The legacy workflow mapping classifies a frozen plan. It never rewrites the
plan's stages, gates, routes, or history. ``release`` is available for new v2
plans and intentionally has no legacy workflow equivalent.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal


RequirementTemplateKey = Literal["quick_fix", "feature", "release", "research"]


@dataclass(frozen=True)
class RequirementTemplate:
    key: RequirementTemplateKey
    revision: int
    purpose: str
    legacy_workflows: tuple[str, ...]


REQUIREMENT_TEMPLATES: Final = MappingProxyType({
    "quick_fix": RequirementTemplate(
        key="quick_fix",
        revision=1,
        purpose="A small scoped repair with only the checks and gates it needs.",
        legacy_workflows=("simple", "bug_ui"),
    ),
    "feature": RequirementTemplate(
        key="feature",
        revision=1,
        purpose="Implementation with verification, review, and required approval gates.",
        legacy_workflows=("dev_review", "design_first"),
    ),
    "release": RequirementTemplate(
        key="release",
        revision=1,
        purpose="Release readiness and human-controlled release approval.",
        legacy_workflows=(),
    ),
    "research": RequirementTemplate(
        key="research",
        revision=1,
        purpose="Read-only research with evidence and a concise result summary.",
        legacy_workflows=("research", "adviser"),
    ),
})


LEGACY_WORKFLOW_TEMPLATE_MAP: Final = MappingProxyType({
    workflow: template.key
    for template in REQUIREMENT_TEMPLATES.values()
    for workflow in template.legacy_workflows
})


def template_for_legacy_workflow(workflow_type: str) -> RequirementTemplate:
    """Resolve a known legacy workflow without making a lossy guess."""
    try:
        key = LEGACY_WORKFLOW_TEMPLATE_MAP[workflow_type]
    except KeyError as exc:
        raise ValueError(f"legacy workflow {workflow_type!r} has no v2 template mapping") from exc
    return REQUIREMENT_TEMPLATES[key]
