"""Validated, data-defined presets and immutable per-task plan snapshots."""
from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class RoleProfile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    default_executor: str = "codex"
    default_permission: Literal["readonly", "workspace-write"] = "readonly"
    human_gate: bool = False
    model: str | None = None
    effort: str | None = None
    required_capabilities: list[str] = Field(default_factory=list)
    requires_verdict: bool = False
    allow_fallback_advance: bool = True
    workspace_ref: Literal["base", "task_branch"] = "base"
    output_scope: Literal["task", "stage"] = "task"
    prompt_contract: str = ""


class StageDef(RoleProfile):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    role: str
    label: str = ""
    optional: bool = False
    default_enabled: bool = True
    on_reject: str | None = None


class StageTemplate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    role: str
    label: str = ""
    optional: bool = False
    default_enabled: bool = True
    on_reject: str | None = None
    default_executor: str | None = None
    default_permission: Literal["readonly", "workspace-write"] | None = None
    human_gate: bool | None = None
    model: str | None = None
    effort: str | None = None
    required_capabilities: list[str] | None = None
    requires_verdict: bool | None = None
    allow_fallback_advance: bool | None = None
    workspace_ref: Literal["base", "task_branch"] | None = None
    output_scope: Literal["task", "stage"] | None = None
    prompt_contract: str | None = None


class WorkflowPreset(BaseModel):
    model_config = ConfigDict(extra="forbid")
    stages: list[StageTemplate] = Field(min_length=1)


class WorkflowCatalog(BaseModel):
    model_config = ConfigDict(extra="forbid")
    roles: dict[str, RoleProfile]
    workflows: dict[str, WorkflowPreset]

    @model_validator(mode="after")
    def validate_presets(self):
        for workflow, preset in self.workflows.items():
            seen: set[str] = set()
            for template in preset.stages:
                if template.role not in self.roles:
                    raise ValueError(f"unknown role {template.role!r} in {workflow}")
                if template.name in seen:
                    raise ValueError(f"duplicate stage {template.name!r} in {workflow}")
                if template.on_reject and template.on_reject != "block_human" and template.on_reject not in seen:
                    raise ValueError("on_reject must point to an earlier stage or block_human")
                stage = self.resolve(template)
                if stage.human_gate != (stage.default_executor == "human"):
                    raise ValueError("human_gate must use executor human, and workers cannot use human")
                seen.add(template.name)
        return self

    def resolve(self, template: StageTemplate) -> StageDef:
        fields = self.roles[template.role].model_dump()
        fields.update(template.model_dump(exclude_unset=True))
        return StageDef(**fields)


DEFAULT_CONFIG = Path(__file__).with_name("workflows.toml")


def load_catalog(path: str | Path | None = None) -> WorkflowCatalog:
    with Path(path or DEFAULT_CONFIG).expanduser().open("rb") as f:
        return WorkflowCatalog.model_validate(tomllib.load(f))


DEFAULT_CATALOG = load_catalog()
WORKFLOWS = {name: tuple(DEFAULT_CATALOG.resolve(s) for s in p.stages)
             for name, p in DEFAULT_CATALOG.workflows.items()}
# Compatibility definitions are packaged defaults, never an operator's config.
LEGACY_WORKFLOWS = dict(WORKFLOWS)


def build_plan(data, catalog: WorkflowCatalog | None = None) -> dict[str, Any]:
    catalog = catalog or DEFAULT_CATALOG
    workflow = str(data.workflow_type)
    if workflow not in catalog.workflows:
        raise ValueError(f"unknown workflow {workflow!r}")
    templates = catalog.workflows[workflow].stages
    names = {s.name for s in templates}
    if (set(data.stage_options) | set(data.stage_overrides)) - names:
        raise ValueError("stage options/overrides must name stages in the preset")
    optional = {s.name for s in templates if s.optional}
    if set(data.stage_options) - optional:
        raise ValueError("only optional stages can be enabled/disabled")
    triage = data.bug_ui_triage
    skip = None
    if workflow == "bug_ui":
        if triage and triage.trivial:
            skip = "wally_trivial"
        elif triage and triage.user_screenshot and triage.code_verified:
            skip = "user_screenshot_and_wally_code_verified"
        if data.acceptance_executor not in {"cue", "human"}:
            raise ValueError("bug_ui acceptance_executor must be cue or human")
        if data.stage_options.get("qc_repro") is False and not skip:
            raise ValueError("skipping qc_repro requires Wally trivial triage or user screenshot + Wally code verification")
    stages, skipped = [], []
    for template in templates:
        enabled = template.default_enabled
        if workflow == "design_first" and template.name == "review":
            enabled = data.include_review
        if workflow == "bug_ui" and template.name == "qc_repro" and skip:
            enabled = False
        else:
            enabled = data.stage_options.get(template.name, enabled)
        if not enabled:
            skipped.append({"name": template.name, "reason": skip if template.name == "qc_repro" else "optional_disabled"})
            continue
        resolved_template = template
        if workflow == "bug_ui" and template.name == "qc_verify" and data.acceptance_executor == "human":
            resolved_template = template.model_copy(update={"role": "human_gate"})
        stage = catalog.resolve(resolved_template).model_dump()
        override = data.stage_overrides.get(template.name)
        if override:
            values = override.model_dump(exclude_unset=True)
            if "executor" in values:
                executor = values.pop("executor")
                if executor:
                    stage.update(default_executor=executor, human_gate=executor == "human")
            if values.get("required_capabilities") is None:
                values.pop("required_capabilities", None)
            stage.update(values)
        stages.append(stage)
    if not stages:
        raise ValueError("a plan must contain at least one stage")
    # Preserve legacy top-level semantics: pins/executor on the initial stage,
    # model/effort apply throughout unless a stage explicitly overrides them.
    for i, stage in enumerate(stages):
        override = data.stage_overrides.get(stage["name"])
        explicit = override.model_fields_set if override else set()
        if i == 0 and data.stage_executor and "executor" not in explicit:
            stage.update(default_executor=data.stage_executor, human_gate=data.stage_executor == "human")
        if i == 0:
            stage["required_capabilities"] = sorted(set(stage["required_capabilities"]) | set(data.required_capabilities))
        for field in ("model", "effort"):
            if field not in explicit and getattr(data, field) is not None:
                stage[field] = getattr(data, field)
        if stage["human_gate"]:
            stage.update(default_permission="readonly", model=None, effort=None, required_capabilities=[])
        StageDef.model_validate(stage)
    enabled_names = {s["name"] for s in stages}
    if any(s["on_reject"] and s["on_reject"] != "block_human" and s["on_reject"] not in enabled_names for s in stages):
        raise ValueError("cannot disable a rejection target")
    return {"version": 1, "workflow_type": workflow, "stages": stages, "skipped_stages": skipped,
            "triage": triage.model_dump() if triage else None}


def legacy_plan(task: dict[str, Any]) -> dict[str, Any]:
    stages = [s.model_dump() for s in LEGACY_WORKFLOWS[task["workflow_type"]]
              if not (task["workflow_type"] == "design_first" and s.name == "review" and not task["include_review"])]
    for i, stage in enumerate(stages):
        stage.update(model=task.get("model"), effort=task.get("effort"))
        if i == 0:
            stage["required_capabilities"] = task["required_capabilities"]
        if stage["name"] == task["current_stage"]:
            stage.update(default_executor=task["stage_executor"], default_permission=task["permission_mode"])
    return {"version": 1, "workflow_type": task["workflow_type"], "stages": stages,
            "skipped_stages": [], "legacy": True}


def task_stage(task: dict[str, Any], name: str | None = None) -> StageDef:
    plan = task.get("plan") or legacy_plan(task)
    for stage in plan["stages"]:
        if stage["name"] == (name or task["current_stage"]):
            fields = {**stage, **task.get("stage_routes", {}).get(stage["name"], {})}
            executor = fields.pop("executor", fields["default_executor"])
            fields.update(default_executor=executor, human_gate=executor == "human")
            return StageDef.model_validate(fields)
    raise KeyError(f"unknown stage {name!r}")


def next_task_stage(task: dict[str, Any]) -> StageDef | None:
    stages = (task.get("plan") or legacy_plan(task))["stages"]
    index = next(i for i, s in enumerate(stages) if s["name"] == task["current_stage"])
    return StageDef.model_validate(stages[index + 1]) if index + 1 < len(stages) else None


def development_task_stage(task: dict[str, Any]) -> StageDef:
    stages = (task.get("plan") or legacy_plan(task))["stages"]
    stage = next((s for s in stages if s["default_permission"] == "workspace-write"), stages[0])
    return StageDef.model_validate(stage)


def get_initial_stage(workflow_type: str) -> StageDef:
    return WORKFLOWS[workflow_type][0]


def get_stage_def(workflow_type: str, stage: str) -> StageDef:
    return next(s for s in WORKFLOWS[workflow_type] if s.name == stage)


def get_next_stage(workflow_type: str, stage: str, *, include_review: bool = False) -> StageDef | None:
    stages = [s for s in WORKFLOWS[workflow_type] if not (workflow_type == "design_first" and s.name == "review" and not include_review)]
    index = next(i for i, s in enumerate(stages) if s.name == stage)
    return stages[index + 1] if index + 1 < len(stages) else None


def get_development_stage(workflow_type: str) -> StageDef:
    return next((s for s in WORKFLOWS[workflow_type] if s.default_permission == "workspace-write"), get_initial_stage(workflow_type))


def effective_capabilities(required: list[str], stage_executor: str, *, workflow_type: str,
                           current_stage: str, plan: dict[str, Any] | None = None,
                           stage_routes: dict[str, Any] | None = None) -> set[str]:
    if plan:
        stage = next(s for s in plan["stages"] if s["name"] == current_stage)
        route = (stage_routes or {}).get(current_stage, {})
        caps = set(route.get("required_capabilities", stage["required_capabilities"]))
    else:
        caps = set(required) if current_stage == get_initial_stage(workflow_type).name else set()
    if stage_executor and stage_executor not in {"auto", "human"}:
        caps.add(stage_executor)
    return caps
