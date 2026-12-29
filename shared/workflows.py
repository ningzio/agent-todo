"""Validated configuration presets and frozen per-task plans.

Roles describe work; executor/model/capabilities route it. Only preset-declared
optional stages and routing can be changed at creation, never arbitrary topology.
Runtime retries live in stage_routes, leaving the original plan intact.
"""
from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .models import TaskCreate
from .permissions import default_stage_permissions, validate_permissions


class RoleProfile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    default_executor: str = Field(default="codex", min_length=1, pattern=r"^\S+$")
    default_permission: Literal["readonly", "workspace-write"] = "readonly"
    human_gate: bool = False
    allow_human: bool = False
    reroutable: bool = True
    model: str | None = None
    effort: str | None = None
    required_capabilities: list[str] = Field(default_factory=list)
    required_permissions: list[str] | None = None
    session_permissions_max: list[str] | None = None
    requires_verdict: bool = False
    allow_fallback_advance: bool = True
    workspace_ref: Literal["base", "task_branch"] = "base"
    output_scope: Literal["task", "stage"] = "task"
    prompt_contract: str = ""


class StageDef(RoleProfile):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    role: str
    required_permissions: list[str] = Field(default_factory=list)
    session_permissions_max: list[str] = Field(default_factory=list)
    pinned_agent_id: str | None = Field(default=None, min_length=1)
    label: str = ""
    optional: bool = False
    default_enabled: bool = True
    on_reject: str | None = None
    permission_contract_status: Literal["declared", "legacy_inferred", "needs_review"] = Field(
        default="declared", exclude=True,
    )

    @model_validator(mode="before")
    @classmethod
    def populate_permission_contract(cls, values):
        fields = dict(values)
        if fields.get("required_permissions") is None:
            fields["required_permissions"] = default_stage_permissions(
                role=fields.get("role", ""),
                executor=fields.get("default_executor", "codex"),
                permission_mode=fields.get("default_permission", "readonly"),
                human_gate=fields.get("human_gate", False),
            )
        if fields.get("session_permissions_max") is None:
            fields["session_permissions_max"] = list(fields["required_permissions"])
        return fields

    @model_validator(mode="after")
    def valid_gate(self):
        if self.default_executor == "dot" and self.default_permission != "readonly":
            raise ValueError("dot is a readonly adviser; write stages cannot be assigned to dot. "
                             "Use workflow_type='adviser' (executor='dot' is optional), or "
                             "stage_overrides={'review': {'executor': 'dot'}} on dev_review")
        if self.human_gate != (self.default_executor == "human"):
            raise ValueError("human gates require executor human; agent stages require a worker executor")
        if self.human_gate and self.default_permission != "readonly":
            raise ValueError("human gates must be readonly")
        validate_permissions(self.required_permissions)
        validate_permissions(self.session_permissions_max)
        if not set(self.required_permissions) <= set(self.session_permissions_max):
            raise ValueError("required_permissions must be included in session_permissions_max")
        return self


class StageTemplate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    role: str
    pinned_agent_id: str | None = Field(default=None, min_length=1)
    label: str = ""
    optional: bool = False
    default_enabled: bool = True
    on_reject: str | None = None
    default_executor: str | None = None
    default_permission: Literal["readonly", "workspace-write"] | None = None
    human_gate: bool | None = None
    allow_human: bool | None = None
    reroutable: bool | None = None
    model: str | None = None
    effort: str | None = None
    required_capabilities: list[str] | None = None
    required_permissions: list[str] | None = None
    session_permissions_max: list[str] | None = None
    requires_verdict: bool | None = None
    allow_fallback_advance: bool | None = None
    workspace_ref: Literal["base", "task_branch"] | None = None
    output_scope: Literal["task", "stage"] | None = None
    prompt_contract: str | None = None


class WorkflowPreset(BaseModel):
    model_config = ConfigDict(extra="forbid")
    label: str = ""
    stages: list[StageTemplate] = Field(min_length=1)


class WorkflowCatalog(BaseModel):
    model_config = ConfigDict(extra="forbid")
    roles: dict[str, RoleProfile] = Field(min_length=1)
    workflows: dict[str, WorkflowPreset] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_presets(self):
        for workflow, preset in self.workflows.items():
            seen: set[str] = set()
            for template in preset.stages:
                if template.role not in self.roles:
                    raise ValueError(f"unknown role {template.role!r} in {workflow}")
                if template.name in seen:
                    raise ValueError(f"duplicate stage {template.name!r} in {workflow}")
                if not template.optional and not template.default_enabled:
                    raise ValueError("only optional stages may be disabled")
                if template.on_reject and template.on_reject != "block_human" and template.on_reject not in seen:
                    raise ValueError("on_reject must point to an earlier stage or block_human")
                self.resolve(template)
                seen.add(template.name)
        return self

    def resolve(self, template: StageTemplate) -> StageDef:
        fields = self.roles[template.role].model_dump()
        fields.update(template.model_dump(exclude_unset=True))
        stage = StageDef(**fields)
        if (fields.get("required_permissions") is None
                and fields.get("session_permissions_max") is None
                and stage.default_permission == "workspace-write"):
            # New default write sessions may publish when both grants allow it.
            # Keep it optional; explicit declarations and frozen plans stay exact.
            stage = stage.model_copy(update={
                "session_permissions_max": [*stage.required_permissions, "code.push"],
            })
        return stage


DEFAULT_CONFIG = Path(__file__).with_name("workflows.toml")


def load_catalog(path: str | Path | None = None) -> WorkflowCatalog:
    with Path(path or DEFAULT_CONFIG).expanduser().open("rb") as f:
        return WorkflowCatalog.model_validate(tomllib.load(f))


DEFAULT_CATALOG = load_catalog()
WORKFLOWS = {name: tuple(DEFAULT_CATALOG.resolve(s) for s in p.stages)
             for name, p in DEFAULT_CATALOG.workflows.items()}
# Kept separately so future edits to packaged presets cannot change old tasks.
_LEGACY_CATALOG = load_catalog(DEFAULT_CONFIG.with_name("legacy_workflows.toml"))
LEGACY_WORKFLOWS = {name: tuple(_LEGACY_CATALOG.resolve(s) for s in p.stages)
                    for name, p in _LEGACY_CATALOG.workflows.items()}


def route_stage(stage: StageDef, values: dict[str, Any]) -> StageDef:
    """Apply routing only; preserve permission, workspace and output contracts."""
    fields = stage.model_dump()
    values = dict(values)
    pinned_agent_id = values.pop("pinned_agent_id", None)
    if pinned_agent_id is not None:
        fields["pinned_agent_id"] = pinned_agent_id
    executor = values.pop("executor", None)
    if executor is not None:
        if not stage.reroutable and executor != stage.default_executor:
            raise ValueError(f"stage {stage.name} does not allow executor reassignment")
        fields.update(default_executor=executor, human_gate=executor == "human")
        if executor == "human":
            fields.update(allow_human=True, default_permission="readonly")
    if values.get("required_capabilities") is None:
        values.pop("required_capabilities", None)
    for field in ("required_permissions", "session_permissions_max"):
        if values.get(field) is None:
            values.pop(field, None)
    if "required_permissions" in values and "session_permissions_max" not in values:
        fields["session_permissions_max"] = list(values["required_permissions"])
    fields.update(values)
    if fields["human_gate"]:
        human_permissions = ["task.review", "project.view"]
        fields.update(
            default_permission="readonly",
            model=None,
            effort=None,
        )
        if "required_capabilities" not in values:
            fields["required_capabilities"] = []
        # Only a switch from a worker needs a fresh human permission profile.
        # Re-reading an existing gate must preserve its frozen release contract.
        if not stage.human_gate and "required_permissions" not in values:
            fields["required_permissions"] = human_permissions
            if "session_permissions_max" not in values:
                fields["session_permissions_max"] = list(human_permissions)
    return StageDef.model_validate(fields)


def build_plan(data: TaskCreate, catalog: WorkflowCatalog | None = None) -> dict[str, Any]:
    catalog = catalog or DEFAULT_CATALOG
    workflow = str(data.workflow_type)
    if workflow not in catalog.workflows:
        raise ValueError(f"unknown workflow {workflow!r}")
    templates = catalog.workflows[workflow].stages
    names = {s.name for s in templates}
    if (set(data.stage_options) | set(data.stage_overrides)) - names:
        raise ValueError("stage options/overrides must name stages in the preset")
    if set(data.stage_options) - {s.name for s in templates if s.optional}:
        raise ValueError("only optional stages can be enabled/disabled")
    triage = data.bug_ui_triage
    skip = None
    if workflow == "bug_ui":
        if triage and triage.trivial:
            skip = "wally_trivial"
        elif triage and triage.user_screenshot and triage.code_verified:
            skip = "user_screenshot_and_wally_code_verified"
        if data.stage_options.get("qc_repro") is False and not skip:
            raise ValueError("skipping qc_repro requires Wally trivial triage or user screenshot + Wally code verification")
    stages, skipped, preset_stages = [], [], []
    for template in templates:
        enabled = template.default_enabled
        if workflow == "design_first" and template.name == "review":
            enabled = data.include_review
        if workflow == "bug_ui" and template.name == "qc_repro" and skip:
            enabled = False
        enabled = data.stage_options.get(template.name, enabled)
        stage = catalog.resolve(template)
        defaults: dict[str, Any] = {}
        if workflow == "bug_ui" and template.name == "qc_verify":
            defaults["executor"] = data.acceptance_executor
        # Preserve existing presets' first-stage pin and task-wide model defaults.
        # bug_ui pins the development stage, even when repro runs before it.
        if (workflow == "bug_ui" and template.name == "dev") or (workflow != "bug_ui" and template is templates[0]):
            defaults["required_capabilities"] = sorted(set(stage.required_capabilities) | set(data.required_capabilities))
        if template is templates[0] and data.stage_executor:
            defaults["executor"] = data.stage_executor
        defaults.update({f: getattr(data, f) for f in ("model", "effort") if getattr(data, f) is not None})
        stage = route_stage(stage, defaults)
        if override := data.stage_overrides.get(template.name):
            stage = route_stage(stage, override.model_dump(exclude_unset=True))
        from .permissions import HUMAN_ONLY_PERMISSION_ATOMS
        human_only = set(stage.required_permissions) & HUMAN_ONLY_PERMISSION_ATOMS
        if human_only and stage.pinned_agent_id and stage.default_executor != "human":
            raise ValueError(
                "human-only permission(s) cannot pin a worker stage without an explicit human gate: "
                + ", ".join(sorted(human_only))
            )
        if workflow == "bug_ui" and stage.name == "qc_verify" and stage.human_gate:
            stage = stage.model_copy(update={"role": "human_gate"})
        preset_stages.append(stage.model_dump())
        if enabled:
            stages.append(stage.model_dump())
        else:
            skipped.append({"name": template.name, "reason": skip if template.name == "qc_repro" and skip else "optional_disabled"})
    if not stages:
        raise ValueError("a plan must contain at least one stage")
    enabled_names = {s["name"] for s in stages}
    if any(s["on_reject"] and s["on_reject"] != "block_human" and s["on_reject"] not in enabled_names for s in stages):
        raise ValueError("cannot disable a rejection target")
    return {"version": 1, "workflow_type": workflow, "stages": stages,
            **({"release": data.release.model_dump()} if data.release else {}),
            "preset_stages": preset_stages, "skipped_stages": skipped,
            "triage": triage.model_dump() if triage else None}


def _legacy_permission_contract(
    task: dict[str, Any], stage: StageDef, route: dict[str, Any], *, current: bool,
) -> tuple[StageDef, str]:
    """Infer legacy permissions only after applying the final executor route."""
    routed = route_stage(stage, route)
    requested_mode = task.get("permission_mode") if current else routed.default_permission
    uncertain = requested_mode not in {"readonly", "workspace-write"}
    permission_mode = routed.default_permission if uncertain else requested_mode
    known_executors = {"codex", "antigravity", "cue", "dot", "human", "auto"}
    if routed.default_executor not in known_executors:
        uncertain = True
    if current:
        saved_route = task.get("stage_routes", {}).get(stage.name, {})
        saved_route_executor = saved_route.get("executor") if isinstance(saved_route, dict) else None
        session_ref = task.get("session_refs", {}).get(stage.name, {})
        session_executor = session_ref.get("executor") if isinstance(session_ref, dict) else None
        executor_source = (
            task.get("stage_executor")
            or route.get("executor")
            or saved_route_executor
            or session_executor
        )
        if not executor_source:
            uncertain = True
    if routed.human_gate:
        permission_mode = "readonly"
    permissions = default_stage_permissions(
        role=routed.role,
        executor=routed.default_executor,
        permission_mode=permission_mode,
        human_gate=routed.human_gate,
    )
    status = "needs_review" if uncertain else "legacy_inferred"
    return routed.model_copy(update={
        "default_permission": permission_mode,
        "required_permissions": permissions,
        "session_permissions_max": permissions,
        "permission_contract_status": status,
    }), status


def legacy_plan(task: dict[str, Any]) -> dict[str, Any]:
    stages = [s.model_dump() for s in LEGACY_WORKFLOWS[task["workflow_type"]]
              if not (task["workflow_type"] == "design_first" and s.name == "review" and not task["include_review"])]
    permission_contracts = {}
    for i, stage in enumerate(stages):
        stage.update(model=task.get("model"), effort=task.get("effort"))
        if i == 0:
            stage["required_capabilities"] = task["required_capabilities"]
        policy = StageDef.model_validate(stage)
        # Preserve a first-stage executor override on a later review rejection.
        ref = task["session_refs"].get(stage["name"], {})
        if ref.get("executor"):
            policy = route_stage(policy, {"executor": ref["executor"]})
        if stage["name"] == task["current_stage"]:
            executor = task.get("stage_executor")
            if executor:
                policy = route_stage(policy, {"executor": executor})
        policy, contract_status = _legacy_permission_contract(
            task,
            policy,
            task.get("stage_routes", {}).get(stage["name"], {}),
            current=stage["name"] == task["current_stage"],
        )
        stages[i] = policy.model_dump()
        permission_contracts[stage["name"]] = {
            "status": contract_status,
            "executor": policy.default_executor,
            "permission_mode": policy.default_permission,
            "required_permissions": policy.required_permissions,
        }
    return {"version": 1, "workflow_type": task["workflow_type"], "stages": stages,
            "skipped_stages": [], "legacy": True,
            "legacy_permission_contracts": permission_contracts}


def task_stage(task: dict[str, Any], name: str | None = None) -> StageDef:
    plan = task.get("plan") or legacy_plan(task)
    for stage in plan["stages"]:
        if stage["name"] == (name or task["current_stage"]):
            resolved = route_stage(
                StageDef.model_validate(stage),
                task.get("stage_routes", {}).get(stage["name"], {}),
            )
            if plan.get("legacy"):
                resolved, _ = _legacy_permission_contract(
                    task,
                    resolved,
                    {},
                    current=stage["name"] == task["current_stage"],
                )
            return resolved
    raise KeyError(f"unknown stage {name!r}")


def next_task_stage(task: dict[str, Any]) -> StageDef | None:
    stages = (task.get("plan") or legacy_plan(task))["stages"]
    index = next(i for i, s in enumerate(stages) if s["name"] == task["current_stage"])
    return task_stage(task, stages[index + 1]["name"]) if index + 1 < len(stages) else None


def development_task_stage(task: dict[str, Any]) -> StageDef:
    stages = (task.get("plan") or legacy_plan(task))["stages"]
    stage = next((s for s in stages if s["default_permission"] == "workspace-write"), stages[0])
    return task_stage(task, stage["name"])


def pending_human_gate(task: dict[str, Any]) -> bool:
    stage = task_stage(task)
    return stage.human_gate and not task.get("session_refs", {}).get(stage.name, {}).get("approved_at")


def get_initial_stage(workflow_type: str) -> StageDef:
    return WORKFLOWS[workflow_type][0]


def get_stage_def(workflow_type: str, stage: str) -> StageDef:
    for s in WORKFLOWS[workflow_type]:
        if s.name == stage:
            return s
    raise KeyError(f"unknown stage {stage!r} for workflow {workflow_type!r}")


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
        stage = task_stage({"plan": plan, "stage_routes": stage_routes or {}, "current_stage": current_stage})
        caps = set(stage.required_capabilities)
    else:
        caps = set(required) if current_stage == get_initial_stage(workflow_type).name else set()
    if stage_executor and stage_executor not in {"auto", "human"}:
        caps.add(stage_executor)
    return caps
