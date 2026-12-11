"""Validated records for the additive Agent Registry schema."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator

from shared.permissions import validate_permissions


class AgentType(StrEnum):
    MUSE = "muse"
    DOT = "dot"
    CUE = "cue"
    CODEX = "codex"
    AGY = "agy"
    HUMAN = "human"


class AgentStatus(StrEnum):
    ACTIVE = "active"
    PAUSED = "paused"


class DeploymentKind(StrEnum):
    CLOUD = "cloud"
    LOCAL = "local"


class IdentitySource(StrEnum):
    LEGACY_SELF_REPORTED = "legacy_self_reported"


class AgentRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(min_length=1)
    agent_type: AgentType
    display_name: str = Field(min_length=1)
    deployment_kind: DeploymentKind
    status: AgentStatus = AgentStatus.ACTIVE
    permissions: list[str] = Field(default_factory=list)
    capabilities: list[str] = Field(default_factory=list)
    max_concurrency: int | None = Field(default=None, gt=0)
    user_id: str = Field(min_length=1)
    workspace_id: str = Field(min_length=1)
    created_by_user_id: str | None = None
    created_at: str | None = None
    updated_at: str | None = None

    @model_validator(mode="after")
    def validate_permission_set(self) -> "AgentRecord":
        validate_permissions(self.permissions)
        if len(self.permissions) != len(set(self.permissions)):
            raise ValueError("agent permissions must be unique")
        if len(self.capabilities) != len(set(self.capabilities)):
            raise ValueError("agent capabilities must be unique")
        return self


class AgentInstanceRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    instance_name: str = Field(min_length=1)
    worker_id: str = Field(min_length=1)
    executor: str = Field(min_length=1)
    deployment_kind: DeploymentKind
    status: AgentStatus = AgentStatus.ACTIVE
    identity_source: IdentitySource = IdentitySource.LEGACY_SELF_REPORTED
    max_concurrency: int | None = Field(default=None, gt=0)
    user_id: str = Field(min_length=1)
    workspace_id: str = Field(min_length=1)
    created_by_user_id: str | None = None
    created_at: str | None = None
    updated_at: str | None = None


class ProjectAgentGrantRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(min_length=1)
    project_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    permissions: list[str] = Field(default_factory=list)
    enabled: bool = False
    user_id: str = Field(min_length=1)
    workspace_id: str = Field(min_length=1)
    created_by_user_id: str | None = None
    created_at: str | None = None
    updated_at: str | None = None

    @model_validator(mode="after")
    def validate_permission_set(self) -> "ProjectAgentGrantRecord":
        validate_permissions(self.permissions)
        if len(self.permissions) != len(set(self.permissions)):
            raise ValueError("grant permissions must be unique")
        return self
