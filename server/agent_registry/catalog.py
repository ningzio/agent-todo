"""Seed catalog for the single-user migration baseline."""

from __future__ import annotations

from dataclasses import dataclass

from shared.permissions import PERMISSION_ATOMS

from .models import AgentRecord, AgentInstanceRecord, ProjectAgentGrantRecord


DEFAULT_USER_ID = "ning"
DEFAULT_WORKSPACE_ID = "default"
REGISTERED_PROJECTS = ("agent-todo", "rss-pipeline")


def legacy_identity_pair(attempt: dict) -> tuple[str | None, str | None]:
    if attempt.get("executor") == "human":
        if attempt.get("actor") == "admin":
            return "ui-login", "human"
        if attempt.get("actor") == "muse":
            return "muse", "muse"
    return attempt.get("worker_id"), attempt.get("executor")


@dataclass(frozen=True)
class AgentSeed:
    id: str
    agent_type: str
    display_name: str
    deployment_kind: str
    permissions: tuple[str, ...]
    capabilities: tuple[str, ...] = ()
    status: str = "active"
    max_concurrency: int | None = None


@dataclass(frozen=True)
class InstanceSeed:
    id: str
    agent_id: str
    instance_name: str
    worker_id: str
    executor: str
    deployment_kind: str
    max_concurrency: int | None = None


@dataclass(frozen=True)
class ProjectGrantSeed:
    project_id: str
    agent_id: str


AGENT_SEEDS = (
    AgentSeed(
        "wally-muse", "muse", "Wally", "cloud",
        ("task.create", "task.review", "task.cancel", "task.assign", "project.view",
         "agent.list", "agent.manage", "code.read", "pr.merge", "deploy"),
    ),
    AgentSeed(
        "dot", "dot", "Dot", "cloud",
        ("task.create", "task.claim", "task.submit", "code.read", "project.view"),
        ("dot", "adviser", "readonly"), max_concurrency=1,
    ),
    AgentSeed(
        "cue", "cue", "Cue", "local",
        ("task.claim", "task.submit", "code.read", "project.view"),
        ("cue", "macos"),
    ),
    AgentSeed(
        "codex-osaka", "codex", "大阪 Codex", "local",
        ("task.claim", "task.submit", "code.read", "code.write", "code.push", "project.view"),
        ("codex", "linux", "server-ops"), max_concurrency=5,
    ),
    AgentSeed(
        "codex-mac", "codex", "Mac Codex", "local",
        ("task.claim", "task.submit", "code.read", "code.write", "code.push", "project.view"),
        ("codex", "macos", "local-dev"),
    ),
    AgentSeed(
        "agy", "agy", "agy", "local",
        ("task.claim", "task.submit", "code.read", "code.write", "code.push", "project.view"),
        ("antigravity", "macos"), status="paused",
    ),
    AgentSeed(
        "human-ning", "human", "Ning", "local", PERMISSION_ATOMS,
    ),
)


INSTANCE_SEEDS = (
    InstanceSeed("instance:wally-muse:muse", "wally-muse", "Wally / Muse endpoint",
                 "muse", "muse", "cloud"),
    InstanceSeed("instance:dot:dot", "dot", "Dot adviser", "dot", "*", "cloud", 1),
    InstanceSeed("instance:cue:mac-local", "cue", "Cue on Mac", "mac-local", "cue", "local"),
    InstanceSeed("instance:codex-osaka:osaka-a1-01", "codex-osaka", "大阪 Codex",
                 "osaka-a1-01", "codex", "local", 5),
    InstanceSeed("instance:codex-mac:mac-local", "codex-mac", "Mac Codex",
                 "mac-local", "codex", "local"),
    InstanceSeed("instance:agy:mac-local", "agy", "agy on Mac",
                 "mac-local", "antigravity", "local"),
    InstanceSeed("instance:human-ning:ui-login", "human-ning", "Ning UI login",
                 "ui-login", "human", "local"),
)


# Explicitly approved by the user for the stage 0–1 shadow model. Keep each
# project/Agent pair reviewable here instead of deriving a Cartesian product.
PROJECT_GRANT_SEEDS = (
    ProjectGrantSeed("agent-todo", "wally-muse"),
    ProjectGrantSeed("agent-todo", "dot"),
    ProjectGrantSeed("agent-todo", "cue"),
    ProjectGrantSeed("agent-todo", "codex-osaka"),
    ProjectGrantSeed("agent-todo", "codex-mac"),
    ProjectGrantSeed("agent-todo", "agy"),
    ProjectGrantSeed("agent-todo", "human-ning"),
    ProjectGrantSeed("rss-pipeline", "wally-muse"),
    ProjectGrantSeed("rss-pipeline", "dot"),
    ProjectGrantSeed("rss-pipeline", "cue"),
    ProjectGrantSeed("rss-pipeline", "codex-osaka"),
    ProjectGrantSeed("rss-pipeline", "codex-mac"),
    ProjectGrantSeed("rss-pipeline", "agy"),
    ProjectGrantSeed("rss-pipeline", "human-ning"),
)


def seed_agents() -> list[AgentRecord]:
    return [
        AgentRecord(
            id=seed.id,
            agent_type=seed.agent_type,
            display_name=seed.display_name,
            deployment_kind=seed.deployment_kind,
            status=seed.status,
            permissions=sorted(seed.permissions),
            capabilities=sorted(seed.capabilities),
            max_concurrency=seed.max_concurrency,
            user_id=DEFAULT_USER_ID,
            workspace_id=DEFAULT_WORKSPACE_ID,
        )
        for seed in AGENT_SEEDS
    ]


def seed_instances() -> list[AgentInstanceRecord]:
    return [
        AgentInstanceRecord(
            id=seed.id,
            agent_id=seed.agent_id,
            instance_name=seed.instance_name,
            worker_id=seed.worker_id,
            executor=seed.executor,
            deployment_kind=seed.deployment_kind,
            max_concurrency=seed.max_concurrency,
            user_id=DEFAULT_USER_ID,
            workspace_id=DEFAULT_WORKSPACE_ID,
        )
        for seed in INSTANCE_SEEDS
    ]


def seed_project_grants(agents: list[AgentRecord]) -> list[ProjectAgentGrantRecord]:
    agents_by_id = {agent.id: agent for agent in agents}
    return [
        ProjectAgentGrantRecord(
            id=f"grant:{seed.project_id}:{seed.agent_id}",
            project_id=seed.project_id,
            agent_id=seed.agent_id,
            permissions=list(agents_by_id[seed.agent_id].permissions),
            enabled=True,
            user_id=DEFAULT_USER_ID,
            workspace_id=DEFAULT_WORKSPACE_ID,
        )
        for seed in PROJECT_GRANT_SEEDS
    ]
