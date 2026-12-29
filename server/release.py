"""Release declarations and the independently authenticated external release record."""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from shared.permissions import PERMISSION_GROUPS
from shared.models import canonical_release_environment, release_environment_evidence_labels
from shared.requirement_graph import Node, RequirementGraph

RELEASE_PERMISSIONS = frozenset(PERMISSION_GROUPS["sensitive"])

# Compatibility diagnostics for free-form briefs. These cues can only require
# *more* review. They never grant a permission or establish a release fact.
_MERGE_ACTION = re.compile(
    r"\bmerge\s+(?:(?:the|this|that)\s+)?(?:pr\b|pull\s+request|#\d+|and\s+deploy|"
    r"(?:into|to)\s+(?:main|master)\b)|"
    r"(?:合并|合)\s*(?:pr|pull\s+request|(?:到|入|至)?\s*(?:main|master)(?![a-z])|"
    r"(?:并|后|/)?部署(?=$|到|至|生产))|"
    r"(?:建|创建|新建)\s*(?:pr|pull\s+request|分支).{0,32}(?:合并|merge)",
    re.IGNORECASE,
)
_DEPLOY_ACTION = re.compile(
    r"\bdeploy(?:ing)?\s+(?:to|on|into|production|prod|staging)\b|"
    r"\brelease\s+(?:to|on)\s+\S+|\bdeploy\s*$|"
    r"(?:部署|上线)\s*(?:$|到|至|生产|线上|测试环境|预发|[a-z0-9_-]+.{0,24}(?:生产|环境)|"
    r"[\w-]{1,32}\s*(?:到|至|生产))",
    re.IGNORECASE,
)
_NON_ACTION_PREFIX = re.compile(
    r"(?:\b(?:do not|does not|did not|will not|won't|can't|cannot|never|must not|should not|no need to|without|avoid)"
    r"(?:\s+(?:merge|deploy|release)(?:\s+(?:the\s+)?pr)?\s+(?:and|or))?|"
    r"(?:禁止|不许|不得|不要|不需要|无需|不能|不可|切勿|不|未)"
    r"(?:\s*(?:合并|部署|上线)(?:\s*pr)?\s*(?:并|且|或|/))?|"
    r"(?:已|已经|已完成|当前)(?:(?:合并|部署|上线|并|且|或|/)\s*)*|"
    r"核验|核对|确认|检查|复核|验证|审核|审批|权限|派单|授权|能力|"
    r"\b(?:verify|review|check|inspect|approve|permission|assignment|sensitive))\s*[:：]?\s*$",
    re.IGNORECASE,
)
_CLAUSE_BREAK = re.compile(r"(?<!\b(?:pr|ah))\.(?=\s|$)|[!?。！？;；,，\n]+", re.IGNORECASE)
_BOUNDARY = re.compile(r"只合(?:并)?\s*(?:main|master)\s*不部署|pr\.merge\s*/\s*deploy", re.I)
# Only exact conventional action names are admission hints. They do not
# register historical leaves or authorize any kind of external closure.
_KEY_ACTIONS = {
    "merge": {"pr.merge"}, "pr_merge": {"pr.merge"}, "deploy": {"deploy"},
    "merge_deploy": {"pr.merge", "deploy"}, "merge_and_deploy": {"pr.merge", "deploy"},
    "pr_merge_deploy": {"pr.merge", "deploy"},
}


def release_actions(*texts: str | None, key: str = "") -> set[str]:
    """Recognize explicit orders. Policy, verification and integration prose confer no authority."""
    actions = set(_KEY_ACTIONS.get(key.lower(), ()))
    for text in texts:
        for clause in _CLAUSE_BREAK.split(_BOUNDARY.sub(" ", text or "")):
            for pattern, permission in ((_MERGE_ACTION, "pr.merge"), (_DEPLOY_ACTION, "deploy")):
                if permission in actions:
                    continue
                for match in pattern.finditer(clause):
                    if not _NON_ACTION_PREFIX.search(clause[max(0, match.start() - 96):match.start()]):
                        actions.add(permission)
                        break
    return actions


def release_hint(task: dict, nodes: tuple[Node, ...] | list[Node] = ()) -> dict:
    """Surface ambiguous language at planning time without changing eligibility."""
    if (task.get("plan") or {}).get("release"):
        return {}
    texts = [task.get(field) or "" for field in ("title", "description", "acceptance_criteria")]
    texts.extend(f"{n.node_key} {n.instruction} {n.acceptance}" for n in nodes)
    if any(re.search(r"merge|deploy|release|合并|合\s*main|部署|上线", text, re.I) for text in texts):
        return {"release_advisory": "Confirm scope before dispatch. Declare release.node_key, operation "
                "and target_branch or environment for release work. Text grants no permissions."}
    return {}


def historical_release_leaf(task_id: str, graph: RequirementGraph, node_id: str) -> bool:
    """Name only the frozen release leaf from a reviewed T-704 mapping."""
    from .rework_authorizations import T704_DEVELOP, T704_REVIEW, T704_TASK

    if task_id != T704_TASK:
        return False
    by_key = {node.node_key: node for node in graph.nodes}
    chain = ("develop", "independent_test", "cue_verify", "ning_release_decision", "deploy")
    if len(graph.requirements) != 1 or len(graph.nodes) != 10 or not set(chain) <= by_key.keys():
        return False
    if (by_key["develop"].node_id != T704_DEVELOP
            or by_key["independent_test"].node_id != T704_REVIEW
            or by_key["ning_release_decision"].kind != "approval"
            or not by_key["ning_release_decision"].required_gate):
        return False
    deploy = by_key["deploy"]
    return bool(
        deploy.node_id == node_id and deploy.kind == "agent"
        and deploy.execution_mode == "auto"
        and by_key["develop"].node_id in by_key["independent_test"].depends_on
        and by_key["independent_test"].node_id in by_key["cue_verify"].depends_on
        and by_key["cue_verify"].node_id in by_key["ning_release_decision"].depends_on
        and by_key["ning_release_decision"].node_id in deploy.depends_on
    )


class ExternalReleaseRecord(BaseModel):
    """An admin attests to the exact evidence and authorizes one disposition."""

    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    node_id: str = Field(min_length=1)
    context_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    decision: Literal["accept", "supersede"]
    reason: str = Field(min_length=1, max_length=2000)
    pr_number: int = Field(gt=0)
    head_branch: str = Field(min_length=1, max_length=512)
    head_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    merge_sha: str = Field(pattern=r"^[0-9a-f]{40}$")
    environment: str | None = Field(default=None, min_length=1, max_length=128)
    deployment_version: str | None = Field(default=None, min_length=1, max_length=128)
    deployed_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    evidence_task_id: str = Field(min_length=1)
    attachment_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    attachment_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("environment", mode="before")
    @classmethod
    def normalize_environment(cls, value):
        return canonical_release_environment(value)

    @model_validator(mode="after")
    def check_release(self) -> ExternalReleaseRecord:
        if len({bool(self.deployment_version), bool(self.deployed_sha), bool(self.environment)}) != 1:
            raise ValueError("environment, deployment_version and deployed_sha must be supplied together")
        if any(sha == "0" * 40 for sha in (self.head_sha, self.merge_sha, self.deployed_sha)):
            raise ValueError("release commits must not be null object IDs")
        return self

    def matches_report(self, data: bytes, pr_url: str) -> bool:
        """Require exact identifiers in the attested report, never a generic log."""
        try:
            report = data.decode("utf-8")
        except UnicodeDecodeError:
            return False
        identifiers = [pr_url, self.head_sha, self.merge_sha]
        if self.deployed_sha and self.deployment_version and self.environment:
            identifiers.extend((self.deployed_sha, self.deployment_version))
            environment_matches = any(
                re.search(r"(?<![A-Za-z0-9_.-])" + re.escape(label) + r"(?![A-Za-z0-9_.-])", report)
                for label in release_environment_evidence_labels(self.environment)
            )
        else:
            environment_matches = True
        return environment_matches and all(
            re.search(r"(?<![A-Za-z0-9_.-])" + re.escape(value) + r"(?![A-Za-z0-9_.-])", report)
            for value in identifiers
        )
