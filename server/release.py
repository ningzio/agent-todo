"""Release declarations and the independently authenticated external release record."""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from shared.permissions import PERMISSION_GROUPS

RELEASE_PERMISSIONS = frozenset(PERMISSION_GROUPS["sensitive"])

# Compatibility diagnostics for free-form briefs. These cues can only require
# *more* review. They never grant a permission or establish a release fact.
_MERGE_ACTION = re.compile(
    r"\bmerge\s+(?:(?:the|this|that)\s+)?(?:pr\b|pull\s+request|branch|into|to|and\s+deploy|#\d+)|"
    r"(?:合并|合)\s*(?:pr|pull|到|入|main(?![a-z])|master(?![a-z])|(?:并|后|/)?部署(?!类|节点|权限))|合并\s*$|"
    r"(?:建|创建|新建)\s*(?:pr|pull\s+request|分支).{0,32}(?:合并|merge)",
    re.IGNORECASE,
)
_DEPLOY_ACTION = re.compile(
    r"\bdeploy(?:ing)?\b|\brelease\s+(?:to|on)\b|"
    r"(?:部署|上线)(?!\s*(?:节点|类|权限|状态|流程|方案|决策|核验|检查|记录|过程|等|由|时凭|文档|脚本))",
    re.IGNORECASE,
)
_NON_ACTION_PREFIX = re.compile(
    r"(?:\b(?:do not|does not|did not|will not|won't|can't|cannot|never|must not|should not|no need to|without|avoid)"
    r"(?:\s+(?:merge|deploy|release)(?:\s+(?:the\s+)?pr)?\s+(?:and|or))?|"
    r"(?:禁止|不许|不得|不要|不需要|无需|不能|不可|切勿|不)"
    r"(?:\s*(?:合并|部署|上线)(?:\s*pr)?\s*(?:并|且|或|/))?|"
    r"(?:已|已经|已完成|当前)(?:(?:合并|部署|上线|并|且|或|/)\s*)*)\s*[:：]?\s*$",
    re.IGNORECASE,
)
_CLAUSE_BREAK = re.compile(r"[.!?。！？;；,，\n]+")
_PERMISSION_MENTION = re.compile(
    r"(?:\b(?:permissions?|assignment|candidate|grant|capabilit(?:y|ies)|sensitive)\b|权限|派单|候选|授权|能力)"
    r"\s*[:：]?\s*$", re.IGNORECASE,
)
_DEPLOY_NOUN = re.compile(r"\s*(?:permissions?\b|status\b|plan\b|script\b|权限|状态|节点)", re.IGNORECASE)


def release_actions(*texts: str | None, key: str = "") -> set[str]:
    """Recognize release declarations without treating a status report as an order."""
    actions = set()
    for word in re.split(r"[-_./:]", key.lower()):
        if word in {"merge", "deploy"}:
            actions.add("pr.merge" if word == "merge" else "deploy")
    for text in texts:
        for clause in _CLAUSE_BREAK.split(text or ""):
            for pattern, permission in ((_MERGE_ACTION, "pr.merge"), (_DEPLOY_ACTION, "deploy")):
                if permission in actions:
                    continue
                for match in pattern.finditer(clause):
                    prefix = clause[max(0, match.start() - 96):match.start()]
                    if _NON_ACTION_PREFIX.search(prefix):
                        continue
                    if match.group().lower() == "deploy" and (
                        _DEPLOY_NOUN.match(clause, match.end())
                        or (_PERMISSION_MENTION.search(prefix) and not clause[match.end():].strip())
                    ):
                        continue
                    actions.add(permission)
                    break
    return actions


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
    deployment_version: str | None = Field(default=None, min_length=1, max_length=128)
    deployed_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{40}$")
    evidence_task_id: str = Field(min_length=1)
    attachment_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    attachment_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def check_release(self) -> ExternalReleaseRecord:
        if bool(self.deployment_version) != bool(self.deployed_sha):
            raise ValueError("deployment_version and deployed_sha must be supplied together")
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
        if self.deployed_sha and self.deployment_version:
            identifiers.extend((self.deployed_sha, self.deployment_version))
        return all(
            re.search(r"(?<![A-Za-z0-9_.-])" + re.escape(value) + r"(?![A-Za-z0-9_.-])", report)
            for value in identifiers
        )
