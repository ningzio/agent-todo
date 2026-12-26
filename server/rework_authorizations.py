"""Reviewed, server-owned grants. Consumption requests cannot register or edit them."""

from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True)
class RiskAcceptance:
    authorized_by: str
    authorization_quote: str
    authorization_at: str
    source_task_id: str
    source_event_id: int
    clarification_event_id: int
    failed_finish_event_id: int


@dataclass(frozen=True)
class ReworkGrant:
    authorization_id: str
    authorized_by: str
    authorization_quote: str
    authorization_at: str
    risk_acceptance: RiskAcceptance | None = None


T704_TASK = "T-704"
T704_DEVELOP = "node:cb48eac050e441c0bb02dae9797424fc"
T704_REVIEW = "node:53c2890bb7ce4dcda2da897c73763f0a"

# Register grants separately from the consumer, after review of the human
# decision and any additional proof gaps. Times were given to the minute.
REWORK_GRANTS = MappingProxyType({
    (T704_TASK, T704_DEVELOP, T704_REVIEW, 3): ReworkGrant(
        "T-704-develop-round3-20261225T1630+0800", "Ning",
        "A，再给 develop 一轮返工", "2026-12-25T16:30:00+08:00",
    ),
    (T704_TASK, T704_DEVELOP, T704_REVIEW, 4): ReworkGrant(
        "T-704-develop-round4-20261226T0223+0800", "Ning",
        "再返工一轮", "2026-12-26T02:23:00+08:00",
        risk_acceptance=RiskAcceptance(
            "Ning", "选②，接受仅上述两次指定事件绑定的无 proof 残余风险",
            "2026-12-26T11:56:00+08:00", "T-742", 82932, 82805, 82847,
        ),
    ),
})
