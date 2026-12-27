"""Reviewed, server-owned grants. Consumption requests cannot register or edit them."""

from dataclasses import dataclass
from types import MappingProxyType

from shared.requirement_graph import graph_attempt_branch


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
class RejectionBinding:
    """Each additional rejection must follow a consumed grant and a new delivery."""

    prior_use_event_id: int
    claim_event_id: int
    rejection_event_id: int
    review_attempt_id: str
    review_fence: int
    writer_attempt_id: str
    writer_fence: int
    commit_sha: str


@dataclass(frozen=True)
class TimeoutRetryBinding:
    """A retry continues one consumed round after a specific writer timeout."""

    reopen_event_id: int
    prior_use_event_id: int
    initial_claim_event_id: int
    initial_attempt_id: str
    clarification_event_id: int
    answer_event_id: int
    claim_event_id: int
    finish_event_id: int
    timeout_seconds: int


@dataclass(frozen=True)
class CheckpointRetryBinding:
    """A reported checkpoint is a candidate, never a completed code delivery."""

    reopen_event_id: int
    prior_use_event_id: int
    claim_event_id: int
    progress_event_id: int
    finish_event_id: int
    timeout_seconds: int
    attempt_id: str
    fence: int
    checkpoint_sha: str

    @property
    def feedback(self) -> str:
        branch = graph_attempt_branch(T704_TASK, T704_DEVELOP, self.attempt_id)
        return (
            f"只转正检查点 {self.checkpoint_sha}。核对远端 {branch} 的 tip、当前工作树干净、"
            "HEAD 为目标祖先且相对 0390d38798c4fc403d2bd0a9cdcf455352d8d173 的 diff 只动 toolbar。"
            "仅在当前 attempt 分支 "
            "ff-only 到该检查点，已在目标则跳过。任一不符停下澄清，禁止追加改动、改写历史或强推。"
            "只做定向测试，复用上次 N6 证据，核对移动端 toolbar bottom y=152、首内容 y≤156。"
            "先交核心结论和 SHA 防超时，禁止全量 pytest 或全矩阵。禁止合并、部署或绕过上线审批。"
        )


@dataclass(frozen=True)
class ReworkGrant:
    authorization_id: str
    authorized_by: str
    authorization_quote: str
    authorization_at: str
    rejection: RejectionBinding | None = None
    risk_acceptance: RiskAcceptance | None = None
    timeout: TimeoutRetryBinding | CheckpointRetryBinding | None = None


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
        rejection=RejectionBinding(
            prior_use_event_id=82707, claim_event_id=82852, rejection_event_id=82913,
            review_attempt_id="6ef03ee4d33d46d9902c37413edfc06e", review_fence=9,
            writer_attempt_id="e264b5b32c5448b0b358130c383d843a", writer_fence=11,
            commit_sha="0390d38798c4fc403d2bd0a9cdcf455352d8d173",
        ),
        risk_acceptance=RiskAcceptance(
            "Ning", "选②，接受仅上述两次指定事件绑定的无 proof 残余风险",
            "2026-12-26T11:56:00+08:00", "T-742", 82932, 82805, 82847,
        ),
    ),
})

# Distinct from a new rejection round. The original reviewed grant, delivery
# and risk acceptance must still match its prior consumption in the ledger.
TIMEOUT_RETRY_GRANTS = MappingProxyType({
    (T704_TASK, T704_DEVELOP, T704_REVIEW, 4): ReworkGrant(
        "T-704-develop-round4-retry-20261226T1819+0800", "Ning",
        "授权重试", "2026-12-26T18:19:00+08:00",
        risk_acceptance=REWORK_GRANTS[(T704_TASK, T704_DEVELOP, T704_REVIEW, 4)].risk_acceptance,
        timeout=TimeoutRetryBinding(
            reopen_event_id=83302, prior_use_event_id=83304, initial_claim_event_id=83307,
            initial_attempt_id="4c697ef2bab14ff0a2028bac3091b2b2",
            clarification_event_id=83324, answer_event_id=83329,
            claim_event_id=83330, finish_event_id=83547, timeout_seconds=3600,
        ),
    ),
})

# A second timeout in the same round needs a distinct reviewed decision.
CHECKPOINT_RETRY_GRANTS = MappingProxyType({
    (T704_TASK, T704_DEVELOP, T704_REVIEW, 4): ReworkGrant(
        "T-704-develop-split-20261227T1327+0800", "Ning",
        "先重开，之后补上节点自行决定子dag的能力", "2026-12-27T13:27:44+08:00",
        timeout=CheckpointRetryBinding(
            reopen_event_id=83819, prior_use_event_id=83821, claim_event_id=83822,
            progress_event_id=83952, finish_event_id=84011, timeout_seconds=3600,
            attempt_id="ceab7850cac74100b579d10e62788d4f", fence=14,
            checkpoint_sha="aa88bf0a9a5da208675c285be237bb575fb637fd",
        ),
    ),
})
