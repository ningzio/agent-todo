# Changelog

## Unreleased

- Bundle AgentTodo plugin 1.0.0 with the worker. Shared Markdown skills guide fenced graph expansion, child briefs, worktrees, integration, evidence and credential handling. Harness manifests keep worker MCP settings separate from external Cue and Dot connections. Check the loaded version in Muse `list_workers` or the Hub overview. Legacy workers can continue without a plugin version.

- Enable `expand_plan` by default on expandable Worker MCP root agent Nodes, including supported read-only work. Set `can_expand=false` to opt out. Dot's current protocol does not expose `expand_plan`, so Dot Nodes cannot expand in this release. Read-only children must route to Cue or Dot because Codex and ordinary Antigravity adapters cannot prove graph filesystem isolation. A fenced parent yields its session to one sealed child plan of up to eight Nodes, with one writer at most and 60 Nodes across both levels. Children inherit the parent's current permission ceiling and cannot merge or deploy. Repository writers supply the published parent attempt HEAD as `parent_commit_sha`. Workers check the pinned branch and commit before starting. The parent receives the child results and evidence, can return work with `request_child_rework`, and owns the integrated delivery.
- Automatic agent Nodes marked `required_gate` still undergo executor, authorization, and availability preflight. Only approval or interactive Nodes bypass agent candidate checks.
- Limit execution retries to two on new graphs. Rejection rounds have separate history and no automatic cutoff. Preserve existing sealed retry policies. Graph workers use renewable leases without an overall run deadline. Report progress with `report_requirement_graph_progress`. The Hub warns after 900 seconds of inactivity and holds the attempt with its last checkpoint after 3600 seconds. Configure these intervals with `REQUIREMENT_GRAPH_PROGRESS_WARNING_SECONDS` and `REQUIREMENT_GRAPH_PROGRESS_BLOCK_SECONDS`.

- Read attachments in 12 KiB pages by default on both MCP endpoints. Resume at raw byte offsets, pin file size and SHA-256, and verify each decoded page and the completed file. Named Cue requests above 12 KiB return an explicit limit error.
- Publish Cue’s viewport, theme, network-count and per-page attachment limits. Reject incompatible legacy and graph assignments with missing capabilities and rerouting guidance before a webhook is sent.

- Freeze every new merge/deploy action with a `ReleaseIntent` naming its node, `operation=execute`, and the required `target_branch` for `pr.merge` and stable `environment` ID for `deploy`. Environment IDs use lowercase slugs such as `production` and `staging`; the known `大阪生产` label normalizes to `osaka-production`. Missing scope is rejected at task/graph admission and cannot be supplied by `server-ops`. Natural-language hints remain advisory, and dispatch checks only its selected work unit. To migrate an already sealed unscoped graph, an authenticated owner must park the old task and create a reviewed replacement draft that preserves node keys, dependencies, gates and permission sets, adding scope to the existing release responsibility only. No release authority or node is inferred from a historical key.
- External release closure checks a current report, merged PR and deployment ancestry. The report must identify the frozen canonical environment, with only the documented stable aliases accepted. An administrator independently verifies the live environment and attests to the evidence. Muse consumes that decision within 30 seconds. Acceptance rechecks each ancestor’s frozen attempt, fence and commit, including tests on parallel branches. Rerun stale tests before accepting. Supersession skips the release and cancels the root without approving outstanding gates. Unscoped old releases cannot be accepted or superseded. The exact registered T-704 graph is the sole legacy exception, fixed to `osaka-production` and the report label `大阪生产`; its recorded rejection gate still prevents acceptance.

- At graph claim time, bind unstarted downstream Nodes to the latest successful ancestor delivery in an immutable `current_delivery` snapshot. Preserve authored Node input, task text, rework feedback and approval notes verbatim, include the checkout binding in the attempt digest, and identify it as authoritative in worker prompts and Cue dispatches.

- Register one T-704 develop retry for the second round-four timeout. Bind it to the failed attempt, prior grant use and reported toolbar checkpoint. Return the required feedback to Muse and preserve the reviewed delivery, risk audit and release gate.

- Register a separate one-use Ning grant for the T-704 round-four develop timeout. Verify the prior authorization, reviewed delivery, clarification and timed-out attempt before reopening. Preserve the original review risk limits and release gate.

- Match each T-704 rejection-limit rework to a registered, single-use Ning authorization for that round. Verify the prior ledger, delivery and review events before accepting the two proof gaps at 82805 and 82847. Audit both decisions, the graph digest and feedback, keep host-side-effect absence unverified and leave generic recovery, B recovery, approval, Cue, and deployment protections unchanged.
- Count only completed `changes_requested` verdicts toward the T-704 rejection limit and verify each review fence against its claim event. Keep generic and B recovery proof requirements unchanged, and bind A's residual-risk exception to the exact failed retries recorded by the frozen T-704 event history.
- Add a Muse-only, single-use, context-bound T-704 authorization to reopen develop after the third independent-test rejection. Preserve review history and feedback, reset only untouched downstream Nodes, and keep the release approval gate closed.

- Add an opt-in, task-allowlisted Keyruo route for Codex 0.174.0 app-server and gpt-6.3-astra with isolated sessions, usage reporting and explicit rollback to the existing exec provider. Existing workers continue using exec by default.

- Add Muse-only delegated root acceptance with Ning authorization evidence, per-task batch results, and auditable accept/reject transitions that keep intermediate human gates protected.
- Bind delegated root acceptance to per-item review visit digests and single-use action IDs. Code-writing legacy roots require current commit-bound PR, merge-job, or server-verified no-diff evidence. Read-only roots without a code delivery remain eligible without a PR. Graph writer proofs use short-lived external evidence with an atomic final digest and delivery recheck. Require explicit graph rework targets and preserve the original result summary on acceptance. The stable authorization source ID is derived from authorization fields. It has no canonical chat-message linkage and provides no authenticity proof. One standing authorization may create distinct actions for different tasks or visits. Replay protection covers identical requests and stale visit digests. Chat attribution remains within the authenticated Muse-channel trust boundary.
- Let Muse reroute the requested model only for inactive Codex agent Nodes on a sealed Requirement graph, audit the prior/requested model and reason, and retain each attempt's requested model. For failed graphs, reroute first and then use `request_rework` to reopen the sole failed Node. Recovery preflights root-graph state atomically, restores untouched cancelled Nodes and blocked dependency descendants, preserves succeeded Nodes and approval gates, and fails closed on child Requirements, multiple failures, or cancelled Nodes with attempt history.
- Let failed Requirement graph recovery reset held verdict reviews with frozen non-publishing contracts, including workspace-write reviewers sealed to `code_output=none` with per-attempt unchanged-checkout proof. Restore blocked descendants that never had an attempt while preserving history and rejecting succeeded or running downstream Nodes.
- Keep generic graph rework fail-closed for `server-ops` workspace-write verdicts and restore historical effective-permission ceiling checks. Add a Muse-only, single-use, exact-state T-704 recovery authorization with a Ning quote/time binding, graph digest, residual-risk audit, and no approval or deployment bypass.
- Allow Muse to record a Ning-authorized delegated decision for an in-review required graph approval Node, preserve the authorization and operator in audit events, and freeze approval conditions into downstream worker input.
- Bind delegated approval to a per-visit context digest and single-use authorization reference, reject stale or replayed decisions, preserve delegated rejection feedback through the existing rework contract, and expose frozen approval conditions in Dot dispatch contracts.
- Attachment uploads can include `expected_size` and `expected_sha256`; the Hub rejects mismatches before storing files, catching truncated payloads that otherwise look like valid unpadded base64.
- Carry the complete `on_reject` verdict and references to the rejected delivery into the next frozen Node input and place it at the top of the worker prompt, with explicit bounded rework instructions.
- Allow orchestrators to reopen an upstream agent Node when every started downstream Node is a held, readonly verdict review; reset those review Nodes to pending while preserving their attempt and result history. Continue to reject approvals and side-effect Nodes.
- Resolve legacy cross-Node rejection feedback only when the target attempt was settled by rejection time, and include only artifact refs created by then; return the sealed Node contract on Dot dispatch and replay; restrict manual review resets to an explicit read/verdict permission allowlist and fail closed on unknown history, including Dot attempts whose `dot.create_task` OAuth scope was not frozen.
- Reject impossible Requirement Graph code inputs during draft edits and seal, naming the consumer and conflicting writers. Add explicit non-code output Nodes with unchanged-checkout verification, a whole-graph code-input preflight, and a revision-guarded Muse repair tool for blocked unexpanded graphs that preserves completed attempts and evidence, verifies old no-op publications, and never discards a required or registered code delivery.
- Keep explicit blocked Cue/Dot graph results in human review with their reason and attempt evidence instead of retrying them as ordinary failures. Raise Cue's configurable default first-activity acknowledgement window from 120 to 300 seconds while retaining a finite timeout and retry path for silent dispatches.
- Normalize attachment base64 data URI prefixes, ASCII whitespace, URL-safe characters and omitted padding before strict decoding. Failed uploads now return and log payload-free encoding statistics with task/Node/attempt context; decoded quotas and evidence ownership are preserved.
- Requirement Graph now records a verified code delivery and releases dependent reviews and tests as soon as the writer finishes. Muse can recover a previously held delivery from its completed attempt without rerunning the writer. Final human acceptance and merge checks are unchanged.
- Add a side-effect-free Requirement Graph seal reachability dry-run that records each Node's executor, capabilities, permissions, and human-gate contract, distinguishes transient worker liveness from impossible declarations, and rejects unreachable agent routes with node-level evidence before activation.
- Allow live Requirement graph Node attempts to upload fenced report/log evidence as task attachments and Node-owned Artifacts, show Node and attempt ownership in Hub attachment details, sync Node results into the task summary, and hold satisfied acceptance markers when structured evidence is missing.
- Build downstream Requirement graph Node worktrees from completed predecessor delivery refs and verify their commit SHA before checkout, preserving serial writer and test handoff.
- Route explicit readonly custom graph Nodes through Cue pull-worker claims and Dot's existing fenced push dispatch path without widening the default Osaka-only graph route or research legacy dispatch.
- Let Muse plan and edit a custom Requirement DAG for a fresh non-research draft before approval, and keep that graph unsealed until Muse explicitly activates it. Preserve read-only research legacy dispatch, guarded canary and batch rollouts, and the default route for unplanned tasks.
- Route new or approved standalone one-stage Osaka Codex workspace-write `simple` execute tasks through an atomically activated Requirement Graph by default, with a legacy kill switch and Osaka-only graph claims. Keep multi-stage workflows and unsupported task shapes on legacy dispatch, and make the legacy batch cumulative cap admission-only so awaiting acceptance does not block graph rework.
- Restore `approve_proposal` on the Wally/Muse MCP endpoint so draft tasks can be released to the queue, while keeping it off the read-only Dot endpoint and preserving engine batch-gate guards.
- Add a persistent fail-closed Requirement graph batch gate for up to three explicitly allowlisted, read-only research tasks on the Osaka worker, with a one-task concurrency cap, automatic rollback triggers, and an admin status view; retain the isolated single-task canary path.
- Add guarded DAG v2 migration canary support with versioned legacy workflow mappings, read-only shadow parity previews, a single task-scoped canary allowlist, Wally-only notification routing, and kill-switch rollback coverage.
- Restore `complete_task` on the Wally/Muse MCP for accepted `in_review` tasks; keep human gate decisions and Requirement graph acceptance on the authenticated Dashboard/API, and retain the verified no-diff exemption.
- Keep read-only and research results outside the PR gate unless they publish their own verified `agent/<task_id>` branch, and clear stale PR state for those tasks when completing them.
- Enforce `pr.merge`, `deploy`, and `agent.manage` as human-only permissions across assignment and legacy worker pull claims, record authenticated dashboard human identity on gate decisions, and bind design approval to a manifest digest. Add a unified dashboard review inbox for human decisions and Agent review stages. Codex and Antigravity CLI children now receive a shared explicit environment allowlist with exact-name opt-ins defaulting empty. Restricted action credentials remain deferred.
- Add an opt-in per-project automatic assignment policy with grant-first candidate filtering, capacity-backed claim leases, refusal/assignment audit events, rollback to legacy claims, and actual-versus-shadow reporting.
- Allow task nodes to declare required permissions and session permission ceilings, validate pinned agents against project grants and capabilities, and enforce human-only shadow candidates for PR merge/deploy permissions without changing dispatch authority.
- Automatically clean owner worker worktrees and scratch after terminal task states, preserve unmerged/cancelled code on origin with a task-recorded SHA before deletion, and expose cleanup retries without blocking completion. Add confirmed scratch backlog batches with age/status/size inventories and 85% disk warnings in worker logs and task artifacts.
- Backfill terminal cleanup ownership from historical task attempts so existing scratch is discovered, and stop retries after eight visible cleanup failures.
- Make project-Agent seed grants an explicit approved matrix, infer legacy node permissions after final routing, and report shadow candidate evidence from one read snapshot with unknown legacy claim inputs identified.
- Resume historical attempt backfills from their saved cursor, isolate optional claim-audit failures from legacy claims, and use public database snapshot queries for registry reads.
- Add a versioned Agent registry and project grants for the existing agents, record optional self-reported attempt ownership, and expose an admin-only shadow matching report without changing the legacy dispatcher.
- Dot event subscription registration is idempotent per principal, project, event, and delivery mode; verified webhook changes update the existing subscription and startup merges duplicate active rows.
- Dot 的 `create_task` 在只读授权下也会显示；调用时缺少 `dot.create_task` 会返回 OAuth `insufficient_scope` 挑战，授权页明确说明“发布任务”权限。
- Exempt verified code branches with no current diff from the PR and merge queue gates, while retaining server-side diff checks at review and completion.
- Add Hub-managed serialized merge jobs with worker-side Git prechecks, conflict reporting, safe merge retries, and task-visible merge state.
- Add inline preview for task attachments (images, PDF, HTML, text, audio, and video).

### 优化

- Requirement Graph 的 `workspace_policy` 和 `code_input` 支持独立检出、无工作区和指定上游写节点。测试与人工审批会把开发交付的仓库、节点、attempt、fence、分支和提交 SHA 固定到输入摘要。下游 worker 在启动前核对远端分支和工作树 HEAD，缺少交付、版本漂移或多个提交冲突时阻塞并记录原因。
- Requirement Graph acceptance prompts repeat the verbatim Node criteria beside a clear final-line marker contract, while keeping acceptance holds enforced.
- 总控 MCP 的详情事件参数在完整和摘要视图中统一提示范围与出错字段，便于修正调用。
- 总控建单工具直接列出 UI 复现分流依据的合法字段，拼写错误在参数校验时拒绝。
- 任务详情移除“阶段与结果”页签中混算会话与报告的数字，保留阶段进度和完整报告入口。
- Workers 移除不影响筛选和节点选择的静态排序说明，保留待升级筛选入口。
- 明确邮件策略与 Dot 订阅分别服务的消费者；保留 `digest` 兼容名称，并说明其为逐任务延迟通知、`never` 连失败邮件也保持静默。
- 通知标题可直接进入任务，事件时间线补齐 PR、合并与 Dot 投递标签；发件箱移除末行多余分隔线。
- 发件箱显示最近通知窗口并提供刷新入口，投递恢复后可立即重新核对状态。
- 邮件显示状态快照时间、工作台入口，并明确标记被截断的报告摘要，方便投递积压后核对当前任务。
- 总控任务详情新增 `view=summary`：裁剪重复会话、历史和配置正文，分页读取报告并附全文校验值；默认完整详情继续保留审计内容。建单回执直接带保存后的简报、验收摘要和生效路由，减少回查。
- 手机总览精简最近任务为任务、状态与更新时间，保留紧急 P0 提示；中间宽度工具栏按可用空间收进菜单，避免横向溢出。
- 新建任务表单收紧字段内间距，当前空间的固定仓库改为文字提示，未归类空间继续支持填写仓库。
- 任务列表合并 Worker 与执行端、最近进度与更新时间，保留所有字段；看板弱化重复状态枚举，详情属性与关联分组减少重复分隔线。
- Workers 移动表格横滚时保留紧凑的节点标识列；弱化重复版本信息，以留白代替版本对齐区的逐行分割线，保留所有状态、心跳与能力信息。
- Workers 侧栏的在线与并发摘要和分组标题左边缘对齐。
- Workers 详情移除固定领取条件说明和重复的底部总数，保留实时负载、运行任务与同步时间。
- 任务详情保留顶部状态，移除属性区重复的状态徽标与英文枚举。
- 桌面任务列表和看板不再重复显示侧栏已有的 Hub 版本；窄屏继续保留页脚版本信息。
- 移动端任务筛选控件统一为至少 44px 高，便于触控并保持标签对齐。
- 移动端看板恢复可横向浏览的状态标签，并一次展示一个状态列。
- 任务列表加载更多区域移除与页脚重复的匹配计数，保留页脚状态播报和剩余条数。
- 内部：更新 AgentHub 浏览器专项探针以匹配当前状态筛选、移动看板和空间查询行为。
- 内部：浏览器事件流夹具将合成任务归入 AgentHub 空间，避免被空间隔离筛选隐藏。
- 内部：浏览器事件时间线分页夹具归入 AgentHub 空间，并从真实活动页签检查。
- 发件箱移除与通知标题重复的 Dot 渠道说明，保留邮件收件人和投递次数。
- 发件箱可按邮件发送中与 Dot 已领取状态筛选，状态徽标与换行标题垂直居中。

### 新功能

- Muse `request_rework` can reopen one terminal agent Node on a held Requirement graph, keeping its task and batch enrollment while preserving prior attempts and results. Ambiguous selection and active Nodes are rejected; started readonly verdict reviews are reset, while approval and side-effect Nodes remain protected.
- Dot 可在项目授权范围内读取任务附件元数据、分块读取原件，并通过 SHA-256 校验完整内容。
- 新任务生命周期事件提供版本化迁移字段，关联前后状态、阶段、执行尝试和下一负责人；历史事件及受限的实时事件字段保持兼容。
- Worker 心跳超时与恢复记录持久边沿事件，保留实际超时和观测时间，正常心跳不产生通知噪音。
- 通知发件箱支持按状态分页查询邮件与 Dot 投递，返回空间内各状态准确计数。
- 总控任务列表支持 offset 翻页及可选分页回执（总数、后续页标记），并可筛选无仓库或无父任务；保留原数组回执。建单与详情新增只读接单诊断，说明能力不匹配、离线、负载、依赖、亲和性或人工审批等原因。
- Dot 可在获授权的 agent-todo、rss-pipeline 项目创建任务；任务记录 Dot 来源，并按规范化建单请求哈希去重。
- Hub 支持从服务器配置目录热加载工作流预设；无文件时使用默认模板，配置错误时保留上一版并报告原因，无需为预设变更重新发版。
- Dot 事件订阅支持经过签名挑战验证的 MCP Events webhook 投递，并记录退避重试和失败结果。
- 工作台新增基于仓库映射的空间切换、空间隔离总览与需求列表/看板；任务详情增加五个横向标签页，并支持常驻 Workers 侧栏调宽与记忆。
- 新增 Dot 只读咨询工作流，普通领取即可续订并获取已授权任务；节点面板展示最近 MCP 活动与接入方式。
- Dot 端点新增最小 OAuth 门面，提供发现、授权码 + PKCE 和令牌端点；ChatGPT 自定义连接器可通过 OAuth 连接只读 Dot adviser，原有静态 Bearer 连接方式继续可用。
- Workers can drain before a restart: create `~/.agent-todo/worker.drain` to stop new claims, let active tasks finish, and exit for the configured service manager to restart. The dashboard and `list_workers` show draining state; a configurable timeout emits a dashboard event without interrupting sessions.

### 修复

- Legacy Codex exec 与 app-server 在 `dev_review` 的 `dev -> review` 缺少明确阶段提交时进入可恢复阻塞，保留摘要与原因；仅显式 AgentTodo 阶段提交可开始评审。
- Cue 派发需求图节点时使用认领的节点配置，避免自定义节点名不在任务 preset 中而触发 unknown stage；Webhook 同步传递节点执行提示、真实 attempt/fence 与节点指令读取路径，legacy Cue 派发保持兼容。此修复需更新并重启 Cue Worker 后生效。
- Cue 图节点监控现在按 fenced node/attempt 状态收敛，根任务阶段不会提前结束节点；Cue 通过 fenced MCP 提交的 verdict 与证据由 worker 确认后持久化，重启恢复保留图身份并避免重复派发。
- 修复需求图运行中 Dot 收不到后续评审节点通知的问题。已被误跳过的通知会在节点仍可认领时自动补发，沿用原派单，无需重跑已完成的步骤。
- 默认 Requirement Graph 路由仅覆盖独立的 Codex workspace-write `simple` execute 阶段；只读 research（包括明确路由给 Codex 的 research）在创建和 proposal approval 后均走 legacy 派发。显式 batch/canary 准入保持不变，普通只读 DAG Node 仍受 worker 启动前隔离检查约束。
- 只有显式要求 `server-ops` 且由具备该能力的 Worker 认领的可写 DAG 节点，才能沿用主机 Docker、Git、公网与命令提权配置。普通 Codex 可写节点保留工作区沙箱。因现有适配器无法保证文件隔离，Codex 只读节点和 Antigravity 普通节点会在启动前被拒绝并报告原因。Hub 授权、人工验收、租约校验和凭据禁读要求保持不变。
- 零差异分支先同步已记录的 PR，外部合并会保留 PR 信息并将等待中的合并队列项标记为已取代；无 PR 的零差异豁免及非 research 只读工作流的 PR 门隔离保持不变。
- Worker drain now replays pending Requirement Graph results before exiting. Draining workers can renew and submit still-valid attempts while new work remains closed; batch heartbeat-loss regression coverage verifies the same admission and in-flight behavior.
- Requirement Graph claims now include the latest orchestrator rework feedback, previous attempt outcome, and any recorded acceptance-hold reason in the next Node input and its digest, while preserving the existing attempt history and batch enrollment.
- Graph Node 重开后，旧 attempt 的结果重放会被 fence 拒绝；再次提交空结果仍进入 `empty_result` 人工处理，不会回到 awaiting_acceptance。
- Requirement Graph 执行提示现包含认领的 Worker 身份；节点查询可刷新当前 attempt。Graph 澄清通过节点 fence 暂停并在答复后生成新 attempt，空结果或未确认验收的结果会进入人工处理状态。
- 修复 Requirement Graph Node 完成时保存执行会话引用触发 AttemptHistory 保护错误的问题；结果提交可安全重试，worker 在结果待提交期间继续续租并保留恢复日志。
- 自动派单启用项目的接单诊断现在核对 Agent 与项目权限，避免权限拒绝仍显示为可接单；看板与任务详情同时展示缺权限、缺能力、离线和并发原因。
- Dot 没有订阅 `task.resumed` 时，恢复后的 push_mcp 任务会通过现有 `task.assigned` 订阅唤醒，避免澄清答复后任务滞留。
- 总控摘要详情补齐持锁 Worker、最近进度与关联来源；事件正文指引改用本端可调用的完整详情，并固定事件窗口，避免新事件挤走待查记录。
- 草稿在筛选、看板与详情中统一显示为“草稿”；确认完成受 PR 合并限制或任务状态已变化时，显示具体原因及下一步操作。
- 修复新建开发任务的默认会话权限上限遗漏代码推送的问题，总控建单和执行器提出的后续任务均按 Agent 与项目授权启用推送权限。
- 服务端认领任务时按真实 running 锁校验 Worker 注册的整机与各执行器容量，超限返回明确原因；单个执行器满载时仍可认领其他有余量的执行器任务。
- Worker 心跳过期时优先显示离线，保留排空记录供恢复后继续判断；统一侧栏排空状态点，并修正节点行尾箭头的垂直居中。
- PR 在队列外合并时，将尚未执行合并写入的队列项记为已被取代，避免同时产生合并失败与成功信号，并阻止旧预检结果回写。
- 多个邮件 dispatcher 通过数据库认领与租约协作，避免并发重复投递同一通知；发送者退出后可恢复，过期发送者不能覆盖新结果。
- 阻塞、失败和待验收邮件在投递前核对任务状态版本；过期提醒改为可审计的已作废记录并保留原快照，parent_done 汇总不受影响。
- 发件箱与时间线准确标记“已抑制”的未发送通知，避免误读为已合并投递；恢复失败详情在明暗主题下的错误色并容纳连续长文本。
- Dot 投递结果与失败/重试审计事件在同一事务提交，避免只留下其中一半。
- Dot 成功、跳过结果也与审计原子保存；迟到的回调结果不再覆盖已跳过记录或追加矛盾事件。
- 发件箱将 Dot 已领取的通知准确标为“Dot 已领取”，避免误显示为等待处理。
- 任务时间线完整显示原先被裁掉 3px 的事件圆点；人工关注邮件不再一律误报为重试次数耗尽。
- 空间发件箱先筛选再取最近通知，避免其他空间挤掉失败记录；邮件投递失败与重试写入任务事件，便于总控追踪。
- `parent_done` 子任务以取消结束时也会检查兄弟任务是否全部收敛，补齐最后一个子任务取消导致的汇总漏发。
- 空白澄清答复和返工反馈在引擎层拒绝，不再推进状态或写入无效事件；总控 MCP 错误统一为可读消息、稳定错误码及字段/枚举提示，保留 MCP 错误标记。
- 总控 MCP 拒绝未知参数与不支持的筛选，避免误用 `brief` 丢失任务简报；校验列表状态、1–100 条窗口和审批优先级，摘要明确标出结果截断，并说明详情与列表的读取限制。
- 移动导航完整隔离背景与键盘焦点，关闭后返回触发按钮，跨桌面断点清理展开状态；更多菜单支持外点关闭并显示主题切换文字，补齐 Workers 入口及桌面工具栏热区。
- Dot 登录与授权确认页在首帧跟随已保存或系统主题；登录只将服务端确认的无效令牌标为字段错误，编辑后清除旧提示，网络与服务故障单独说明。
- 提升登录、新建表单与全站搜索边框在明暗主题下的对比度，保留轻量装饰分隔线。
- SQLite 自动回滚后保留空间不足等原始错误，避免结单、退回被失效 savepoint 错误掩盖；中止的事务禁止继续写入，恢复空间后可安全重试。
- 补齐列表/看板切换和卡片菜单热区，修复看板标题三行截断；详情长标题可展开，附件名保留尾缀并支持查看、复制完整名称。
- 提升任务筛选与澄清输入边框在明暗主题下的对比度，宽表冻结任务号和标题，长阶段报告阻断触底滚动链。
- 空间菜单在展开、折叠和手机导航中完整显示，支持方向键、Home/End、Enter 和 Esc，并提供完整空间名；分析页说明当前不可用，可返回总览或需求列表。
- 空间菜单支持 Esc 关闭并恢复触发器焦点；修复 Workers 占用文字粘连、版本列错位与长节点名溢出，扩大空间和 Worker 控件的触控热区。
- 移动导航在后台刷新后保留遮罩与展开状态，支持 Esc 关闭；从侧栏打开发件箱时收起导航并返回正确焦点，补齐导航和操作菜单的 44px 触控热区。
- Dot 授权页使用中性的访问授权页脚，避免发布任务权限被误称为只读，并去掉重复的权限限制说明。
- 任务列表使用与详情一致的中文状态标签；详情标签页键盘切换时滚动显示完整焦点，并保留组合快捷键。
- 补齐任务详情的移动端标签、刷新事件、附件加载、澄清提交和底栏按钮触控热区。
- 任务阶段图按创建时保存的工作流计划展示；人工验收提供通过与退回入口，避免误用最终结单。
- 以人工审批为首阶段的任务，创建事件准确记录待验收状态。
- 看板标出合并失败；详情展示 PR 状态、合并原因、时间和 worker 持锁或释放状态，支持在原任务重试失败的合并。
- 修复暗色时间线“最新”标签对比度不足、任务卡菜单向右溢出及桌面阶段图标偏离中心的问题。
- 修复 GitHub compare 响应无 head_commit 字段时零代码任务的 PR 豁免校验失败，保留基线与提交差异校验。
- 合并队列的隔离仓库沿用 worker 仓库配置的 SSH 命令，修复使用仓库专属 deploy key 时预检 fetch 认证失败。
- 统一看板待验收列与状态徽标文案，并修复移动详情的取消菜单被页签遮挡、无法点击的问题。
- 会话轮次上限导致执行失败时，自动重试会清除已耗尽的会话引用并新开 thread；普通失败仍续接原会话。
- 空间导航下的移动端看板在组合筛选或切换视图后自动显示匹配任务所在状态列，并同步状态标签；后台更新保留手动选择的列、标签位置和焦点。
