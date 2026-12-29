# Cue 接入配置指南（Trigger-and-Monitor 模式）

本文档说明如何将 AgentTodo Worker 以独立节点方式部署，通过配置的 Webhook Trigger 唤起 Cue，并由 Cue 经 `/mcp/agent` 回写进度与结果。

## 架构概览

1. **领取与隔离**：Cue VM 内运行独立 Worker（例如 `worker_id = "cue-vm-01"`、`capabilities = ["cue"]`），仅领取 `stage_executor = "cue"` 的任务，不与 `codex` / `antigravity` 节点混领。
2. **Webhook 触发**：Worker 领取任务后，向 `cue_webhook_url` 指定的 Cue Webhook Trigger 发送 CloudEvents 1.0 JSON `POST` 请求，支持回环地址、内网 IP、局域网主机名和公网域名（必带 `X-Idempotency-Key`；仅在配置了 `cue_webhook_token` 时附带 `Authorization: Bearer`）。
3. **驻留监控与续租（Trigger-and-Monitor）**：Webhook 返回 `2xx` 后 Worker 不退出，而是驻留监控 Hub 任务状态并持续心跳续租，直到 Cue 通过 `/mcp/agent` 将任务推进至 `in_review` / `blocked` / `done` 或下一阶段。Worker 永不对 Cue 任务执行 `finalize(exit_code=0)` 兜底推进。
4. **优雅停机与重启恢复**：收到 `SIGTERM` / `SIGINT` 时，Worker 保留 Hub 上的 `running` 状态与本地 `cue-inflight.json` 日志，绝不误杀在途 Cue 任务；重启后自动校验 Hub 状态并恢复监控，不重发 Webhook。

---

## Worker 配置项清单（12 项）

下表涵盖 `worker.toml` 中与 Cue 接入相关的全部 12 项配置（1 项修改 + 11 项 `cue_*` 新增），所有项均支持 `${ENV_VAR}` 环境变量展开，路径项支持 `~` 展开。

| 配置项 | 类型 | 默认值 | 含义与校验规则 |
| :--- | :--- | :--- | :--- |
| `agent_mcp_token`（修改） | `str \| None` | `None` | 原为必填，现改为可选。仅当 `capabilities` 包含 `codex` 或 `antigravity` 时强校验非空。**纯 Cue 节点不配置此项**（该凭据只交给 Cue 平台，不交给 Worker 进程）。 |
| `cue_webhook_url` | `str \| None` | `None` | Cue Webhook Trigger 地址。当 `capabilities` 包含 `"cue"` 时必填。协议必须为 `http` / `https`，必须包含主机，且禁止在 URL 中嵌入用户名或密码。主机不限于回环地址，可使用内网 IP、局域网主机名或公网域名，例如 `http://192.168.1.10:9000/hook`、`https://cue.internal/hook`。 |
| `cue_webhook_token` | `str \| None` | `None` | **可选**的 Webhook Trigger Bearer 鉴权凭据。未配置、为空串（`""`）或仅空白字符时，Worker 发 Webhook 请求**不带** `Authorization` 头；配置为非空值时经 `${CUE_WEBHOOK_TOKEN}` 注入并以 `Authorization: Bearer <token>` 发送，绝不写入日志、任务文本或异常摘要。**无认证场景请直接在 `worker.toml` 中省略或注释该项**（不要保留未定义环境变量的 `${CUE_WEBHOOK_TOKEN}`，否则启动时环境变量展开会报错）。 |
| `cue_webhook_ca_bundle` | `str \| None` | `None` | 可选的自定义 CA 证书路径（支持 `~` 展开）。若 Webhook 使用自签名 HTTPS 证书，优先通过此项指定受信任 CA，而不是关闭 TLS 校验。 |
| `cue_webhook_verify_tls` | `bool` | `true` | 是否校验 Webhook HTTPS 证书。默认开启；仅当环回 HTTPS 确无 CA 证书且已确认本机安全时才可显式设为 `false`。 |
| `cue_dispatch_timeout_sec` | `float` | `15.0` | 单次 `POST` 派发请求的 HTTP 超时时间（秒，必须 `> 0`）。 |
| `cue_dispatch_max_retries` | `int` | `2` | 派发失败时的最大重试次数（`>= 0`）。仅对连接错误（`ConnectError` / `ConnectTimeout` / `PoolTimeout`）与 HTTP `429`/`502`/`503`/`504` 指数退避重试，并**保持同一 CloudEvents `id` 与 `X-Idempotency-Key`**；对 `400`/`401`/`403`/`404` 不重试；对 `ReadTimeout` 不盲目重发，转入短观测窗口等待 Hub MCP 活动。 |
| `cue_ack_timeout_sec` | `float` | `300.0` | 触发后等待 Cue 首次经 Agent MCP 触达 Hub 的超时窗口（秒，`0` 表示关闭）。图节点只接受归属当前 node/attempt 的 progress、附件或结果事件；Webhook 2xx 和 worker lease 续租不算 ack。默认 300 秒吸收已观测到的 Cue 启动/首个 MCP 活动延迟；窗口仍有限，超时上报 `exit_code=124` 并允许调度器按重试策略回收任务。可按 worker 配置缩短或延长。 |
| `cue_idle_timeout_sec` | `float` | `600.0` | Cue 启动后距最近一次 Agent MCP 活动的静默熔断阈值（秒，`0` 表示禁用，仅受任务 `timeout_sec` 约束）。超时后上报 `exit_code=124` 且 `allow_fallback_advance=false`。 |
| `cue_state_poll_interval_sec` | `float` | `5.0` | Worker 轮询 `GET /api/workers/tasks/{task_id}/state` 感知 Cue 收敛与活性的间隔（秒，必须 `> 0`）。同时支持 Hub 心跳 `settled_task_ids` 即时唤醒。 |
| `cue_worktree_mode` | `"disabled" \| "shared"` | `"disabled"` | 本地 git worktree 模式。`"disabled"`：完全跳过本地 `worktrees.prepare()` / `publish()`（适用于 `repo=None` 任务或 Cue 独立容器不共享文件系统）；`"shared"`：仅在实测确认 Worker 与 Cue 共享同机文件系统与权限后启用，用于提前准备 `workdir`/`branch_name`/`output_dir` 并写入 Webhook `data`（共享模式下 Cue 需在调用 `submit_stage_result` 前自行完成 `git commit` 与 `git push`，Worker 不执行 `publish` 以避免 git 锁冲突与跨阶段竞态）。 |
| `cue_inflight_state_path` | `str` | `"~/.agent-todo/cue-inflight.json"` | 本地原子持久化（临时文件 + `fsync` + `0600` + `os.replace`）的在途任务表路径（支持 `~` 展开），用于 Worker 优雅重启后无损恢复监控与续租，避免重复触发 Webhook。 |

---

## 凭据存放与隔离边界

Cue 接入涉及最多三份独立凭据（其中 `CUE_WEBHOOK_TOKEN` 为可选），必须严格按最小权限隔离存放：

| 凭据 | 权限范围 | 存放位置 | 严禁出现的区域 |
| :--- | :--- | :--- | :--- |
| `WORKER_TOKEN` | 仅控制面 `/api/workers/*`（心跳、领单、状态查询、进度、收尾） | Cue VM 内 Worker 专用环境文件（如 `/etc/agent-todo/worker.env`，权限 `0600`，仅 Worker 运行用户可读），由 `worker.toml` 通过 `${WORKER_TOKEN}` 展开 | 绝不提供给 Cue Agent、不放进 Webhook Payload、不写入代码仓库或日志 |
| `CUE_WEBHOOK_TOKEN`（可选） | 仅 Cue Webhook Trigger 鉴权；Cue Trigger 无需认证时省略 | Worker 专用环境文件（`${CUE_WEBHOOK_TOKEN}`，以 `Authorization: Bearer` 头发出）与 Cue Trigger 侧安全配置 | 绝不拼入 URL Query、JSON Body、任务描述、异常摘要或控制台日志 |
| `AGENT_MCP_TOKEN`（或 `AGENT_MCP_TOKENS` 中的 `cue` 专用 token） | 仅数据面 `/mcp/agent`（供 Cue 自行读取任务、报进度、提澄清、上传附件、提交结果） | 仅存放在 **Cue 平台的加密 MCP 配置**中，以 `Authorization: Bearer` 请求头访问 Hub `/mcp/agent` | 绝不写入 Cue Worker 的 `worker.toml` / `worker.env`，绝不经 Webhook 透传；**绝不向 Cue 暴露 `MUSE_MCP_TOKEN`** |

### Hub 侧推荐：命名多 Token 审计（`AGENT_MCP_TOKENS`）

Hub 支持可选环境变量 `AGENT_MCP_TOKENS`（格式 `name=token,name2=token2`，例如 `AGENT_MCP_TOKENS=cue=<dedicated-cue-token>`），与原有 `AGENT_MCP_TOKEN` 完全向后兼容：

- 使用 `AGENT_MCP_TOKEN` 调用 `/mcp/agent` 时，`task_events.actor` 记为 `executor`；
- 使用 `AGENT_MCP_TOKENS` 中 `cue` 对应密钥调用 `/mcp/agent` 时，`task_events.actor` 记为 `executor:cue`，可清晰区分 Cue 本人回写、其他执行器回写与 `worker:<worker_id>` 控制面事件，并支持单独吊销/轮换 Cue 凭据而不影响其他节点。

---

## Cue 专用 Worker 配置示例

在 Cue VM 中准备环境变量文件（权限 `0600`）：

```bash
# /etc/agent-todo/worker.env  (chmod 600)
WORKER_TOKEN=<replace-with-worker-token>
# 可选：仅当 Cue Webhook Trigger 启用 Bearer 鉴权时取消注释
# CUE_WEBHOOK_TOKEN=<replace-with-cue-webhook-token>
```

对应的 `worker.toml`：

```toml
worker_id = "cue-vm-01"
name = "Cue VM Worker"
hub_url = "https://todo.example.com"
worker_token = "${WORKER_TOKEN}"
# 纯 Cue 节点无需也不要配置 agent_mcp_token
capabilities = ["cue"]
max_concurrency = 1
poll_interval_sec = 5.0
heartbeat_interval_sec = 20.0

cue_webhook_url = "http://127.0.0.1:8787/hooks/agenttodo"
# 可选：Cue Webhook 无需鉴权时保持注释或省略（不要保留未设置的 ${CUE_WEBHOOK_TOKEN}）
# cue_webhook_token = "${CUE_WEBHOOK_TOKEN}"
# cue_webhook_ca_bundle = "/etc/agent-todo/cue-local-ca.pem"
cue_webhook_verify_tls = true
cue_dispatch_timeout_sec = 15.0
cue_dispatch_max_retries = 2
cue_ack_timeout_sec = 300.0
cue_idle_timeout_sec = 600.0
cue_state_poll_interval_sec = 5.0
cue_worktree_mode = "disabled"
cue_inflight_state_path = "~/.agent-todo/cue-inflight.json"

[repos]
```

> **无 Token 启动说明**：当 Cue Webhook Trigger 未配置 Bearer 鉴权时，在 `worker.toml` 中**省略或注释** `cue_webhook_token`（或显式设为 `cue_webhook_token = ""` / 环境文件中设 `CUE_WEBHOOK_TOKEN=`）即可无 Token 启动，Worker 发请求时不会附带 `Authorization` 请求头。注意：TOML 中的 `${VAR}` 占位符采用严格展开策略，若保留了 `cue_webhook_token = "${CUE_WEBHOOK_TOKEN}"` 但环境中未定义 `CUE_WEBHOOK_TOKEN`，Worker 会在启动加载配置时报错退出。

> **运维提示**：使用 `systemd` 托管时建议配置 `Restart=always` 与 `RestartSec=5`（远小于默认 `90s` 租约）。优雅重启发送 `SIGTERM` 时，Worker 会保留在途任务状态与 `cue-inflight.json`，重启后自动接管续租和监控，不重复触发 Webhook。

---

## Webhook 派发协议摘要

Worker 发送的请求格式遵循 CloudEvents 1.0 JSON 风格，请求体硬上限为 `1 MiB`（低于 Cue Raw Hook `2 MiB` 上限；超长 `description` / `acceptance_criteria` 会截断并提示由 Cue 调 `get_my_task` 拉取全文）：

- **Method**: `POST`
- **Headers**:
  - `Content-Type: application/json`
  - `Authorization: Bearer <cue_webhook_token>`（仅在配置了 `cue_webhook_token` 时附加）
  - `X-Idempotency-Key: agenttodo:<task_id>:<stage>:<claim_id>`
- **Body**:

```json
{
  "specversion": "1.0",
  "id": "agenttodo:T-123:execute:9f8c7b6a5d4e3f2a1b0c9d8e7f6a5b4c",
  "source": "agenttodo",
  "type": "task.claimed",
  "time": "2026-12-08T08:00:00Z",
  "data": {
    "task_id": "T-123",
    "stage": "execute",
    "workflow_type": "simple",
    "permission_mode": "workspace-write",
    "attempt": 1,
    "attempt_id": "9f8c7b6a5d4e3f2a1b0c9d8e7f6a5b4c",
    "title": "...",
    "description": "...",
    "acceptance_criteria": "...",
    "repo": null,
    "branch_name": null,
    "workdir": null,
    "output_dir": null
  }
}
```

Legacy Cue 任务收到派发后，推荐在调用 `/mcp/agent` 的 `report_progress` / `request_clarification` / `upload_attachment` / `submit_stage_result` 时透传 `attempt_id`（即 `data.attempt_id`），以获得同尝试幂等保护与过期尝试防串扰校验。

### 派发预检与附件续读

Muse 可通过 `list_workers` 查看 `agent_capabilities.cue`，同机其他执行器独立匹配。Webhook 的 `data.agent_capabilities` 和具名 Cue 调用 `get_my_task` 返回的 `agent_capabilities` 使用相同声明。

| 字段 | 当前值 | 含义 |
|---|---|---|
| `viewport` | false | 只能读取当前视口，无法指定尺寸 |
| `theme` | false | 无法切换系统主题 |
| `network-count` | false | 无浏览器网络层请求计数 |
| `attachment-max` | 12288 | 每次读取的原始字节上限，文件可跨页 |

按阶段或节点在 `required_capabilities` 声明所需的浏览器能力。Hub 也会识别“四格矩阵”、双视口、浅深主题和网络层计数等常见表述。确需单页最小容量时，在指令中写 `attachment-max=16384`。遇到 `agent_capability_conflict` 时，根据 `missing_capabilities` 改派给已核实支持的执行器，或把矩阵与当前页面检查拆为不同节点。自定义图按节点指令和验收条件预检，勿仅在根任务注明。不会自动更改执行器或授权。

调用 `get_attachment` 时省略 `length`，从元数据传入 `expected_size` 和 `expected_sha256`。从 0 或已核验前缀的字节数开始，逐页核对 `offset`，单独解码 `content_base64`，核对 `returned_bytes` 和 `chunk_sha256` 后再追加。页面不完整时重试同一偏移，下一页使用 `next_offset`。仅在其为 null 且拼接结果与原始大小和 SHA-256 均一致时使用文件。具名 Cue 的超限请求会报错。共享身份无法识别 Cue，显式请求仍按通用 1 MiB 上限处理，Cue 应保持默认分页。

### Requirement Graph 节点派发

图节点的 `data.stage` 是节点阶段名（例如 `cue_qc`），`role` / `stage_config` 来自认领的节点快照，不从任务 preset 查找。`data.instructions` 包含 Worker 生成的图节点执行提示（节点指令、验收条件与权限边界）；超长提示仍受 `1 MiB` 请求体上限约束。

图派发还携带 `node_id`、真实 `attempt_id`、`fence`、`worker_id` 及该 attempt 冻结的 `upstream_artifacts`。Cue 应先以这些字段调用 `get_my_requirement_graph_node`，读取返回的 `node.instruction`、`node.acceptance` 和上游证据。`get_my_task` 仅提供根任务上下文；不能替代节点指令。图节点不得调用 legacy 任务级 `submit_stage_result` 或推进根任务，须遵循节点执行提示与既有权限、人工闸门。

Cue 图节点应使用 `report_requirement_graph_progress` 保持同一 fenced attempt 的活性，上传证据后调用 `submit_requirement_graph_node_result` 提交摘要、`exit_code` 和（需要时）`approved` / `changes_requested` / `blocked` verdict。显式 `blocked` 会保存为 Node 的 blocked attempt，停在 `in_review` / `needs_review` 等待澄清答复或 `request_rework`，不会当普通失败自动重试；兼容旧客户端摘要首行的 `Verdict: blocked` 标记。该调用只记录等待 worker 确认的结果；worker 会复用节点 checkout/权限证明并通过既有 fenced Engine 结果路径完成收尾。监控按节点 attempt 状态读取结果，根任务 `current_stage` 与节点名不一致不会使 Cue 提前成功；接管、撤销、过期 fence 会失败收敛。重启时 journal 保存图身份，恢复只重接监控，不重复 POST Webhook。

本节为 Worker 侧派发协议；合并后须同步更新并重启 Cue 所在 Worker 才会生效。
