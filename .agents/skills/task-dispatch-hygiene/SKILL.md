---
name: task-dispatch-hygiene
description: "创建或改派 AgentTodo 任务时，按当前 workflow、MCP 字段和 worker 能力路由，并确保接替者能访问已有成果。"
---

# AgentTodo 派单卫生

## 适用场景
Wally/Muse 创建、审批或改派 AgentTodo 任务时使用，尤其要指定执行器、机器能力、模型、依赖或跨节点接力时。

## 操作步骤
1. 创建前读取当前 workflow 定义和候选 worker 能力。写清目标、repo/base、验收标准、权限边界、依赖和交接附件，不直接复用可能过期的路由值。
2. 区分 MCP 参数与内部模型字段。当前 Muse MCP 的 create_task 参数名是 executor，用于覆盖首阶段执行器；内部 TaskCreate 保存为 stage_executor。不要把内部字段当 MCP 入参。阶段路由用当前工具支持的 stage_overrides，并先查 workflow 可用阶段。
3. required_capabilities 用于机器能力筛选。创建前查询 worker 注册能力和实际阶段 executor；不要将机器标签或历史映射当永久配置。避免将 server-ops 这类 Codex worker 能力钉到默认由 Antigravity 执行的 research 阶段，除非当前 workflow 明确允许。
4. model/effort 仅在确有需要且当前目录支持时指定。模型名称与通道会变化，不把历史模型 ID 固化为默认值。
5. 串行依赖同一 repo 的任务时使用 depends_on 或工具支持的显式 base_branch。失败接替前先把成果放到可访问远端分支或 Hub 附件；本地 scratch 和 worker 内存不跨机共享。
6. 区分排队执行者与当前机器时读取 locked_by_worker_id 和 worker 记录，不从标题、标签或模型字段猜机器归属。
7. 长任务写明检查点和交接成果。建单/改派不替代 review、人工验收或生产发布权限。

## 注意事项
- MCP 参数拼写错误可能被拒绝或使路由无效。创建后检查 workflow snapshot 和实际 executor。
- required_capabilities 与 stage executor 能力要求组合。research pin 到不兼容 worker 时可能无法认领。
- worker、capability、模型名和 ID 会变化，以当前 registry 和 workflow preset 为准。
- 子任务、状态更改和生产操作遵循 AgentTodo 工具及引擎规则。

## 验证方法
建单后回读详情，核对 workflow snapshot、首阶段、阶段路由、capabilities、模型、依赖和附件。确认有在线 worker 满足 claim 条件，接替成果在目标节点可读。
