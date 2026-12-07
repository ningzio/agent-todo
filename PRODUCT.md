# Product: AgentTodo

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

面向单用户的个人任务总控看板。主要在桌面使用，偶尔通过手机查看。

## Product Purpose

集中查看异步任务的执行进度、处理阻塞问题、验收结果，并访问任务附件。成功意味着用户能迅速找到需要自己决策的任务，并在保留上下文的情况下完成处理。

## Positioning

Muse 通过 MCP 分派任务，多个工作节点领取任务并驱动本地 agent harness；Hub 统一保存任务、阶段、进度、结果与附件，在需要决策时通知 Muse。看板是这一工作流的人工观察与操作入口。

## Operating Context

- 登录后查看任务状态分组、执行节点及同步时间。
- 从任务打开详情，阅读描述、验收标准、Markdown 结果与事件，下载附件。
- 根据状态批准、答复、验收、重做或取消任务，也可新建任务和查看通知发件箱。
- 看板保留现有空状态分组的展开/收起、手动刷新、自动同步和运行中详情刷新。

## Capabilities and Constraints

- FastAPI 提供 Hub 与本地静态 HTML/CSS/JavaScript 看板；现有 cookie / 管理令牌登录方式。
- 状态转换由 TaskEngine 处理；前端不自行推导或改变任务状态。
- 用户内容必须继续通过既有转义和安全 Markdown 路径渲染；链接协议受到限制，Markdown 图片不加载外部资源。
- 本轮仅重设计视觉与体验，不改变 API、工作流、筛选/展开、附件入口、登录及同步的交互逻辑。
- 截图和任务报告保存为任务附件/结果，不提交进公开仓库；预览与验证使用合成数据。

## Brand Commitments

名称为 AgentTodo；界面以简体中文表达。用户指定「Linear/Vercel 式简洁中文管理台」：清楚、克制、便于操作。禁止渐变、玻璃拟态与卡片套卡片。

## Evidence on Hand

当前产品实现位于 `server/web/`；接口和状态定义见 `server/main.py`、`server/engine.py` 与 `shared/models.py`。现有浏览器回归场景位于 `tests/browser_dashboard.py`。不虚构生产任务、品牌资产或产品能力。

## Product Principles

1. 让需要决策的任务容易被发现。
2. 阅读结果和采取操作时保留任务上下文。
3. 节点与同步反馈支持对执行状态的判断。
4. 保持安全渲染与熟悉的操作方式。

## Open Decisions

本记录来自 T-27 明确给出的产品定位和仓库实现；未补充未经确认的受众、商业定位或无障碍用户画像。
