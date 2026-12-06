# T-8 看板改版验收报告

日期：2026-12-06。任务分支：`agent/T-8`。改版基线：`ac92ef1`。

## 交付范围

- 使用统一 CSS 令牌与组件样式，覆盖看板、任务详情、发件箱、反馈面板、令牌登录与新建任务表单。浅色主题，颜色仅用于状态和操作；无渐变、玻璃效果或外部字体、Tailwind CDN 依赖。
- 界面按钮、列名、空状态、表单、元信息和事件类型均中文化。执行器、节点名、仓库名、用户任务内容保留原值；详情可见英文状态枚举副标识。
- 阻塞采用琥珀色、待验收采用蓝色，配合图标、文字与卡片顶边区分。按设计令牌计算，蓝/琥珀/绿/红文字与其浅色底对比度分别为 8.01:1、6.84:1、6.81:1、5.98:1，均高于 WCAG AA 普通文字的 4.5:1 要求。
- Markdown 使用本地 Marked 18.4.0，支持标题、加粗、行内代码、代码块、列表和链接。转义原始 HTML，拒绝危险 URL 协议，图片显示替代文本且不请求远端图片。许可证与来源校验记录已保留。
- 卡片摘要五行截断，上限 110px；长 hash、URL、行内代码和代码块允许换行。详情分区排版，元信息采用两列网格，操作按钮共用尺寸和组件。
- 空列默认折叠为可展开按钮。节点显示在线状态、最近心跳和并发；移动端胶囊在完整词组间换行。移动端顶栏采用品牌行与单行操作栏。
- 关闭按钮桌面为 36×36px，移动为 40×40px。抽屉支持 Esc、焦点约束和关闭后焦点恢复；后台刷新和状态更新后保留对应任务卡的键盘焦点。

API、MCP、数据模型与状态机未修改；服务端仅增加前端静态资源挂载。保留原有管理令牌换取 HttpOnly cookie 的登录方式。

## 实际验证

执行 `uv run pytest -v`：**66 passed，1 skipped**。跳过项为未安装可选 Antigravity SDK 时的真实 SDK 配置测试；无失败。新增测试确认中文页面与本地 CSS/JS/Markdown 资源可访问，同时任务 API 仍要求认证。现有真实登录 cookie、任务操作、MCP、worker、状态机与通知回归通过。

执行 `uv run --with playwright python tests/browser_dashboard.py`：**1440×960 与 390×960 两档均通过，浏览器脚本错误为 0**。测试通过路由拦截注入合成任务和节点，不使用生产数据。实际 HTTP 认证与后端行为由上述 Pytest 集成测试覆盖。

| 检查 | 改版前 1440 / 390 | 改版后 1440 / 390 |
| --- | --- | --- |
| 页面实际滚动宽度 | 2002px / 952px，均超出视口 | 1440px / 390px，与视口一致 |
| 卡片横向溢出 | 两档均存在 | 两档均无 |
| 抽屉宽度 / 内容滚动宽度 | 原版长字符串可冲出内容边界 | 680 / 680px；390 / 390px |
| 关闭按钮 | 12×28px / 12×28px | 36×36px / 40×40px |
| 摘要限制 | 无截断，原样显示 Markdown 标记 | 五行，所有摘要 ≤110px |
| 头部操作 | 移动端退出按钮折到第二行 | 四个操作在各自操作栏内同一行 |
| 节点名称与能力 | 无心跳时间，缺少明确换行规则 | 心跳相对时间；完整词组换行 |

自动断言另外覆盖：

- 摘要与详情生成真实标题、`strong`、`code`、`pre`、列表和链接元素，界面不显示本 fixture 的 `###`、`**`、反引号标记。
- 额外 700 余字符的裸 URL、行内代码和代码块不会使摘要或抽屉溢出。
- 原始 `img/script/svg`、事件属性不会成为可执行 DOM；`javascript:`（含实体和换行混淆）、`data:`、`vbscript:`、`file:` 链接被拒绝，HTTPS 链接正常。
- 打开详情时后台刷新保留对话框；Tab/Shift+Tab 焦点留在面板内；Esc 关闭恢复任务焦点，任务操作后的焦点也可恢复。
- 空列展开/收起、无任务/无节点的空状态、批准、答复、完成、重做、取消、发件箱、新建表单请求、退出及错误令牌提示均通过。

测量原始记录：[改版前](screenshots/T-8/before-checks.json)、[改版后](screenshots/T-8/after-checks.json)。

## 截图对照与人工结论

所有图片均已用同一组合成任务复现。改版前截图取自基线 `ac92ef1` 的原始 HTML，用本地 Tailwind 3.4.17 编译其工具类，避免 CDN 和网络波动影响对比；未对原版增加修复样式。

| 场景 | 桌面 1440 | 移动 390 |
| --- | --- | --- |
| 看板 | [改版前](screenshots/T-8/before-board-1440.png) / [改版后](screenshots/T-8/after-board-1440.png) | [改版前](screenshots/T-8/before-board-390.png) / [改版后](screenshots/T-8/after-board-390.png) |
| 详情 | [改版前](screenshots/T-8/before-detail-1440.png) / [改版后](screenshots/T-8/after-detail-1440.png) | [改版前](screenshots/T-8/before-detail-390.png) / [改版后](screenshots/T-8/after-detail-390.png) |
| 详情结果与事件 | [改版后](screenshots/T-8/after-detail-result-1440.png) | [改版后](screenshots/T-8/after-detail-result-390.png) |
| 登录 | [改版前](screenshots/T-8/before-login-1440.png) / [改版后](screenshots/T-8/after-login-1440.png) | [改版前](screenshots/T-8/before-login-390.png) / [改版后](screenshots/T-8/after-login-390.png) |
| 新建任务 | [改版前](screenshots/T-8/before-create-1440.png) / [改版后](screenshots/T-8/after-create-1440.png) | [改版前](screenshots/T-8/before-create-390.png) / [改版后](screenshots/T-8/after-create-390.png) |

人工查看桌面与移动看板、详情上部及结果区域、登录与表单截图：原版长字符串跨越卡片边界，移动页面被撑宽；改版后内容在容器内换行，Markdown 层次清楚，卡片摘要被截断且状态仍然完整可见。空列不再占满看板，阻塞与待验收具有清晰区分。移动头部四个按钮整齐排列，节点名与能力未断词，详情关闭按钮有常规点击面积。登录与表单沿用同一字号、边框和控件体系。

## 复现

```bash
uv sync --extra dev
uv run pytest -v
uv run --with playwright playwright install chromium
uv run --with playwright python tests/browser_dashboard.py
```

如需重新生成基线截图，先将 `ac92ef1:server/web/index.html` 导出为临时 HTML，用 Tailwind 3.4.17 CLI 的 `--content` 指向该文件编译 `@tailwind base; @tailwind components; @tailwind utilities;`，再执行：

```bash
uv run --with playwright python tests/browser_dashboard.py \
  --baseline --baseline-css /tmp/agent-todo-baseline.css
```

设计令牌、Markdown 安全边界和依赖校验信息见 [看板维护约定](dashboard-design.md)。本报告与截图适用于 Chromium 的这两档视口；未声明其他浏览器或生产部署已验证。
