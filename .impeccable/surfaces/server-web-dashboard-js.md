---
version: 1
slug: "server-web-dashboard-js"
primary_target: "server/web/dashboard.js"
related_targets: ["server/web/dashboard.css","server/web/index.html"]
---

# Dashboard

Mode: Operate. Target: `server/web/dashboard.js`, `server/web/dashboard.css`, `server/web/index.html`.

桌面主用，手机偶尔查看。看板用于扫描异步任务、优先处理阻塞与验收，并在详情中阅读和操作。保留登录、任务动作、提案审批、子任务、澄清、仅重试审查、取消、附件下载与图片预览、事件、15 秒自动同步及运行中详情 5 秒刷新；安全 Markdown、滚动和焦点连续性都是既有能力。

## Direction contract

**THESIS**: 用固定的四列任务流呈现工作推进，把阻塞从普通列中提出，让需要答复与验收的事项容易被发现。

**OWN-WORLD**: 用户已选定 B「看板流」。浅蓝工作底、白色卡片、深蓝灰文字与蓝色主操作；运行蓝、验收紫、完成绿、阻塞琥珀与错误红各有明确用途。自托管 Plus Jakarta Sans 与 Noto Sans SC；轻投影任务卡、线性 SVG、细分隔线和浮动详情。无渐变、玻璃拟态、装饰性图像或装饰性动效。

**STORY**: 用户先看到独立置顶的阻塞区，再按排队 → 运行 → 待验收 → 完成扫描任务。草稿在排队列顶部独立分组，失败与取消进入完成列的「已结束」折叠区。范围标签、搜索和八状态筛选帮助定位；搜索后当前列无结果时切换到首个有结果的列，命中失败/取消时展开「已结束」。打开任务后，先查看附件、结果与问题，再执行已有动作。自动同步不重置搜索、详情滚动、焦点或展开状态。

**FIRST VIEWPORT**: 桌面白色顶部栏高 69px、左侧快捷栏宽 67px；工作区有标题与节点概览、新建入口、范围标签、搜索和状态选择，其下是横跨看板的阻塞区与四个永久状态列。任务卡按编号/执行端、标题、最近进度、阶段/优先级、worker/时间排列。宽度不超过 700px 时隐藏快捷栏，390px 手机使用默认待验收的单列状态切换，阻塞区保持置顶，页面不横向溢出。详情为右侧 970px 上限的浮动白色面板，桌面主阅读区与元数据/事件栏并列，附件前置；手机全屏单列，保留主要操作与关闭入口。

**FORM**: seed: none (pinned). 用户明确要求「按 T-49 已选定的 B「看板流」方向实现」，批准稿固定本轮方向，不重新选择视觉身份。Code-led，Mode: Operate；以当前 `server/web/dashboard.css` 与 `dashboard.js` 为实现事实。签名交互是从状态卡进入前置附件的详情面板并就地完成决策。状态与筛选即时呈现，不添加 ornamental motion；仅保留短促颜色、边线与投影反馈，遵守减少动态设置。未存储适用于其他页面的 buildPath 偏好。

**FINISH**: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
