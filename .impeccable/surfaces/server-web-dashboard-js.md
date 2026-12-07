---
version: 1
slug: "server-web-dashboard-js"
primary_target: "server/web/dashboard.js"
related_targets: ["server/web/dashboard.css","server/web/index.html"]
---

# Dashboard

Mode: Operate. Target: `server/web/dashboard.js`, `server/web/dashboard.css`, `server/web/index.html`.

桌面主用，手机偶尔查看。现有状态分组与详情抽屉继续承担浏览和操作；保留空组展开、任务动作、登录、附件、15 秒自动同步与运行中详情 5 秒刷新。没有新增搜索、过滤、上传或导航模式。

## Direction contract

**THESIS**: 让任务先于基础设施进入视线。把节点信息与状态组整理为平面工作区，靠对齐、留白、分隔线表达层级。

**OWN-WORLD**: 白色内容、浅中性辅助底、深灰主操作、蓝色验收与链接、琥珀色阻塞、绿色完成、红色错误。系统中文无衬线；平面任务行、紧凑节点带、统一线性 SVG、清晰按钮及文件行。没有渐变、玻璃、装饰图表或卡片套卡片。

**STORY**: 用户识别待处理事项和同步时间，扫描状态组，打开任务阅读结果与附件，再使用现有操作。打开后的任务编号持续可见；答复保留原问题。任务操作只改变视觉位置，不更改请求或流转。

**FIRST VIEWPORT**: 桌面顶部品牌与四项既有操作，工作区标题/同步、紧凑节点带和任务工具行，其下等宽状态组。手机沿 DOM 顺序重排为单列，收紧头部以提前显示任务；任务标题可换行，触控控件至少 44px。详情右侧抽屉，手机全宽；阅读区与文件行明确分组，操作区随正文滚动保持可用。

**FORM**: seed: none (pinned). 用户明确指定「Linear/Vercel 式简洁中文管理台」及任务列表、详情、附件、空状态和登录页，并约束「功能不变」「交互逻辑都不改」。这些约束固定本轮视觉方向与页面组织，不举行替代身份投票。Code-led；未存储面向其他页面的 buildPath 偏好。签名交互是沿现有任务状态组扫描并在右侧抽屉内完成处理；状态变化即时呈现，无入场动效；细微颜色过渡遵守减少动态设置。

**FINISH**: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
