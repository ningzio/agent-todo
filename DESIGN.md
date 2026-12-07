---
name: "AgentTodo"
description: "浅蓝底、白卡片的中文任务看板"
colors:
  canvas: "#f1f4fa"
  surface: "#ffffff"
  surface-subtle: "#f5f7fc"
  surface-hover: "#e9efff"
  text: "#24334d"
  muted: "#5f6c82"
  border: "#dde3ee"
  control-border: "#8c97ab"
  primary: "#375cce"
  primary-hover: "#3155c2"
  blue: "#246aaf"
  blue-bg: "#e9f2fe"
  amber: "#96501e"
  amber-bg: "#fff0e2"
  green: "#35785a"
  green-bg: "#e9f4ed"
  red: "#b42318"
  red-bg: "#fff1f0"
  danger-border: "#d5a19b"
  scrim: "#24334d47"
  purple: "#7750a6"
  purple-bg: "#f2eafa"
typography:
  page-title:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "28px"
    fontWeight: 650
    lineHeight: 1.4
    letterSpacing: "-.025em"
  detail-title:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "28px"
    fontWeight: 650
    lineHeight: 1.5
  headline:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1.25rem"
    fontWeight: 650
    lineHeight: 1.5
  title:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1rem"
    fontWeight: 650
    lineHeight: 1.6
  input:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1rem"
    fontWeight: 400
    lineHeight: 1.6
  reading:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".9375rem"
    fontWeight: 400
    lineHeight: 1.8
  task-title:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".9375rem"
    fontWeight: 600
    lineHeight: 1.8
  body:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".875rem"
    fontWeight: 400
    lineHeight: 1.6
  section-title:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".875rem"
    fontWeight: 650
    lineHeight: 1.6
  label:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".8125rem"
    fontWeight: 550
    lineHeight: 1.6
  metadata:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".8125rem"
    fontWeight: 400
    lineHeight: 1.6
  label-small:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".75rem"
    fontWeight: 550
    lineHeight: 1.6
  metadata-small:
    fontFamily: "\"Jakarta\", \"Noto SC\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".75rem"
    fontWeight: 400
    lineHeight: 1.6
  code:
    fontFamily: "ui-monospace, \"SFMono-Regular\", Consolas, \"Liberation Mono\", monospace"
    fontSize: ".9em"
    fontWeight: 400
rounded:
  xs: "4px"
  sm: "6px"
  default: "8px"
  panel: "9px"
  card: "12px"
  drawer: "14px"
spacing:
  space-1: "4px"
  space-2: "8px"
  space-3: "12px"
  space-4: "16px"
  space-5: "20px"
  space-6: "24px"
  space-8: "32px"
  space-10: "40px"
components:
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.surface}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "6px 12px"
  button-primary-hover:
    backgroundColor: "{colors.primary-hover}"
  button-secondary:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "6px 12px"
  button-secondary-hover:
    backgroundColor: "{colors.surface-hover}"
  button-quiet:
    backgroundColor: "transparent"
    textColor: "{colors.muted}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "6px 12px"
  button-danger:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.red}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "6px 12px"
  button-danger-hover:
    backgroundColor: "{colors.red-bg}"
  input:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    typography: "{typography.input}"
    rounded: "{rounded.sm}"
    padding: "8px 10px"
  task-card:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    typography: "{typography.task-title}"
    rounded: "{rounded.card}"
    padding: "15px 16px 0"
  blocked-zone:
    backgroundColor: "{colors.amber-bg}"
    textColor: "{colors.amber}"
    rounded: "{rounded.panel}"
    padding: "12px 17px 0"
  status-blocked:
    backgroundColor: "{colors.amber-bg}"
    textColor: "{colors.amber}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  status-review:
    backgroundColor: "{colors.purple-bg}"
    textColor: "{colors.purple}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  status-running:
    backgroundColor: "{colors.blue-bg}"
    textColor: "{colors.blue}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  status-success:
    backgroundColor: "{colors.green-bg}"
    textColor: "{colors.green}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  status-failed:
    backgroundColor: "{colors.red-bg}"
    textColor: "{colors.red}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  status-neutral:
    backgroundColor: "{colors.surface-hover}"
    textColor: "{colors.muted}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  task-navigation:
    textColor: "{colors.text}"
    typography: "{typography.metadata-small}"
  file-row:
    backgroundColor: "{colors.surface-subtle}"
    textColor: "{colors.text}"
    typography: "{typography.metadata}"
    rounded: "{rounded.sm}"
    padding: "12px 8px"
  drawer:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    rounded: "{rounded.drawer}"
    width: "min(970px, 100%)"
    height: "100%"
  notice:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.surface}"
    typography: "{typography.metadata}"
    rounded: "{rounded.default}"
    padding: "12px 16px"
---

# Design System: AgentTodo

## Overview

**Creative North Star: "看板流"**

AgentTodo 以浅蓝工作底、白色任务卡和清晰的中文层级呈现异步工作的流向。蓝色主操作保持克制，琥珀阻塞区与紫色待验收提示突出需要决策的工作；执行节点与同步时间为任务提供上下文。

界面用轻投影区分可打开的任务卡，用分隔线和空间组织详情内容。自托管 Plus Jakarta Sans 与 Noto Sans SC 保持中英文排版一致；图像来自任务附件，界面不添加装饰性图像、渐变或玻璃效果。

**Key Characteristics:**

- 浅蓝工作底、白色任务卡与蓝色主操作。
- 状态流向清楚，阻塞独立置顶，验收入口明确。
- 自托管中英文字体，紧凑元数据与舒展阅读正文并存。
- 轻投影任务卡、浮动详情面板与前置附件预览。

## Colors

低饱和浅蓝与白色构成工作区，深蓝灰保证阅读层级；语义颜色只用于状态、操作和反馈。前置令牌与样式表中的同名自定义属性保持一致，是数值来源。

### Primary

- **操作蓝**（`primary`、`primary-hover`）：主按钮、当前导航和提示条；悬停略加深。
- **执行蓝**（`blue`、`blue-bg`）：运行、链接、执行进度、文本选择与键盘焦点。

### Secondary

- **验收紫**（`purple`、`purple-bg`）：待验收状态、卡片操作带和手机当前列提示。
- **阻塞琥珀**（`amber`、`amber-bg`）：置顶阻塞区、待答复问题和过期进度提示。
- **完成绿**（`green`、`green-bg`）：完成状态与节点在线反馈。
- **错误红**（`red`、`red-bg`、`danger-border`）：失败、紧急优先级、人工处理提示与危险操作。

### Neutral

- **浅蓝画布**（`canvas`）：承托看板卡片与工具行。
- **白色内容**（`surface`）：任务卡、顶部栏、侧栏与详情面板。
- **浅层辅助底**（`surface-subtle`、`surface-hover`）：附件、阅读块、计数、悬停与中性状态。
- **蓝灰主文与次文**（`text`、`muted`）：标题、正文和辅助元数据。
- **内容与控件边界**（`border`、`control-border`）：浅分隔线及较清楚的输入边界。
- **蓝灰遮罩**（`scrim`）：打开详情时保留看板位置与任务上下文。

### Named Rules

**The 状态双编码 Rule.** 状态色始终伴随中文状态文字与圆点或图标；颜色不单独承担状态含义。

## Typography

**界面字体：** Plus Jakarta Sans（CSS 字体名 `Jakarta`）与 Noto Sans SC（`Noto SC`），均从 `server/web/fonts/` 自托管，使用可变字重和 `font-display: swap`。拉丁与中文按字体自身覆盖范围应用；其余字符依次回退至平台系统无衬线。**代码字体：** 系统等宽，回退至 SFMono-Regular、Consolas 与 Liberation Mono。

标题、正文和元数据共享字族，以字号、字重与行距建立层级。时间、计数和任务编号使用等宽数字；任务标题与长文件名允许换行。

### Hierarchy

- **页面与详情标题**：`page-title` 与 `detail-title`；手机分别收为（26px）和（22px），登录标题使用（1.5rem）。
- **阅读标题**：`headline` 与 `title`；Markdown 一级、二级标题较大，其余标题保持正文附近的尺度。
- **任务标题**：`task-title`；编号和执行端在其上，最近进度在其下。完成卡片标题降为界面正文字号。
- **长文与表单**：`reading` 的行距支持结果阅读，`input` 保持输入清楚；手机搜索与状态选择也使用输入字号。
- **界面正文与小标题**：`body` 与 `section-title`；不通过展示型大字放大辅助元数据。
- **控件与元数据**：`label`、`metadata`、`label-small`、`metadata-small`；小型时间和状态代码可使用（11px）。
- **代码**：`code`；相对于所在阅读区域缩小，长内容可换行。

## Layout

桌面顶部栏高（69px），白色左侧快捷栏宽（67px）；工作区从快捷栏右侧开始，内边距（30px 29px）。任务标题、工具行、阻塞区与看板依次排列。间距复用前置 `space-*` 尺度，内容宽度由可用视口决定。

看板固定四列：排队、运行、待验收、完成；列宽使用 `minmax(0, 1fr)`，列间距（19px）。阻塞任务在列上方独占一整行区域。草稿在排队列顶部单独分组，失败与取消在完成列的「已结束」折叠区；列为空时仍保留列标题和空状态。

（701px–1150px）保持四列，列间距收为（12px），缩小卡片与工作区内边距，收起辅助状态代码与节点概览。宽度不超过（700px）时隐藏左侧栏，工作区水平内边距（18px），以状态切换显示单列，默认待验收；阻塞区仍在切换栏上方。搜索与八种状态筛选始终可达，手机不以横向滚动承载看板。

详情为右侧浮动面板，宽度复用 `drawer` 令牌，顶部在页面栏下方留出空间。头部独立，正文滚动；桌面正文内边距（24px 34px），主阅读区与（240px）元数据/事件栏之间留（37px）。中等宽度的辅助栏收为（200px），间距（24px）。手机详情全屏、无圆角、正文内边距（18px），信息栏移至正文后，元数据采用两列。

任务操作条在正文中保持粘性，附件先于描述、验收标准和结果呈现。图片附件两列排布，文件附件占满一行。表单桌面两列、手机一列。手机主要操作与详情关闭按钮至少（44px）；登录内容最大宽度（360px），输入、选择及底部留白照顾触控与安全区域。

## Elevation & Depth

任务卡使用轻投影与白底从浅蓝画布中抬起，悬停略加深。详情使用更明确的投影和背景遮罩，手机菜单使用中等投影；面板内部主要通过间距、浅底与细线分组。失败和取消卡片降低层级，使用细边线替代投影。

### Shadow Vocabulary

- **任务卡**（`--card-shadow`）：`0 2px 6px #2437530b, 0 5px 18px #24375304`。
- **任务卡悬停**：`0 5px 16px #24375318`。
- **浮动详情**：`0 18px 60px #1c2c4b2c`；手机全屏详情去掉投影。
- **手机菜单**：`0 10px 25px #24334d18`。

### Named Rules

**The 工作反馈 Rule.** 动态只反馈控件状态；按钮使用 140ms ease-out 颜色与边线过渡，任务卡使用 150ms ease-out 投影与底色过渡，不添加装饰性入场、位移或循环动效。减少动态设置关闭过渡。

## Shapes

小圆角按用途分工：`xs` 用于状态、计数与行内代码，`sm` 用于按钮、字段、附件和代码块，`default` 用于节点面板与通知，`panel` 用于阻塞区和快捷栏入口，`card` 用于任务卡，`drawer` 用于桌面浮动详情。手机详情保持直角。内容分隔线与控件边线为（1px），状态圆点为（6px），常规线性 SVG 为（16px）、描边（1.7）。

## Components

### Buttons

按钮以清楚边界和小圆角表达操作，图标与文字间距（8px），默认最小高度（36px）。蓝色主按钮、白底次按钮、透明弱按钮和红色危险按钮保持同一结构。悬停改变底色与边线，按下进一步改变底色；禁用时透明度（.55）。键盘焦点为执行蓝（2px）轮廓，偏移（3px）。手机顶部、详情及登录提交按钮采用较高触控尺寸。

### Status & Counts

状态标签显示圆点和中文文字，颜色与状态角色一致；待提议、排队和取消使用中性灰。看板列标题同时显示图标、中文名称、计数与桌面状态代码。计数使用等宽数字，筛选标签计数带浅底；完成、失败和取消都保留明确状态文字。

### Task Cards

卡片顶部显示任务编号与执行端，其下是标题和最近进度一句话；阶段与优先级、worker 与时间分层排列。进度摘要先经安全 Markdown 转为纯文本，最多显示两行，完整内容进入详情。待验收卡片使用紫色细轮廓和「查看结果与附件」操作带，完成卡片弱化标题，紧急优先级使用错误红。整卡支持指针、Enter 和空格打开详情。

### Blocked Zone

阻塞任务置于看板上方的琥珀区域，显示问题、执行端、worker、优先级与查看入口，多个阻塞任务用细线分隔。手机保持相同位置，并将右侧入口收为图标；区域自身不再嵌套有投影的任务卡。

### Inputs / Fields

表单标签置于白底字段上方，标签与字段间距（8px），边线比内容分隔线清楚。输入和选择字段最小高度（44px）；多行字段可垂直调整，最小高度（90px）。搜索框为图标与输入共用边界，获得焦点时整组显示轮廓；桌面紧凑搜索与状态选择高（36px），手机升为（44px）并采用（16px）文字。错误文字使用红色，提示保持元数据层级。

### Navigation & Filters

顶部栏承载品牌、当前任务流和发件箱、刷新、退出；左侧快捷栏提供看板、新建与发件箱入口。工作区保留「全部任务」「待我处理」「运行中」范围标签、搜索和完整八状态选择，选中范围使用下划线与文字加重。手机以菜单展开顶部操作，状态切换只改变可见列，不隐藏置顶阻塞区。搜索后当前列没有结果时，自动切换至首个有结果的列；搜索命中失败/取消或直接筛选这些状态时打开「已结束」。

### Workers

节点概览紧凑显示在线圆点、名称与并发，展开后列出节点、在线文字、心跳、能力与并发信息。名称与能力可省略，其余词组自然换行。中等宽度使用执行节点文字入口，手机隐藏概览；页脚继续显示在线节点总数与最近同步时间。

### Detail & Feedback

详情头部持续显示任务编号与标题，正文上部提供状态对应的任务操作和流程条。保留批准、澄清答复、验收、重做、仅重试审查、取消、子任务与提案入口。答复和确认表单保留任务编号、标题与原问题上下文。面板支持关闭、Esc、焦点约束与关闭后恢复焦点。

描述、验收标准、结果与事件采用可展开分节，关闭的内容延迟渲染，长文默认折叠；事件按批次展开。运行中详情自动刷新保留滚动位置、焦点、分节展开状态与已显示附件/事件数量，后台同步也保留搜索输入状态。

### Files & Reading

附件区前置，图片使用缩略图、文件名、大小/类型和独立下载入口；缩略图打开全屏灯箱，保留下载、关闭、Esc 和焦点恢复。图片加载失败显示文字反馈，文件附件保留整行下载。附件分批显示，长文件名换行。

用户内容继续通过转义与安全 Markdown 渲染；Markdown 图片显示为文本，链接限制为允许的协议，附件图片使用既有预览路径。引用、代码块和表格用浅底或细线界定，事件以细竖线、圆点和时间组织。

## Do's and Don'ts

### Do:

- **Do** 使用浅蓝画布、白色卡片和既定语义状态色，保留可见键盘焦点。
- **Do** 保持四列流向、阻塞置顶和八种状态可达；手机使用单列状态切换。
- **Do** 让任务标题与长文件名换行，卡片进度保持紧凑，完整内容进入详情。
- **Do** 前置附件并保留图片预览、独立下载与安全 Markdown。
- **Do** 在自动刷新后保留用户滚动、焦点、筛选和展开状态。
- **Do** 在手机保持主要操作至少 44px 高，输入文字使用 16px。

### Don't:

- **Don't** 使用渐变、玻璃拟态、装饰性动效或无任务用途的图像。
- **Don't** 把阻塞任务藏进普通状态列，或省略草稿、失败与取消入口。
- **Don't** 把手机看板变成横向溢出的四列，或仅通过颜色表达状态。
- **Don't** 为详情分节再套有投影的卡片，或用视觉改版改变任务流转规则。
