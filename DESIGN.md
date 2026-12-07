---
name: AgentTodo
description: 简洁中文任务管理台
colors:
  canvas: "#ffffff"
  surface: "#ffffff"
  surface-subtle: "#f7f8fa"
  surface-hover: "#f0f2f5"
  text: "#20242c"
  muted: "#626b78"
  border: "#e4e7ec"
  control-border: "#858e9b"
  primary: "#24282f"
  primary-hover: "#3c424c"
  blue: "#244bb5"
  blue-bg: "#eef3ff"
  amber: "#8a4b0f"
  amber-bg: "#fff7e8"
  green: "#237149"
  green-bg: "#edf8f1"
  red: "#b42318"
  red-bg: "#fff1f0"
  danger-border: "#d5a19b"
  scrim: "#20242c47"
typography:
  page-title:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1.5rem"
    fontWeight: 650
    lineHeight: 1.4
    letterSpacing: "-.025em"
  headline:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1.25rem"
    fontWeight: 650
    lineHeight: 1.5
  detail-mobile:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1.125rem"
    fontWeight: 650
    lineHeight: 1.5
  title:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1rem"
    fontWeight: 650
    lineHeight: 1.6
  input:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: "1rem"
    fontWeight: 400
    lineHeight: 1.6
  reading:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".9375rem"
    fontWeight: 400
    lineHeight: 1.8
  body:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".875rem"
    fontWeight: 400
    lineHeight: 1.6
  task-title:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".875rem"
    fontWeight: 600
    lineHeight: 1.6
  section-title:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".875rem"
    fontWeight: 650
    lineHeight: 1.6
  label:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".8125rem"
    fontWeight: 550
    lineHeight: 1.6
  metadata:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".8125rem"
    fontWeight: 400
    lineHeight: 1.6
  label-small:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
    fontSize: ".75rem"
    fontWeight: 550
    lineHeight: 1.6
  metadata-small:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"Segoe UI\", \"PingFang SC\", \"Microsoft YaHei\", \"WenQuanYi Zen Hei\", sans-serif"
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
  button-secondary:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "6px 12px"
  button-quiet:
    backgroundColor: "{colors.surface}"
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
  button-primary-hover:
    backgroundColor: "{colors.primary-hover}"
  button-secondary-hover:
    backgroundColor: "{colors.surface-hover}"
  button-danger-hover:
    backgroundColor: "{colors.red-bg}"
  task-row-hover:
    backgroundColor: "{colors.surface-subtle}"
  input:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    typography: "{typography.input}"
    rounded: "{rounded.sm}"
    padding: "8px 10px"
  task-row:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    padding: "16px 8px"
  status-blocked:
    backgroundColor: "{colors.amber-bg}"
    textColor: "{colors.amber}"
    typography: "{typography.label-small}"
    rounded: "{rounded.xs}"
    padding: "2px 6px"
  status-review:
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
    typography: "{typography.label}"
  worker:
    textColor: "{colors.text}"
    typography: "{typography.metadata-small}"
    padding: "2px 0"
  file-row:
    textColor: "{colors.text}"
    typography: "{typography.metadata}"
    padding: "12px 8px"
  drawer:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.text}"
    width: "min(720px, 100%)"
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

**Creative North Star: "Linear/Vercel 式简洁中文管理台"**

AgentTodo 以白色工作区、深灰操作和紧凑中文排版呈现个人任务总控。任务、节点与文件通过对齐、留白和分隔线建立层级；状态色承担信息作用，界面不依赖装饰性图像。

桌面提供并列状态组与右侧阅读面板，手机沿相同内容顺序收为单列。阅读区保留足够行距，元数据保持紧凑，按钮和输入框边界清楚。用户明确排除渐变、玻璃拟态与卡片套卡片。

**Key Characteristics:**
- 白色画布与平面任务行。
- 深灰主操作，文字与图形共同表达状态。
- 系统中文无衬线；阅读、表单和元数据分别设定字号。
- 紧凑节点带、线性 SVG 与整行文件入口。

## Colors

深灰主操作配合白色与浅中性辅助底；彩色用于状态、链接、焦点与信息反馈。前置令牌是颜色的数值来源，名称与样式表中的自定义属性对应。

### Primary

- **深灰操作**（`primary`、`primary-hover`）：主按钮、品牌标记与提示条；悬停略提亮。
- **验收蓝**（`blue`、`blue-bg`）：待验收、链接、执行进度和键盘焦点。

### Secondary

- **阻塞琥珀**（`amber`、`amber-bg`）：阻塞任务、待答复问题和过期进展提示。
- **完成绿**（`green`、`green-bg`）：运行、完成与节点在线。
- **错误红**（`red`、`red-bg`、`danger-border`）：失败、紧急优先级、人工处理提醒与危险操作。

### Neutral

- **白色工作区**（`canvas`、`surface`）：页面、任务行与抽屉共用白色。
- **辅助灰底**（`surface-subtle`、`surface-hover`）：阅读块、悬停、计数与中性状态。
- **主文与次文**（`text`、`muted`）：主要内容及紧凑元数据。
- **分隔与控件边界**（`border`、`control-border`）：内容使用浅边线，表单轮廓与按钮悬停使用较深边线。
- **半透明遮罩**（`scrim`）：右侧面板打开时压低背景工作区。

### Named Rules

**The 状态双编码 Rule.** 状态色始终伴随中文状态文字与圆点或图标；颜色不单独承担状态含义。

## Typography

**界面字体：** 系统无衬线，按平台使用 Apple / Segoe UI，中文回退至 PingFang SC、Microsoft YaHei 与 WenQuanYi Zen Hei。标题与正文共享此字体，不设独立展示字体。**代码字体：** 系统等宽，回退至 SFMono-Regular、Consolas 与 Liberation Mono。

字重以常规正文（400）、控件与标签（550）、任务标题（600）和页面/阅读标题（650）区分。时间、计数和任务编号采用等宽数字。前置令牌保留源文件的 rem / em 单位。

### Hierarchy

- **页面标题**：`page-title`（1.5rem，650，行高 1.4）；任务看板与登录标题。登录标题继承全局行高 1.6。
- **面板与阅读大标题**：`headline`（1.25rem，650，行高 1.5）；抽屉标题和 Markdown 一级、二级标题。
- **手机面板标题**：`detail-mobile`（1.125rem，650，行高 1.5）；600px 以下的抽屉标题。
- **阅读小标题**：`title`（1rem，650，行高 1.6）；Markdown 三级至六级标题。品牌同字号与字重，采用紧字距；手机任务标题同字号、字重 600。
- **输入文字**：`input`（1rem，400，行高 1.6）；所有输入、选择和多行文本字段。
- **长文阅读**：`reading`（.9375rem，400，行高 1.8）；详情中的描述、验收、结果与问题正文。
- **界面正文与标题**：`body`（.875rem，400，行高 1.6）、`task-title`（同字号，600）与 `section-title`（同字号，650）。
- **控件与次要内容**：`label` / `metadata`（.8125rem，550 / 400，行高 1.6）；按钮、字段标签、摘要、事件和文件行。分组及导航标题同字号、字重 600。
- **紧凑标签与元数据**：`label-small` / `metadata-small`（.75rem，550 / 400，行高 1.6）；状态、编号、节点、时间与提示。节点名称与小分节标签使用字重 600。
- **代码**：`code`（.9em，系统等宽）；相对于所在阅读区域缩小，不另设固定字号。

## Layout

工作区居中，最大宽度（1680px），桌面内边距（32px）。顶部工具栏最小高度（64px），品牌与既有操作两端对齐。标题、节点带、任务工具行与状态组按纵向顺序排列。间距使用前置 `space-*` 尺度；4px / 8px 用于局部，16px / 24px 用于控件与内容组，32px / 40px 用于大区间。

可见状态组在桌面等宽排列，列间距（24px）；1100px 以下改为两列，节点带垂直排列；600px 以下改为单列，工作区水平内边距（16px），任务行取消水平内边距。360px 以下顶部操作排列为两列。节点的状态、心跳与并发词组完整换行；长节点名称与能力名允许省略。

右侧抽屉宽度为 `min(720px, 100%)`；头部与正文分离，正文独立滚动。桌面正文内边距（24px），手机（16px），手机抽屉全宽。任务操作条在正文中保持粘性，两个层级之间以分隔线界定。表单默认两列字段，600px 以下一列。登录内容宽度上限（360px），垂直居中且没有外层卡片。

手机顶部操作、空组开关和抽屉按钮最小高度（44px），抽屉关闭按钮为（44px × 44px）；输入与选择字段在各尺寸均至少（44px）高。底部内边距与通知位置照顾安全区域。

## Elevation & Depth

界面不使用投影。白色区域由浅边线、辅助底色和间距组织；悬停只改变底色或边线。抽屉通过半透明遮罩、右侧位置和左边线建立层级，固定通知位于其上。任务操作条使用白底保持文字清楚。按钮和任务行只使用（140ms ease-out）颜色过渡；减少动态设置关闭过渡。

### Named Rules

**The 平面分组 Rule.** 任务与节点使用分隔线和空间分组；不为它们增加外框卡片或嵌套卡片。

## Shapes

小圆角按用途分工：`xs` 用于状态、计数、进度与行内代码，`sm` 用于按钮、字段、品牌标记和代码块，`default` 用于固定通知。任务行、节点带、问题区、文件行与抽屉保持平直轮廓。内容分隔线与控件边线均为（1px）。状态圆点为（6px）圆形；常规图标使用（16px）线性 SVG，描边（1.7），小型元数据图标随密度缩小。

## Components

### Buttons

按钮使用 `sm` 圆角，水平图标与文字间距（8px），默认最小高度（36px），内边距（6px 12px）。深灰主按钮、白底次按钮、透明边线的弱按钮和红色危险按钮使用同一结构。悬停改变底色和边线，按下进一步改变底色；禁用时透明度（.55）。键盘焦点为蓝色（2px）轮廓，偏移（3px）。手机顶部、抽屉与登录提交按钮采用较高触控尺寸。

### Status & Counts

状态标签采用 `xs` 圆角、紧凑字号与（2px 6px）内边距，显示圆点和中文状态。阻塞用琥珀色，待验收用蓝色，运行/完成用绿色，失败用红色，排队/提议/取消用中性灰。状态组标题使用彩色文字与图标，不加色底。计数使用浅灰底，最小尺寸（22px）。

### Task Rows

任务以平面行排列，只在底部设分隔线；桌面内边距（16px 8px）。编号与优先级在上，标题、进度或摘要居中，状态与阶段在下。摘要保持紧凑正文排版，最多五行，摘要内列表项不额外增加行间距。完整 Markdown 在详情阅读区呈现。悬停与键盘焦点使用辅助灰底，按下使用更深辅助灰；不增加投影或圆角外框。

### Inputs / Fields

字段以中文标签置于上方，标签与字段间距（8px）。白底、较深控件边线、`sm` 圆角，内边距（8px 10px）；输入文字使用 `input` 角色。占位文字使用次文色且保持不透明。多行字段可垂直调整，最小高度（90px）；焦点复用蓝色轮廓。错误文字使用红色，提示使用紧凑元数据。

### Navigation

顶部导航承载既有按钮操作。任务工具行中的“全部任务”使用（2px）深灰下划线与计数，不引入其他页面导航模式。空组开关默认无边框，悬停有辅助底；展开后有浅边线、辅助底与旋转的箭头。手机允许操作换行。

### Workers

节点信息是无外框的文本带，整体仅用上下分隔线。每个节点由线性图标、名称、在线文字/圆点、心跳、能力和并发组成，使用紧凑字号；名称、能力可省略，其他词组保持完整。手机缩小组内间距并自然换行。

### Drawer & Feedback

任务详情头部持续显示任务编号与标题；正文包含元数据、粘性操作条和按分隔线组织的阅读区域。答复、重做与取消表单保留任务编号、标题与返回任务入口；答复附带只读原问题，问题区采用琥珀浅底。面板保留关闭按钮、Esc 关闭、焦点约束与关闭后的焦点恢复。

### Files & Reading

附件是上下分隔的整行链接，最小高度（68px），由文件图标、文件名、大小/类型和下载入口组成。文件名使用链接蓝，元数据与下载提示为次文色；悬停与焦点使用辅助灰底。长文件名换行，不生成图片缩略图。Markdown 的引用、代码块和表格用浅底或细线界定；事件以细竖线、圆点和时间组织。

## Do's and Don'ts

### Do:
- **Do** 使用现有中性底色、语义状态色和可见键盘焦点。
- **Do** 让任务标题与长文件名换行，保留摘要的五行上限。
- **Do** 在手机布局保持主要操作至少 44px 高，表单文字使用输入字号。
- **Do** 在答复表单保留任务编号、标题和只读原问题。

### Don't:
- **Don't** 使用渐变、玻璃拟态或卡片套卡片。
- **Don't** 用投影替代现有任务、节点和文件的平面分隔。
- **Don't** 仅通过颜色传达状态，或把辅助元数据放大为展示标题。
