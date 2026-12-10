# Changelog

## Unreleased

- Add Hub-managed serialized merge jobs with worker-side Git prechecks, conflict reporting, safe merge retries, and task-visible merge state.
- Add inline preview for task attachments (images, PDF, HTML, text, audio, and video).

### 优化

- 桌面任务列表和看板不再重复显示侧栏已有的 Hub 版本；窄屏继续保留页脚版本信息。
- 移动端任务筛选控件统一为至少 44px 高，便于触控并保持标签对齐。
- 移动端看板恢复可横向浏览的状态标签，并一次展示一个状态列。

### 新功能

- Workers can drain before a restart: create `~/.agent-todo/worker.drain` to stop new claims, let active tasks finish, and exit for the configured service manager to restart. The dashboard and `list_workers` show draining state; a configurable timeout emits a dashboard event without interrupting sessions.

### 修复

- 会话轮次上限导致执行失败时，自动重试会清除已耗尽的会话引用并新开 thread；普通失败仍续接原会话。
- 移动端看板在筛选或切换视图后自动显示匹配任务所在状态列，并同步状态标签；后台更新保留手动选择的列、标签位置和焦点。
