---
name: agenttodo-task-wip-recovery
description: "仅在任务明确授权保全既有未提交工作时，逐路径核验并发布指定 WIP，避免误暂存、改写或丢失内容。"
---

# AgentTodo 指定 WIP 保全

## 适用场景
任务明确要求抢救、保全或移交已有 task-branch 未提交文件，且允许检查文件内容时使用。只保留现有内容，不承担普通实现、变基或含糊范围下的发布。

## 操作步骤
1. 核对任务、attempt、目标 worktree、分支、预期 base SHA 和远端任务分支。分支/基线不符或远端已前进时停止并报告，等待负责人决定。
2. 清点 staged、unstaged、deleted、untracked 路径。分别查看 index diff、worktree diff 和 untracked 内容，逐路径与任务允许清单比对。未解释或超范围文件保持原样。
3. 对拟保全文件计算 SHA-256。部分暂存文件要比较 staged hunks、unstaged hunks 和完整 worktree 内容。范围不清或任务不允许检查必要内容时，不暂存并请求澄清。
4. 仅对已审阅且获准的路径显式暂存。检查 cached 文件列表、完整 staged diff 和 stat，确认范围与哈希清单一致。不要用 git add -A 或 git add .。
5. 仅提交到已确认任务分支，并按授权普通推送。不得 amend、rebase、force-push、切换/更新 main，或处理不明远端变化。
6. 对照提交 tree/blob 与暂存前哈希，运行 git diff --check，并核实本地 HEAD、远端 task branch 和 git ls-remote 返回同一 SHA。未运行测试明确标为未验证。
7. 交接列出起始 branch/base、保全路径与哈希、提交和远端 SHA、未纳入路径、测试状态和下一负责人。

## 注意事项
- 紧急程度不能扩大暂存范围。每个路径都要有任务授权依据。
- 名称相同或 worktree 干净都不能证明内容已保全，需核对 staged/unstaged/untracked 内容和提交 blob。
- 文件含范围外 hunk 时不能按路径暂存后假设安全。
- 与一般 task-branch-handoff 并存，只适用于授权的 WIP 救援。

## 验证方法
所有纳入路径可追溯到任务清单，提交文件哈希与保全前一致，远端 ref 与本地 HEAD 相同，未验证内容和剩余文件已标明。
