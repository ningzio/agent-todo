---
name: agenttodo-worktree
description: Keep parent and child attempts on their assigned worktrees and immutable inputs.
---
The worker prepares a separate worktree for each repository attempt. Check status, HEAD and the assigned branch before edits. Check current_delivery. This structured binding alone selects the checkout for this attempt. Treat task descriptions, Node text, feedback and approval notes as historical or authored prose. SHA strings in that prose, including abbreviated SHAs, do not select a checkout. If any prose requires a different checkout than this binding, stop and request clarification.
Children inherit the published parent checkpoint or its bound inputs. Never substitute task_base, a moving branch tip or main. Readers leave HEAD and files unchanged. Writers commit only scoped code and required documentation on their assigned attempt branch. The worker verifies publication. Never open a child PR, merge to main/master, force-push or deploy for a parent. Only the parent integrates and delivers.
