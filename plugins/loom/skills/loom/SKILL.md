---
name: loom
description: >-
  Work with Loom workflows, tasks, results, and artifact references while
  preserving attempt binding, idempotency, credential isolation, and the
  asynchronous event boundary. Use when an agent is asked to create, execute,
  inspect, review, or monitor Loom work.
---

# Loom work

Start by reading the live Loom MCP tool list and the task or workflow state.
Use only operations actually exposed by that connection. The names below are
the target list in the T-860 task description, not confirmed final runtime
tools. T-860 is blocked pending an approved isolated test setup, so confirm
the final list after its implementation is delivered.

## Choose the workflow

- For scheduling, use `workflow_create`, `workflow_cancel`, `task_create`,
  `workflow_get`, and `task_list` as appropriate.
- For task execution, use `task_claim`, `task_start`, `task_progress`,
  `task_submit`, `task_heartbeat`, `task_get`, `task_block`, `task_clarify`,
  `task_rework`, and `task_fail`.
- For review and results, use `task_review` and `result_get`.
- For subscriptions and asynchronous progress, use `subscribe`, `events_poll`,
  and `workflow_wait`.
- For agent and token administration, the T-860 task description names
  `agent_register`, `token_create`, `token_revoke`, and `token_list`. Its
  description also adds `agent_list` and grant management. The final tool names
  for grant management are not specified here. Use the actual live tool list
  and do not infer names.
- Artifact operations support chunked reads and writes. Their final tool names
  are not specified in the T-860 task description. Use the live tool list.

See [workflows](references/workflows.md) for the call order, binding, and
idempotency rules.

## Bind every execution to its attempt

Keep task, attempt, fence, and revision values from the live Loom result on all
execution calls that accept them. Never substitute a remembered attempt or
copy a binding from another task. If a call reports a stale attempt, refresh
the task through the authorized tool and follow the server's retry contract.

Use an `idempotency_key` for creation and submission calls where the final
contract requires it. If a response is lost, read current state or poll for
the committed result before attempting the operation again. A lost reply does
not establish that the operation failed.

## Handle artifacts by reference

Pass artifact references with `artifact_id`, SHA-256, byte size, and media
type. Do not inline large payloads or treat a reference as permission to read
the bytes. Follow the returned authorized HTTP or chunked-read flow, preserve
offsets, and verify the full byte count and digest. For worker jobs, stage
downloaded inputs in `.loom/inputs/` and upload produced files from
`.loom/outputs/` through the authorized artifact write flow.

See [attachments](references/attachments.md) for the transfer checklist.

## Respect the asynchronous boundary

Notifications can be delivered to an existing session, but an empty cloud
agent session cannot be actively awakened by a notification. Use
`events_poll` with its cursor and `workflow_wait` for long polling to discover
updates. After a missed notification, poll and inspect durable task, workflow,
or result state. Do not rerun work merely to recreate a notification.

See [Cue cloud behavior](references/cue-cloud.md) for recovery guidance.

## Protect credentials and approvals

Use the per-attempt stdio MCP proxy when the daemon provides it. The proxy
filters tools and injects the active task, attempt, and fence. A real PAT must
not enter child-process arguments, child-process environments, or
`mcpServers.*.env`. Do not inherit host-global MCP configuration into a task
session. Preserve the user's approval gates and never use bypass flags or
unrestricted approval settings to evade them.
