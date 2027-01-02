# Loom workflow and task operations

## Tool names

The following operation names appear in the T-860 task description. Confirm
the live server's `tools/list` result before use because T-860 has not yet
published its final implementation.

| Purpose | Names in the T-860 task description |
| --- | --- |
| Workflow scheduling | `workflow_create`, `workflow_cancel`, `task_create`, `workflow_get`, `task_list` |
| Execution | `task_claim`, `task_start`, `task_progress`, `task_submit`, `task_heartbeat`, `task_get`, `task_block`, `task_clarify`, `task_rework`, `task_fail` |
| Review and result | `task_review`, `result_get` |
| Subscription and polling | `subscribe`, `events_poll`, `workflow_wait` |
| Agent and token administration | `agent_register`, `token_create`, `token_revoke`, `token_list` |

The T-860 description also mentions `agent_list` and grant management. It does
not give final grant-management operation names. Artifact reads and writes are
chunked, but their tool names are also not specified in that task description.
Use the final live tool list for these surfaces and do not invent names.

## Typical execution sequence

1. Inspect the task and workflow with the available read tools.
2. Claim the task and retain the returned task, attempt, fence, and revision
   bindings.
3. Start the attempt and report progress or heartbeat using that binding.
4. Read authorized input artifact references and fetch their bytes as described
   in [attachments](attachments.md).
5. Submit the result with the required idempotency key and current attempt
   binding.
6. Read the durable result or task state to confirm completion.

The available tools and required fields are authoritative. This sequence is a
guide, not permission to call absent tools or omit a required field.

## Binding and idempotency

Execution calls carry the current attempt or revision binding wherever the
tool contract requires it. A stale binding must not be retried with guessed
values. Refresh the live state and follow the server's retry response.

Creation and submission operations use an `idempotency_key` where required.
If a reply is lost, query current state before retrying. Loom separates
committing a result from sending a notification, so a missing notification is
not a reason to submit the same work again.
