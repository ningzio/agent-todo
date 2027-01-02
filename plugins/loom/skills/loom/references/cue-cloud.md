# Cue and cloud-agent asynchronous behavior

## Empty sessions cannot be awakened by notification

The notification path is not an active wake-up mechanism for an empty cloud
agent session. A running session may receive a notification, but an agent
that is not polling cannot be assumed to start because one was sent.

Use `subscribe` when the session needs the subscription relationship, then
poll with `events_poll` and its cursor. Use `workflow_wait` when waiting for a
workflow transition using the server-supported long-poll behavior. Keep the
cursor returned by Loom and resume from it after reconnecting.

## Recover after a missed notification

1. Poll from the last durable cursor with `events_poll`.
2. Read the current workflow or task state with the available read tools.
3. Read the durable result with `result_get` when a result is available.
4. Continue from the current state. Do not repeat a committed create or submit
   operation just because its notification or reply was missed.

Loom commits result state and notification delivery separately. A failed
notification can be retried without rerunning the task. The kernel state
transition is authoritative.

## Scope of notifications

Notifications are a delivery hint for connected cloud agents such as Cue,
Dot, or Muse. They do not replace cursor-based event recovery or task/result
reads. Do not report work complete based only on a notification payload.
