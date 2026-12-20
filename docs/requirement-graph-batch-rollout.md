# Osaka Requirement Graph rollout

## Default routing

`REQUIREMENT_GRAPH_DEFAULT_ROUTING_ENABLED` defaults to `true`. When enabled,
the Hub creates, seals, and activates a Requirement Graph in the same database
transaction when a task enters the queue through creation or proposal approval
and all of these conditions hold:

- The task is a published, standalone `simple` task with no
  parent, task dependencies, subtasks, prior attempts, artifacts, or legacy
  lease.
- Its frozen plan has exactly one stage assigned to Codex. The stage is the
  workspace-write `execute` stage, with no human gate or verdict requirement.
  A repository, when supplied, must be in the Hub repository allowlist.
- Its preferred worker is unset or `osaka-a1-01`. Graph claims for these tasks
  are restricted to `osaka-a1-01`, including after the routing switch is
  disabled.

The packaged `research` preset uses Antigravity. Codex-routed research stays on
legacy dispatch because its stage is read-only. This applies when the task is
created and when a research proposal is approved. Other executors, pinned work
for another worker, and unsupported task shapes stay on the legacy dispatcher.
`design_first`, `dev_review`, and other multi-stage workflows remain legacy
because their design gates, review and verdict handling, and cross-stage rework
paths have not been migrated in this expansion.

The default graph path does not use the batch allowlist or its three-task
cohort count. A task that is out of scope stays legacy. If graph mapping or
validation cannot safely activate an otherwise eligible task, the graph
savepoint is rolled back and the task stays legacy with a
`requirement_graph_default_route_fallback` event. Other activation errors
abort task creation or proposal approval, so a queued task cannot be dispatched
by both schedulers. Read-only tasks are out of scope and remain on legacy
dispatch without a fallback event.

Set `REQUIREMENT_GRAPH_DEFAULT_ROUTING_ENABLED=false` to route future eligible
tasks through legacy dispatch. Already active graphs keep graph ownership and
continue through the Osaka worker. The switch does not rewrite graph or task
history. Human acceptance remains Dashboard-only through the existing graph
acceptance flow.

## Legacy canary and batch controls

The single-task canary and explicit batch gate remain available while the
default route is rolled out. Batch tasks still require
`REQUIREMENT_GRAPH_BATCH_ENABLED=true`, a unique
`REQUIREMENT_GRAPH_BATCH_ROLLOUT_ID`, and a comma-separated
`REQUIREMENT_GRAPH_BATCH_TASK_IDS` allowlist. A batch admits at most three
standalone, one-stage, read-only Codex research tasks and at most one
nonterminal batch task across rollouts. Claims are limited to `osaka-a1-01`.
Allowlist data and historical rollout rows are not migrated or deleted.

Explicit batch admission still creates a read-only graph Node. Worker adapters
fail closed before launch when they cannot prove physical filesystem isolation.
Until that isolation is implemented and verified, enabling a read-only batch
will admit tasks that the worker will reject. The default route exclusion does
not change explicit batch/canary admission, active graph ownership, worker
authorization, or human acceptance gates.

The three-task cumulative limit now applies only to new admission. Reaching
three admitted tasks does not trip the persistent breaker when a task reaches
`awaiting_acceptance`, so an orchestrator can request graph rework while the
existing rollout remains open. A later admission beyond the limit is rejected
with `graph_rollout_limit_reached` and does not close the gate for existing
members. Concurrency overrun, worker heartbeat loss, lease expiry, graph
failure/blocking, duplicate claim/result, result mismatch, and notification
suppression/delivery failure continue to trip the persistent batch breaker.

## Monitoring and rollback

The authenticated `GET /api/admin/requirement-graph/batch-rollout` endpoint
continues to report the explicit batch rollout. Default-routed tasks are
visible in task history and their graph state. A default-route fallback is
recorded as a task event.

Turning the default routing switch off affects new tasks only. Existing
Requirement Graphs are never rewritten to legacy. Batch breaker trips remain
persistent per rollout ID. A new explicit cohort requires a new rollout ID
and allowlist. No production configuration, allowlist data, worker service,
or Hub deployment is changed by this repository task. Production rollout
requires the separately assigned Hub and Osaka worker alignment.
