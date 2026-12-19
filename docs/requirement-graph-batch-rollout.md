# Requirement Graph batch rollout

The batch rollout is a separate, opt-in path from the existing single-task
`[CANARY]` flow. Both are disabled by default and cannot be enabled together.
This feature does not automatically migrate an opted-in task back to the legacy
dispatcher after a graph has been created.

## Eligibility and limits

Configure `REQUIREMENT_GRAPH_BATCH_ENABLED=true`, a unique
`REQUIREMENT_GRAPH_BATCH_ROLLOUT_ID`, and an explicit comma-separated
`REQUIREMENT_GRAPH_BATCH_TASK_IDS` allowlist. The Hub admits at most three tasks
per rollout ID and at most one nonterminal batch task across rollouts at a time.
An attempt to exceed either limit trips that rollout's persistent breaker.
Only tasks created from the configured task IDs can enter the graph path;
unlisted tasks continue using the legacy path.

Each admitted task must be a new standalone `research` task with immediate
notifications, exactly one read-only Codex `research` stage using
`gpt-6.3-astra`, no code-write/push, merge, deploy, or other non-read-only
permissions, no prior attempts/artifacts/dependencies, and no subtasks. Graph
claims are restricted to worker ID `osaka-a1-01`; other workers, including Mac,
cannot claim these Nodes. The graph remains one non-expandable read-only Node.
The existing `MUSE_EMAIL` recipient and normal notification rendering are used;
the batch adds no recipient or channel setting.

## Monitoring

Use the authenticated `GET /api/admin/requirement-graph/batch-rollout` endpoint
to inspect the current configured rollout ID, gate state, admitted/active task
IDs, first trip reason, affected task IDs, and recent trip events. Add the
`rollout_id` query parameter to inspect a previous rollout. A first trip also
emits a `requirement_graph_rollout_tripped` event on affected tasks.

The breaker closes on worker heartbeat loss, graph lease expiration, graph
failure/blocking, duplicate claim/result or result-state mismatch, notification
suppression/delivery failure, concurrency overrun, or cumulative-limit reach.
Existing notification retry scheduling remains unchanged. Once the third
admitted task reaches graph acceptance, the gate closes before another graph
claim can begin.

## Rollback and re-arm

An automatic trip is persisted in the Hub database per rollout ID, so a Hub
restart cannot reopen that rollout. `REQUIREMENT_GRAPH_BATCH_ENABLED=false` is
the manual kill switch; apply it through the normal deployment process. Closing
the gate blocks new graph drafts and claims. A running attempt may renew and
submit its result; existing graph state is never rewritten as legacy. A batch
lease expiry is fenced and fails the task without an automatic retry. The
orchestrator handles blocked/failed or inconsistent tasks; the Hub does not
rerun or reassign them automatically.

After Wally reviews the recorded trip and affected tasks, a new cohort requires
a new unique rollout ID and an explicit allowlist. Do not reuse a tripped ID or
re-arm by simply restarting the service. This repository change does not enable
the production gate, change production environment/Compose settings, or restart
the Hub; those actions remain with Wally after acceptance.
