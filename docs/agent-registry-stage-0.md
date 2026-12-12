# Agent registry and shadow baseline

This document freezes the stage 0 permission vocabulary, attempt audit contract, and the current matching behavior used by the stage 1 shadow report. Schema version 1 is additive. The legacy Worker and Dot routes remain the only dispatchers.

## Permission atoms

| Domain | Fixed atoms |
| --- | --- |
| Task | `task.create`, `task.claim`, `task.submit`, `task.review`, `task.cancel`, `task.assign` |
| Code | `code.read`, `code.write`, `code.push` |
| Sensitive actions | `pr.merge`, `deploy` |
| Visibility | `project.view` |
| Agent management | `agent.list`, `agent.manage` |

Runtime permissions are flat atoms on an Agent and on each ProjectAgentGrant. The registry has no role entity. Project grants copy their permission set when created. The only seeded project IDs are `agent-todo` and `rss-pipeline`.

## Seeded agents and grants

Each listed Agent receives a copied permission set only for the explicitly approved project pairs below. IDs are stable authorization keys. Display names are presentation data. The explicit seed list is confirmed for this shadow model and does not change the legacy dispatcher's actual authorization.

| Agent ID | Type and display name | State | Permissions | Capabilities | Agent concurrency |
| --- | --- | --- | --- | --- | --- |
| `wally-muse` | muse, Wally | active | `task.create`, `task.review`, `task.cancel`, `task.assign`, `project.view`, `agent.list`, `agent.manage`, `code.read`, `pr.merge`, `deploy` | none | unset, not a worker candidate |
| `dot` | dot, Dot | active | `task.create`, `task.claim`, `task.submit`, `code.read`, `project.view` | `dot`, `adviser`, `readonly` | 1 |
| `cue` | cue, Cue | active | `task.claim`, `task.submit`, `code.read`, `project.view` | `cue`, `macos` | read from current worker registration |
| `codex-osaka` | codex, 大阪 Codex | active | `task.claim`, `task.submit`, `code.read`, `code.write`, `code.push`, `project.view` | `codex`, `linux`, `server-ops` | 5 |
| `codex-mac` | codex, Mac Codex | active | `task.claim`, `task.submit`, `code.read`, `code.write`, `code.push`, `project.view` | `codex`, `macos`, `local-dev` | read from current worker registration |
| `agy` | agy, agy | paused | `task.claim`, `task.submit`, `code.read`, `code.write`, `code.push`, `project.view` | `antigravity`, `macos` | read from current worker registration |
| `human-ning` | human, Ning | active | all 14 atoms | none | unset, Human nodes are out of scope |

| Project ID | Explicitly enabled Agent IDs |
| --- | --- |
| `agent-todo` | `wally-muse`, `dot`, `cue`, `codex-osaka`, `codex-mac`, `agy`, `human-ning` |
| `rss-pipeline` | `wally-muse`, `dot`, `cue`, `codex-osaka`, `codex-mac`, `agy`, `human-ning` |

The pairs are individually enumerated in `PROJECT_GRANT_SEEDS`; the seed does not form a project-by-Agent Cartesian product. Cue retains only `task.claim`, `task.submit`, `code.read`, and `project.view`. Dot retains only its confirmed adviser/task permissions. agy has its confirmed permission set and a paused Agent status, so its grant does not make it a candidate.

The seed creates these self-reported instance mappings:

| Instance mapping | Agent ID | Trust |
| --- | --- | --- |
| `muse` + `muse` | `wally-muse` | `legacy_self_reported` |
| `dot` + any executor | `dot` | `legacy_self_reported` |
| `mac-local` + `cue` | `cue` | `legacy_self_reported` |
| `osaka-a1-01` + `codex` | `codex-osaka` | `legacy_self_reported` |
| `mac-local` + `codex` | `codex-mac` | `legacy_self_reported` |
| `mac-local` + `antigravity` | `agy` | `legacy_self_reported` |
| `ui-login` + `human` | `human-ning` | `legacy_self_reported` |

These mappings support shadow comparisons and audit attribution only. Shared Worker credentials and self-reported IDs do not establish identity and are never an authorization basis. Unmapped attempts keep null Agent and AgentInstance IDs and appear in the shadow report. `user_id='ning'` and `workspace_id='default'` are single-user placeholders. Seeded rows have a null `created_by_user_id` because the migration itself is not a user action.

## Node permissions and attempt audit

Workflow nodes carry `required_permissions`, `required_capabilities`, and `session_permissions_max`. The packaged defaults use the following minimum permissions:

| Node kind | Required permissions | Default session maximum |
| --- | --- | --- |
| New default write stage | `task.claim`, `task.submit`, `code.read`, `code.write`, `project.view` | Required set plus `code.push` |
| Read-only execution or research | `task.claim`, `task.submit`, `code.read`, `project.view` | Same set |
| Code review | `task.claim`, `task.submit`, `task.review`, `code.read`, `project.view` | Same set |
| Human gate | `task.review`, `project.view` | Same set |

New write stages with no permission declaration include optional `code.push` in their session maximum. Effective permissions remain the intersection of that maximum, Agent permissions, and the project grant; Agents without push permission cannot gain it. Explicit declarations keep their exact ceiling, with an omitted maximum following the declared required permissions. Frozen task plans are preserved.

The stage history remains the attempt record. New attempt entries snapshot `agent_id`, `agent_instance_id`, mapping source and status, project grant ID, Agent and Project grant permissions, effective session permission ceiling, required permissions, required capabilities, and the Agent capability set. The snapshot describes authorization inputs only. It does not issue a credential. Historical backfill adds identity fields only because no per-Agent project grant existed at the time of those attempts.

The app backfills history in restartable batches of at most 100 task records. Startup initializes the cursor once and resumes from its saved position. An explicit `reset_attempt_backfill()` requests a full rescan. It does not change task status, leases, summaries, results, or event history. It only attributes exact seeded `(worker_id, executor)` pairs and the explicit UI-human mapping.

## Legacy matching baseline

| Path | Current behavior retained by the shadow baseline |
| --- | --- |
| Pull Worker | The Worker asks to claim. The Hub checks queued status, stage executor and capabilities, dependencies, workflow gates, preferred-worker affinity, and the executor list supplied by the Worker before the legacy claim transition. The Worker computes slot availability locally. The shadow report estimates online and capacity state from the latest Worker heartbeat. The claim starts the configured lease, renewed by heartbeats. Expired leases are reclaimed by TaskEngine. |
| Osaka Codex | `osaka-a1-01` with executor `codex` reports `codex`, `linux`, and `server-ops`. The seeded configured concurrency is 5. |
| Mac Codex and Cue | `mac-local` is matched by executor. `codex` and `cue` are separate instance mappings. Cue's seeded Agent permissions contain `code.read` and do not contain `code.write` or `code.push`. Live worker heartbeat remains the capacity source. |
| Dot | Dot is assigned through an active project subscription and a fenced dispatch, then fetches the assignment. The adviser is read-only. Subscription liveness alone is not a legacy dispatch. The seeded concurrency is 1. |
| Human gate | A configured gate stays `in_review` until the existing UI or Muse decision path advances it. It is not a Worker claim. Human-node scheduling is reported as out of scope. |

The report compares candidate identities, not a winner. Tasks, workers, registry records, Dot project grants, subscriptions, and active dispatches are read inside one consistent database snapshot. Worker online status uses the report's captured timestamp. New candidates apply both Agent pinning and the existing preferred-worker affinity when its target is online. Pull Worker claim requests do not persist their request capabilities or `available_executors`, so their actual legacy claimability is `unknown`; heartbeat candidates are labeled estimates and differences require review. Dot reports separately expose dispatchability, active-subscription notification eligibility, claimability from an existing dispatch, and whether the dispatch/capacity signal comes from a snapshot. Notification delivery outcome remains unknown. New-only candidates are high-risk review items, not a switch gate.

Legacy tasks without a frozen plan derive their permission contract after executor routing and permission mode are resolved. Known old values are marked `legacy_inferred`; missing or unsupported routing/mode inputs are marked `needs_review`. These legacy contracts keep their prior minimum ceiling, including `code.write` for workspace-write, without inferring `code.push`.

The main synthetic regression samples are in `tests/test_agent_registry.py`. They cover Osaka, Mac Codex, Cue read-only eligibility and write restriction, Dot dispatch and attribution, an existing Human gate, an unknown worker mapping, permission tightening, high-risk expansion, and pin narrowing. They use temporary databases. They do not claim a production traffic observation.

The existing live-routing contracts remain covered by `tests/test_workflow_and_engine.py::test_depends_on_gates_claim`, `test_capability_and_priority_routing`, `test_single_stage_machine_pin_and_executor_are_both_required`, and the expired-lease/heartbeat tests. Approval and Human-gate flows remain covered through the MCP and REST paths in `tests/test_mcp_and_api.py`, while Dot assignment and its reservation/lease lifecycle remain covered in `tests/test_dot.py`. The new shadow cases compare against these contracts without invoking their dispatch transitions.

The admin-only `GET /api/admin/agent-shadow-report` route is read-only. `AGENT_REGISTRY_ENABLED=false` disables attempt attribution and hides the report. `AGENT_SHADOW_ENABLED=false` hides the report. Neither switch changes the legacy dispatcher. The additive schema and seed rows remain in place during rollback.
