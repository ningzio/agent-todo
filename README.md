# AgentTodo

Agent-oriented async todo hub. **Muse** (cloud) registers tasks over MCP; **workers**
(Mac / 大板鲫) claim them and drive **Codex / Antigravity**; the hub emails Muse when a
task needs a decision (blocked / failed / ready for review).

Design notes live in the Obsidian vault: `项目/AgentTodo/`.

## Quickstart

### 1. Hub Server

```bash
cp .env.example .env            # set the four tokens + MUSE_EMAIL / provider
uv sync --extra dev             # Python 3.12, mcp<2 (FastMCP API)
uv run uvicorn server.main:app --host 127.0.0.1 --port 8080
uv run pytest -v
```

### 2. Worker Daemon (Mac / 大板鲫)

The [AgentTodo plugin](docs/agent-plugin.md) ships with the worker. It supplies the executor MCP connection definition and assignment-specific instructions. The Hub reports each worker’s loaded plugin version.

```bash
cp worker/config.example.toml ~/.config/agent-todo/worker.toml
# Antigravity defaults to `antigravity_mode = "cli"` (uses `agy` CLI + your Google subscription).
# Optional: only needed if you switch to `antigravity_mode = "sdk"` (API key / Vertex):
# uv sync --extra antigravity

export WORKER_TOKEN="change-me-worker"
export AGENT_MCP_TOKEN="change-me-agent"
uv run agent-todo-worker --config ~/.config/agent-todo/worker.toml
```

Service templates for `systemd` (`deploy/osaka-worker.service`) and `launchd`
(`deploy/mac-worker.plist`) are in `deploy/`.

Local code stages keep MCP reports and attachments in `running` until the worker
finalizes. After publishing any remaining changes, the worker reads
`refs/heads/agent/<task_id>` on origin with `git ls-remote` and requires its SHA to
match the worktree HEAD. A missing/different SHA triggers one ordinary push and
a second remote read, even if `auto_push_branch=false`. Failure blocks the task
with a `finalize_push_failed` event containing the branch and local/remote SHAs;
the report is retained and the task never becomes ready for review. Research,
non-repo stages and read-only review keep their existing submission behavior.
This check is negotiated on each claim (`finalize_push_check=true`) for rolling
Hub/worker upgrades; older workers and Cue's external checkout contract keep
their existing behavior until separately upgraded.

When a code task (repo + published `artifacts.branch_name`) enters `in_review`,
the Hub creates or discovers its GitHub PR. Configure `GITHUB_TOKEN` on the Hub
(fine-grained PAT with Pull requests read/write and Contents read) and map worker
repository aliases with `GITHUB_REPOS` (JSON; defaults to
`{"agent-todo":"ningzio/agent-todo"}`). Fully qualified `owner/repo` also works.
The target is `integration_branch` when set, then `pr_base`, then `base_branch`,
otherwise `main`. `integration_branch` reserves Phase 2's requirement branch;
this feature does not create or merge integration branches. `HUB_PUBLIC_URL`
sets the authenticated task/report link included in PR bodies.

Task details, lists, and executor cross-task queries expose `pr_number`, `pr_url`,
`pr_state` (`none/pending/open/merged/closed`), and `pr_base`. Missing credentials
or API failures leave review available with `pr_state=pending` and an event.
Muse can backfill a manually created PR with `set_task_pr(task_id, pr_number,
pr_state="open"|"merged"|"closed")`; the admin API also provides
`POST /api/ui/tasks/{id}/pr`. This trusted fallback is audited and is unavailable
to executors. `complete_task` refreshes GitHub state when a token is configured
and requires `pr_state=merged` for code tasks. A closed, unmerged PR keeps the
task `in_review`: reopen/merge it, attach a replacement, request rework, or cancel.
The Hub never merges PRs. Tasks without a repo or published branch skip this gate.

On macOS, you can also manage the worker with `brew services` using the bundled Formula:

```bash
brew tap ningzio/agent-todo https://github.com/ningzio/agent-todo
brew install ningzio/agent-todo/agent-todo-worker
# Put WORKER_TOKEN / AGENT_MCP_TOKEN in ~/.config/agent-todo/worker.env
# and your config in ~/.config/agent-todo/worker.toml, then:
brew services start agent-todo-worker
brew services list
```

### 3. Deploy with Docker Compose (大板鲫 / Linux ARM64)

```bash
cp .env.example .env            # fill real tokens, MUSE_EMAIL, and RESEND_API_KEY
mkdir -p config                # server-owned config directory; kept across deployments
# Optional first-time seed (never overwrite an existing server file):
test -e config/workflows.toml || cp shared/workflows.toml config/workflows.toml
cd deploy
AGENT_TODO_GIT_SHA=$(git rev-parse HEAD) docker compose up -d --build
```

The server binds `127.0.0.1:8080` so a reverse proxy (Caddy/Nginx) can front it and a
same-host worker (`deploy/osaka-worker.service`) can connect directly over loopback.

### Hub workflow configuration

The default path is `./config/workflows.toml`, relative to the Hub's working
directory. For a deployment at `~/agent-todo`, keep the existing startup `.env`
at `~/agent-todo/.env` and workflows at `~/agent-todo/config/workflows.toml`.
Compose mounts that entire directory read-only at `/app/config`; mounting the
directory lets editors replace files atomically. `WORKFLOW_CONFIG_PATH` overrides
the path (use a path visible **inside** the Hub container). Local development
needs no config directory: a missing file uses `shared/workflows.toml`.
The Hub never creates or overwrites the server file automatically.

Edit the server file to change roles or add presets. Each preset query or new
plan checks file metadata, validates the whole catalog, and applies a valid change
without restarting the Hub or workers. Deleting the file restores the packaged
template. Invalid TOML, schema errors, invalid stage references, and unreadable
files retain the last valid catalog and emit `workflow_config_reload_failed`
with the path and reason. If the file is invalid at startup, the packaged template
is the initial usable catalog and the error is reported; the previous process's
catalog is not persisted. Repair the file to resume loading external configuration.

Muse's `list_workflow_presets` and the authenticated `GET /api/ui/workflows`
return current `roles`/`workflows` plus `config_status` (`configured_path`,
`active_path`, `using_template`, `last_error`). Check `last_error` after editing.
Task creation events also record the configuration status actually used.
Tasks keep their frozen plans through edits, draft approval, retries, and Hub
restarts; explicitly changing a draft's workflow builds a new plan from the
current catalog. Workers continue to use those plans without reading the file.

For rsync deployments, run from the source repository root and use the checked-in
exclusion list, including when using `--delete`:

```bash
rsync -a --delete --exclude-from=deploy/rsync-exclude.txt ./ <server>:~/agent-todo/
```

This preserves the destination's `.env`, `config/`, and `data/`. Keep
`--delete-excluded` disabled. During the deployment window, initialize `config/`
and optionally seed the template on the server, then apply the updated Compose
mount with the normal image deployment. Later workflow edits need only a preset
query to take effect. A seeded file is server-owned: future template changes must
be reconciled there deliberately.

For Resend, `RESEND_API_KEY` remains the single-key fallback. To configure ordered
failover, set `RESEND_API_KEYS=first,second`; optionally set
`RESEND_FROM_ADDRESSES=sender-for-first,sender-for-second` with exactly one sender
per key (an empty slot uses `EMAIL_FROM`). These values go in the server's environment
or `.env`; keep credentials out of source control. The Hub stores only SHA-256 key
fingerprints and fixed error categories in `DB_PATH`. Quota errors cool down a key
until the next UTC midnight; other failed requests cool it for 10 minutes. Unsent
Resend outbox rows remain pending for a later retry.

The build stamps the commit into `/app/VERSION` for images without git. Hub and
worker processes snapshot their running version once at startup (source checkout,
then working-directory checkout, then a plain SHA in `VERSION` at either location;
otherwise `unknown`), alongside the installed `agent-todo` package version. Restart
after updating code. `/health` returns the Hub version; the dashboard's node menu
shows worker versions and marks comparable mismatches as 待升级. Missing reports
from older workers appear as 未知（旧版本） without assuming a version mismatch.

## Endpoints

| Path | Auth | Purpose |
| :--- | :--- | :--- |
| `/` | admin token login (cookie) | Web dashboard |
| `/mcp/muse` | `Bearer MUSE_MCP_TOKEN` | Orchestrator MCP, stateless Streamable HTTP |
| `/mcp/agent` | `Bearer AGENT_MCP_TOKEN` | Executor MCP, including read-only cross-task queries, stateless Streamable HTTP |
| `/api/workers/{heartbeat,claim,tasks/<id>/finalize}` | `Bearer WORKER_TOKEN` | Worker pull API |
| `/api/ui/*`, `/api/auth/*` | admin cookie or `Bearer ADMIN_TOKEN` | Dashboard API |
| `/api/admin/cleanup`, `/api/admin/cleanup/events` | admin cookie or `Bearer ADMIN_TOKEN` | Preview/confirm Hub attachment cleanup and inspect audit events |
| `/api/workers/cleanup/candidates`, `/api/workers/tasks/<id>/cleanup/{begin,finish}` | `Bearer WORKER_TOKEN` | Worker cleanup eligibility, reservation and audit |
| `/api/workers/cleanup/lifecycle`, `/api/workers/tasks/<id>/workspace`, `/api/workers/tasks/<id>/cleanup/preserve` | `Bearer WORKER_TOKEN` | Owner registration, terminal retry queue and remote SHA preservation |
| `/health` | none | Liveness |

## Reading and controlling tasks as an orchestrator

On `/mcp/muse`, `list_tasks` keeps its existing array response and supports
`offset` (default 0). For navigation, use `list_tasks(paginated=true, limit=30,
offset=0)` to receive `{tasks,total,offset,limit,has_more,next_offset}`. Follow
`next_offset` until null. Limits are 1–100; status, repo and parent filters apply
before the window and count. Null/empty repo or parent means no filter;
`repo_is_null=true` / `parent_is_null=true` selects tasks without that value.
Combining those flags with a nonempty corresponding filter is an error. Counts
and rows share a database snapshot per call; concurrent task changes can require
restarting offset pagination.

`create_task` receipts include the saved `description` and `acceptance_criteria`
as 500-character previews, each with `_total_chars` and `_truncated`, plus the
effective first-stage capabilities, model, effort and permission mode.
`eligibility` on creation receipts and task details explains current claim
blockers: missing advertised capabilities, offline/draining/busy workers,
executor capacity, affinity, incomplete dependencies and human gates. It
distinguishes no registered matching worker from a temporarily unavailable
matching worker. Dot uses its separate dispatch/grant/subscription diagnosis.
These are advisory snapshots: a candidate is not reserved, worker-local repo
allowlists and installed adapters are unknown, and the next claim may report
different availability. They do not enforce the experimental Agent registry or
reject creation just because no worker is currently available.

`get_task_detail` defaults to `view="full"`, preserving full specs, results,
events, session references and audit history. Use `view="summary"` to omit
repeated session/history/artifact/plan bodies, preview specs at 500 characters,
and preview event content at 500 characters without payloads. Summary mode
returns `result.text` in Unicode character pages (default 12,000, max 20,000):
follow `result.next_offset` as `result_offset` and verify `result.sha256`; restart
if it changes. `result_offset` and `result_length` require summary mode. Both
views allow `events_limit=0..100` and retain event ID cursors; full view remains
the path for complete briefs, event payloads and historical snapshots.

Muse tool failures preserve MCP `isError=true` and return the same JSON object
in text and `structuredContent`: `{error:{code,message,retryable,fields}}`.
Codes include `invalid_arguments`, `not_found`, `state_conflict`,
`invalid_request` (other domain guardrails), `unknown_tool`, `storage_error` and
`internal_error`. Storage errors include `storage_code`; a full database keeps
its explicit capacity diagnosis so storage can be restored before retrying.
Validation fields include `field`, `message` and enum `allowed_values` when
available; status conflicts also include `current_status`/`allowed_statuses`.
`retryable=false` means do not blindly repeat a write: correct the request,
resolve the state/guardrail or inspect the Hub logs first. Answering a
clarification or requesting rework requires non-whitespace text in every
entry point; rejected blank text leaves task state and history intact.

Prefer `approve_gate` / `reject_gate` for human gate decisions and
`complete_task` for final acceptance. `request_rework` reruns a legacy workflow
from its first stage. For an in-review Requirement graph, it reopens one terminal
agent Node in place, with feedback and an optional `node_id`. If several Nodes
are eligible, specify the one to reopen. `retry_stage` retries/reassigns the
current failed/blocked legacy stage. Existing design-specific and review-specific
tools remain supported because their validation and retry semantics are not all
interchangeable.

## Reading related tasks as an executor

When a brief references another task (for example, `依据见 T-92`), call
`get_task_detail(task_id="T-92")` on `/mcp/agent` before starting work. It returns
the title, description, status, workflow/stage, acceptance criteria and decisions,
the latest stored result, recent event previews and an attachment inventory.
Missing task IDs return explicit tool errors. Reads never change task state or
append events; the Muse and executor endpoints still require their own tokens.

`result.text` defaults to 12,000 Unicode characters per page (maximum 20,000).
Pass `result.next_offset` as `result_offset` until it is null to reconstruct the
complete stored result. Each page includes `offset`, `returned_chars`,
`total_chars`, `truncated` and a SHA-256 of the full UTF-8 text; restart the read
if the hash changes. `truncated` is true whenever the page omits any characters,
including earlier characters on the final page. A missing result has `text=null`, distinct from empty text.
Out-of-range offsets and invalid page sizes return errors.

`events_limit` defaults to 10 (0 to 50 allowed). `events_window.has_older` marks
omitted older events; previews are limited to 500 characters with explicit
`content_truncated` and `content_total_chars`. Event payloads are omitted.
`acceptance.latest_decision` and `acceptance.latest_review` are selected
independently of that window, so progress messages cannot hide an old decision.
`get_task_event(task_id, event_id, offset=0, length=12000)` retrieves the full
content of a previewed event, including earlier stage reports or long acceptance
notes, using the same character pagination and hash metadata. Final acceptance
is indicated by `acceptance.accepted`; a review verdict alone is not acceptance.

Use `search_tasks(keyword="research", status="done", limit=20, offset=0)` to
discover related task IDs. Both filters are optional and combine with AND;
keyword matching is a literal title substring (ASCII case-insensitive), including
literal `%` and `_`. Results are compact, newest task number first, without
report previews. Follow `next_offset` until null; pages allow 1 to 100 tasks.
Search uses offsets over the current matching tasks, so concurrent task changes
can require restarting pagination. The three new tools are annotated read-only
and expose no mutation parameters.

Details list Hub attachment metadata only (including name and size).
The existing `get_attachment` already supports bounded, authenticated reads of
Hub uploads for a supplied task ID, so no new download endpoint is needed.
Worker-local `output_files` are local references; querying another task does not
retrieve those files. Reports intended for other workers must be submitted in
full through `submit_stage_result.summary` or uploaded as Hub attachments.

## Task attachments

Reports belong in `submit_stage_result.summary`. Screenshots and logs belong in
task attachments, outside git and email. A running executor can call
`upload_attachment(task_id, filename, content_base64, media_type)` or pass a list
of those upload objects as `attachments` to `submit_stage_result`. The latter
checks all quotas and stores the files before completing the stage. `output_files`
records worker-local paths only; it does **not** upload their contents. Write-stage
workers now provide a scratch `output_dir` for these files too.

Muse uses `list_attachments(task_id)` and
`get_attachment(task_id, attachment_id, offset=0, length=65536)`. Content is strict
base64; continue from `next_offset` until null and verify the returned SHA-256.
Executors can also use `get_attachment` to read approved design attachments.
Reads are capped at 1 MiB per call. Task detail includes attachment names, sizes
and media types. Dashboard downloads use the admin-protected
`GET /api/ui/tasks/<id>/attachments/<attachment_id>`; files always download as
attachments with `nosniff`, even if their supplied type is HTML. Worker/MCP tokens
do not grant dashboard download access.

`ATTACHMENT_ROOT` defaults to `~/.agent-todo/attachments`, with random file IDs
under each task ID. Filename traversal and same-name overwrites are prevented;
storage under a git checkout or through a symlink is rejected. Default limits
are `ATTACHMENT_MAX_FILE_BYTES=10485760` (10 MiB) and
`ATTACHMENT_MAX_TASK_BYTES=52428800` (50 MiB), both configurable. Notification
emails only add an attachment count; they never read or embed attachment bytes.
Docker Compose persists attachments in a dedicated local volume at
`/app/attachments`, outside the source checkout.

## Design before development

Create a task with `workflow_type="design_first"` in Muse's `create_task` tool or
the dashboard's **设计先行** workflow. Set `include_review=true` to add an
Antigravity review after development; the default is no extra review.

The stages are `design` (Codex) → `design_review` (human gate) → `develop`
(Codex) → optional `review` (Antigravity) → final `in_review`. The design gate
uses `status=in_review, current_stage=design_review`, shown as **待设计审批**.
Workers cannot claim the gate or any development/review stage without an
explicit design approval. `complete_task` cannot skip the gate.

Inspect the design attachments, then use Muse's `approve_design(task_id)` or
the dashboard's **批准设计并开发** button. To revise a design, use
`request_design_rework(task_id, feedback)` or **打回设计**; nonempty feedback is
required. Rework starts a fresh design session and returns to approval again.
Both dashboard actions use admin-protected POST routes:
`/api/ui/tasks/<id>/approve-design` and `/api/ui/tasks/<id>/design-rework`.

Design runs in a detached, readonly repository worktree with writable scratch
output at `<scratch_root>/<id>/design`. Mockups/screenshots use task attachments;
design metadata stays under `session_refs.design`. Approval saves the reviewed
revision in `session_refs.design_review`; `get_my_task.design` gives developers
that snapshot, including attachment IDs. Development uses `agent/<id>` and a
separate `<scratch_root>/<id>/develop` output directory. Design files are never
auto-committed onto the development branch.
Use workers from this version for `design_first`: their finalization includes the
engine-issued `stage_attempt_id`. Stale or missing attempt IDs are ignored for
this workflow, so an old worker's delayed exit cannot finish a replacement run.
Existing workflows retain their previous finalization behavior.

Design approval notifications have a distinct `DESIGN_REVIEW / 待设计审批`
subject and suggest the design decision tools. `immediate` and `on_attention`
enqueue immediately; `digest` delays; `never` stays silent. A `parent_done`
child wakes Muse for its own design gate without waiting for siblings, and the
gate does not count as settled for the parent's final rollup. Deduplication,
cooldown and email threading use the existing dispatcher.

Review rework and final acceptance rework return to `develop`, preserving the
approved design. Final `in_review` still waits for human acceptance; merging and
deployment remain manual. The existing workflows keep their current behavior.

## Event and notification contracts

New lifecycle events carry `payload.transition` with `schema_version=1`,
`from_status`/`to_status`, `from_stage`/`to_stage`, active claim IDs
(`from_attempt_id`, `to_attempt_id`, `attempt_id`), the triggering event type,
and `next_owner`. Owners are `executor`, `orchestrator`, `human` (an approval
gate), or `none` (accepted/cancelled). An old resumable session is not an active
queued attempt. Existing event names, prose and historical payloads remain
readable; missing transition metadata means legacy/unspecified, not an inferred
state. Dashboard SSE exposes only allowlisted state/stage/owner-kind metadata,
without attempt fences, worker identities, report text or artifact bodies.

A trusted PR record of an external merge ends pending/prechecking/queued merge
jobs as `superseded`, with `merge_superseded` before `pr_merged`. The reason and
precheck evidence remain auditable; these jobs cannot be retried and do not
claim a queue-verified merge commit. Running merge jobs retain their owner and
completion gate until the worker reconciles. Historical failed jobs are not
rewritten. The legacy merge-job CHECK constraint is migrated transactionally.

Pull workers emit durable `worker_offline` and recovery-only `worker_online`
system events after the existing `LEASE_SECONDS` heartbeat window (normally
90 seconds). Normal heartbeats and initial registration stay quiet. The
background loop observes idle failures; late heartbeats also record missed
gaps. Events distinguish effective timeout from observation time. Global
dashboard events/SSE expose `worker.offline`/`worker.online`; system audit
details are available through the admin system-events endpoint
`/api/admin/cleanup/events`. Space-filtered streams include these safe global worker edges while keeping
task events scoped to their space.
Dot subscription liveness and email alert policies remain independent.

`notify_policy` controls **email to the orchestrator only**:

| Policy | Blocked / failed | Final review | Human approval gate |
| --- | --- | --- | --- |
| `immediate` | Immediate | Immediate | Immediate |
| `on_attention` | Immediate | Silent | Immediate |
| `parent_done` | Immediate | Child rollup after siblings settle; root immediate | Immediate |
| `digest` | Immediate | Deferred per task | Deferred per task |
| `never` | Silent | Silent | Silent |

The persisted name `digest` is a compatibility name for **deferred individual
emails**, not a combined summary; two tasks produce two emails after
`DIGEST_INTERVAL_MINUTES`. Ordinary draft/queued/running/done/cancelled changes
stay silent, except a final cancelled child can trigger `parent_done` rollup.
`never` suppresses failure mail too; failure state, audit and dashboard signals
remain visible. Dot sends subscribed assignment/resume/review events to its
granted principal independently of email. A review can therefore produce both
an email and a Dot event. Neither channel acknowledges or suppresses the other;
there is no automatic primary/backup channel or combined digest protocol.

Email dispatchers share SQLite delivery claims (120-second leases); provider
sends are bounded to 60 seconds. Only the current owner can record success,
failure or deferral. Cancellation/crashes leave the claim until expiry for
restart recovery. Stable provider idempotency keys and RFC threading remain
unchanged. This prevents concurrent delivery of one pending row by upgraded
senders, but acceptance by SMTP followed by a local crash can still duplicate
mail. Provider idempotency also depends on its retention window. During an
upgrade, stop old Hub senders before starting senders that use DB claims.

## Retrying review without rerunning dev

Muse can call `retry_review(task_id)` for a `dev_review` task in `failed` or
`blocked` with `current_stage=review`. The task must have dev `branch_name` or
`commit_sha` metadata in `session_refs.dev`; older tasks that stored it only in
`artifacts` are supported and have that metadata copied into the dev reference.
New dev worker finalizations save their checkout metadata in both places.
Tasks still in dev, tasks without dev checkout metadata, and `simple`/`research`
workflows are explicitly rejected.
The same operation supports `design_first` reviews using `session_refs.develop`
and retains the design approval snapshot.

This queues **only review**, with the review executor and readonly permission.
Dev session data, branch/commit, artifacts, attachments, result summary and
`review_round` remain intact. The failed review session and worker affinity are
cleared, allowing a fresh review session on any eligible worker. `retry_count`
resets to zero (a new runtime retry budget), and `needs_human`, `blocking_question`
and `finished_at` are cleared. It does not consume an additional changes-requested
round. A worker cleanup reservation prevents this operation until it is released.

The dashboard provides **仅重试审查** for eligible tasks via the admin-protected
`POST /api/ui/tasks/<id>/retry-review`. A `stage_retried` event records the actor,
stage, retained dev checkout, unchanged review round, and retry counter reset;
it is visible in task detail, the dashboard timeline and executor history.
For legacy tasks, `request_rework` keeps its existing meaning: restart the
workflow from its first stage (dev for `dev_review`). For a graph held for review,
it reopens a terminal agent Node in place while retaining earlier attempt and
result history. Started downstream work still blocks rework unless every started
descendant is a held, readonly verdict-only agent review. In that case those
review Nodes return to pending with their attempt and result history intact.
Approval Nodes and Nodes with write or other side-effect permissions cannot be
reset by this path.
Manual review resets also fail closed when an earlier attempt's effective
permissions cannot be proven. Dot attempts are excluded because the separate
`dot.create_task` OAuth scope is not frozen in graph attempt history; do not use
this path to reopen an upstream Node after a Dot review has started.

## Artifact retention and cleanup

Workers register ownership before preparing task files. An independent cleanup
loop runs after `done`, `failed` or `cancelled`, even when all agent slots are
busy. It skips tasks still executing locally. Each owner loop also backfills
terminal tasks from historical stage/session ownership, so old task directories
do not need a new execution to become cleanup candidates. `worker_workspaces` in
task detail shows `pending`, `cleaning`, `retry_wait`, `cleanup_failed` or
`cleaned`, attempts, errors and saved remote refs. Task completion remains
terminal when cleanup fails. Retries use bounded exponential backoff for at most
eight attempts; exhaustion is visible and stops automatic retries. A host lock
fences duplicate cleanup processes.
A lost finish response or restart resumes the same owner reservation under that
lock. Legacy manual reservations still require admin recovery.

Before deleting worktrees, the cleaner fetches the current base branch and
checks Git ancestry. For unmerged or cancelled/failed work, it commits tracked
and nonignored write-stage changes, pushes the task branch without force, checks
the remote SHA and records it on the Hub **before any local deletion**. Dirty
detached worktrees, unexpected/locked worktrees, nested scratch repositories and
directories with a live Linux process cwd/open file remain pending for review.
It retains Git branches and objects; local worktrees and scratch are reclaimed.
Task attachments on the Hub retain their separate retention policy below.
Cleaned provider session IDs are archived in artifacts; later failed-task rework
starts a fresh session and restores the task branch from origin.

Worker TOML options: `terminal_cleanup_enabled=true`,
`cleanup_interval_sec=60`, `cleanup_batch_size=10`,
`disk_warning_percent=85`. Disk measurements and threshold warnings appear in
logs, heartbeat metadata, finalized task artifacts and cleanup results. Upgrade
the Hub before the worker so ownership and preservation endpoints are available.

`ARTIFACT_RETENTION_DAYS=14` applies only to `done`, `failed`, `cancelled` tasks
whose `finished_at` is **strictly older** than the retention period. All other
states, including `in_review`, are excluded even if timestamps look old.
Missing/invalid completion timestamps are excluded too.
`TASK_RECORD_RETENTION=forever` is the only supported record policy: titles,
complete result summaries, events, session references and artifact metadata
remain permanently. Attachment metadata is removed with cleaned attachment files;
the cleanup event records what was removed. Branches and git objects are retained.
Released byte counts are apparent file/link bytes, not filesystem allocation or
git object storage.

Hub attachments and remote worker files live on different hosts. Clean both:

1. With an admin bearer header (or dashboard cookie), `POST /api/admin/cleanup`
   with `{}` to preview Hub attachment directories, estimated bytes and a
   `confirmation` fingerprint. To delete exactly that reviewed plan, post
   `{"dry_run":false,"confirmation":"<fingerprint>"}`. A missing or changed
   fingerprint rejects deletion. Hub previews and executions have system events;
   each affected task gets a cleanup event. Inspect the last 100 system events
   with `GET /api/admin/cleanup/events`.
2. Run on **each worker host**, using its existing TOML config and worker token:

   ```bash
   uv run agent-todo-worker-cleanup --config ~/.config/agent-todo/worker.toml
   uv run agent-todo-worker-cleanup --config ~/.config/agent-todo/worker.toml \
     --execute --confirm <fingerprint-from-preview>
   ```

   This cleans exact task scratch directories and allowlisted, registered
   `agent/<id>` or detached worktrees (`<id>`, `<id>-review`, `<id>-research`, `<id>-design`).
   It skips symlinks, locked/unexpected branches, unknown repos and primary
   checkouts. It never trusts paths from task artifact metadata. Git worktrees
   are removed through `git worktree remove`, without deleting branches or
   falling back to recursive deletion if Git refuses.

Schedule the retention preview command/API with cron or a timer to review disk
usage regularly. These legacy retention commands remain explicitly confirmed;
new registered workspaces use the terminal cleanup loop described above.

For a historical scratch backlog on a Hub that predates lifecycle workspace
registration, use the compatibility command on its owner host. It inventories
**all** task directories with state, apparent bytes and age since the newest
local file or directory modification; selects the oldest batch; and saves a
reviewable plan:

```bash
uv run agent-todo-scratch-backlog --config ~/.config/agent-todo/worker.toml \
  --min-age-days 1 --batch-size 20 --report /path/outside/repo/plan.json
uv run agent-todo-scratch-backlog --config ~/.config/agent-todo/worker.toml \
  --execute --plan /path/outside/repo/plan.json --confirm <plan-confirmation> \
  --report /path/outside/repo/result.json
```

Execution rechecks the live task state, inode and file metadata fingerprint.
Only immutable `done/cancelled` tasks are eligible through this compatibility
path. `failed` tasks require the lifecycle reservation because they can be
requeued; nonterminal tasks, unknown tasks, symlinks, in-use directories and
nested repositories stay untouched. Worktrees remain for the lifecycle cleaner.
Results include apparent released bytes and before/after filesystem watermarks.
Keep and attach both plan and result to the maintenance task.

Immediately before deletion, a worker reserves each still-expired terminal task
on the Hub. A failed task cannot be requeued until cleanup finishes and reports
its paths/bytes/errors to task and system events. On interruption or loss of the
finish response the reservation stays, protecting work from concurrent rework.
After verifying the cleanup process **and any child Git process have stopped**,
an admin can inspect `cleanup_reservation` in task detail and recover with
`POST /api/admin/cleanup/reservations/<id>/release`, body
`{"dry_run":false,"confirmation":"<reservation_id>"}`. Reservations never expire
automatically. A failed API/network call cannot authorize deletion.

## Layout

- `shared/` models + workflow templates (`simple`, `research`, `dev_review`, `design_first`)
- `server/` FastAPI app, SQLite (WAL) db, workflow engine, MCP servers, notifier
- `server/notifier/` `EmailProvider` interface: `console`, `resend`, `smtp`
- `worker/` multi-node daemon, `git worktree` feature-branch manager, `codex` & `antigravity` adapters
- `deploy/` `systemd` and `launchd` service templates
