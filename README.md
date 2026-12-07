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
cd deploy && docker compose up -d --build
```

The server binds `127.0.0.1:8080` so a reverse proxy (Caddy/Nginx) can front it and a
same-host worker (`deploy/osaka-worker.service`) can connect directly over loopback.

## Endpoints

| Path | Auth | Purpose |
| :--- | :--- | :--- |
| `/` | admin token login (cookie) | Web dashboard |
| `/mcp/muse` | `Bearer MUSE_MCP_TOKEN` | Orchestrator MCP (12 tools), stateless Streamable HTTP |
| `/mcp/agent` | `Bearer AGENT_MCP_TOKEN` | Executor MCP (7 tools), stateless Streamable HTTP |
| `/api/workers/{heartbeat,claim,tasks/<id>/finalize}` | `Bearer WORKER_TOKEN` | Worker pull API |
| `/api/ui/*`, `/api/auth/*` | admin cookie or `Bearer ADMIN_TOKEN` | Dashboard API |
| `/api/admin/cleanup`, `/api/admin/cleanup/events` | admin cookie or `Bearer ADMIN_TOKEN` | Preview/confirm Hub attachment cleanup and inspect audit events |
| `/api/workers/cleanup/candidates`, `/api/workers/tasks/<id>/cleanup/{begin,finish}` | `Bearer WORKER_TOKEN` | Worker cleanup eligibility, reservation and audit |
| `/health` | none | Liveness |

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

## Retrying review without rerunning dev

Muse can call `retry_review(task_id)` for a `dev_review` task in `failed` or
`blocked` with `current_stage=review`. The task must have dev `branch_name` or
`commit_sha` metadata in `session_refs.dev`; older tasks that stored it only in
`artifacts` are supported and have that metadata copied into the dev reference.
New dev worker finalizations save their checkout metadata in both places.
Tasks still in dev, tasks without dev checkout metadata, and `simple`/`research`
workflows are explicitly rejected.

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
`request_rework` keeps its existing meaning: restart the workflow from its first
stage (dev for `dev_review`).

## Artifact retention and cleanup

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
   `agent/<id>` or detached worktrees (`<id>`, `<id>-review`, `<id>-research`).
   It skips symlinks, locked/unexpected branches, unknown repos and primary
   checkouts. It never trusts paths from task artifact metadata. Git worktrees
   are removed through `git worktree remove`, without deleting branches or
   falling back to recursive deletion if Git refuses.

Schedule the preview command/API with cron or a timer to review disk usage
regularly, then execute the confirmed plan. There is no automatic unconfirmed
deletion in the background loop. A changed plan requires a new preview.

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

- `shared/` models + workflow templates (`simple`, `research`, `dev_review`)
- `server/` FastAPI app, SQLite (WAL) db, workflow engine, MCP servers, notifier
- `server/notifier/` `EmailProvider` interface: `console`, `resend`, `smtp`
- `worker/` multi-node daemon, `git worktree` feature-branch manager, `codex` & `antigravity` adapters
- `deploy/` `systemd` and `launchd` service templates
