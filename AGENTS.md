# AGENTS.md

Guidance for coding agents working in `agent-todo`.

## Project Overview & Layout

`AgentTodo` is an async task hub where a cloud orchestrator (Muse) registers tasks over MCP, multi-node workers claim them and drive local agent harnesses (Codex, Antigravity), and the hub wakes Muse by email at decision points.

- `shared/` — Pydantic request/model types (`models.py`) and workflow templates (`workflows.py`: `simple`, `research`, `dev_review`).
- `server/` — FastAPI app (`main.py`), SQLite WAL store (`db.py`), state/workflow engine (`engine.py`), auth (`auth.py`), dual MCP endpoints (`mcp_muse.py`, `mcp_agent.py`), and dashboard (`web/index.html`).
- `server/notifier/` — `EmailProvider` protocol (`base.py`), implementations (`console.py`, `resend.py`, `smtp.py`), factory, and outbox/cooldown/aggregation dispatcher (`dispatcher.py`).
- `worker/` — Worker daemon (`main.py`), TOML config loader (`config.py`), Hub REST client (`hub_client.py`), prompt builder (`prompt.py`), and git worktree manager (`worktree.py`).
- `worker/adapters/` — `ExecutorAdapter` protocol (`base.py`), `CodexAdapter` (`codex.py`), and `AntigravityAdapter` (`antigravity.py`).
- `deploy/` — ARM64 `Dockerfile`, `docker-compose.yml`, `systemd` (`osaka-worker.service`), and `launchd` (`mac-worker.plist`) templates.
- `tests/` — Pytest suite covering engine, notifier, MCP/REST API, worktrees, adapters, and daemon integration.

## Environment & Commands

- **Python & `mcp` pin**: Requires Python `3.12` (`.python-version`) and `mcp>=1.8,<2` (pinned to v1 `FastMCP`; mcp 2.x renamed it to `MCPServer`). Manage everything via `uv`.
- Install runtime + dev deps:
  ```bash
  uv sync --extra dev
  ```
- Optional Antigravity SDK (only on worker hosts that run Antigravity; keep server/Codex-only hosts clean):
  ```bash
  uv sync --extra antigravity
  ```
- Run test suite:
  ```bash
  uv run pytest -v
  ```
- Run Hub server locally:
  ```bash
  uv run uvicorn server.main:app --host 127.0.0.1 --port 8080
  ```
- Run Worker daemon:
  ```bash
  uv run agent-todo-worker --config ~/.config/agent-todo/worker.toml
  ```

## Architectural Invariants

1. **Single source of truth for state transitions**: All task status changes, stage advances, lease reclaims, and guardrails MUST go through `TaskEngine` in `server/engine.py`. Never mutate task `status` directly in FastAPI routes or MCP tools.
2. **Dual Stateless Streamable HTTP MCP**:
   - `/mcp/muse` (`MUSE_MCP_TOKEN`) and `/mcp/agent` (`AGENT_MCP_TOKEN`) run with `stateless_http=True`, `json_response=True`, and `streamable_http_path="/"`.
   - `BearerTokenMiddleware` (`server/auth.py`) enforces per-endpoint bearer tokens and rewrites exact `/mcp/muse` and `/mcp/agent` paths to trailing `/` so Starlette `Mount` never returns `307` redirects to stateless POST clients.
   - Always enter both `session_manager.run()` contexts inside FastAPI's `lifespan`.
3. **Role guardrails**:
   - Executors (`/mcp/agent`) can only propose follow-up tasks as `draft` via `propose_followup_task` (never queued).
   - `create_subtask` is only allowed when `parent.allow_subtasks` is true, `parent.depth == 0`, and the parent has fewer than `3` children.
4. **Deterministic worker fallback**:
   - `WorkerDaemon` always reports exit status via `POST /api/workers/tasks/{id}/finalize` (unless remotely aborted per heartbeat `abort_task_ids`).
   - `finalize_from_worker` records `session_ref` / `artifacts`, but NEVER overwrites a state if the agent already transitioned the task away from `running` via MCP.
5. **Notifications & threading**:
   - All Muse wake-up emails must go through `NotificationDispatcher` (`notifications_outbox`) and the `EmailProvider` protocol — never send directly from adapters or routes.
   - Preserve `dedup_key` idempotency, cooldown suppression (`notify_cooldown_seconds` / `notify_max_per_window` → `needs_human=True`), `parent_done` rollup, and RFC 5322 `Message-ID` / `In-Reply-To` threading.
6. **Worktree & branch isolation**:
   - Enforce the `repos` allowlist (`WorkerConfig.repos`); reject unlisted repo names.
   - Write stages (`dev`, `execute`) use `<worktree_root>/<repo>/<task_id>` on branch `agent/<task_id>`. `WorktreeManager.publish()` deterministically auto-commits any uncommitted changes (`auto_commit=True`) and pushes `agent/<task_id>`.
   - Readonly stages (`review`, `research`) use detached `<worktree_root>/<repo>/<task_id>-<stage>` so same-machine `dev` + `review` never collide. Never mutate `main`/`master` or force-push.
   - Write stages, `research` and non-repo tasks receive a writable scratch directory (`<scratch_root>/<task_id>`) via `WorktreeHandle.output_dir`; `WorktreeManager.publish()` collects persisted files into `artifacts.output_files` (and `artifacts.output_dir`). Only repo `review` stays strictly read-only.
   - Before auto-commit, `publish()` records suspected untracked task artifacts in `artifacts.auto_commit_warnings`, except under static asset directories already present on the base ref.
7. **Adding new agent harnesses (`opencode`, `pi`, etc.)**:
   - Implement `ExecutorAdapter` (`worker/adapters/base.py`), register in `worker/main.py` (`build_adapters`), and keep heavy/platform SDKs as optional extras in `pyproject.toml`.
   - Pass `AGENT_MCP_TOKEN` to child processes via environment variables, never CLI arguments.
   - Worker fallback summaries keep up to `MAX_SUMMARY_CHARS` (`50_000`) chars and spill larger outputs to `summary_full.md` in `output_dir`; `submit_stage_result` stores full reports without truncation.
   - Note for Antigravity: `antigravity_mode = "cli"` (default) runs `agy -p --output-format json --dangerously-skip-permissions` (`--mode plan` only for strictly read-only repo stages like `review`; `--mode auto` for write/research/scratch runs, plus `--add-dir <output_dir>` when distinct) with temporary `.agents/mcp_config.json` excluded via `.git/info/exclude`, using subscription quota. `antigravity_mode = "sdk"` uses `google-antigravity` (`GEMINI_API_KEY` / Vertex).
   - Graph host access requires a `workspace-write` Node explicitly requiring `server-ops` and a matching worker with `server-ops` in both the Hub claim and local capabilities. Only these Nodes inherit the legacy worker sandbox. Ordinary Codex writers use `workspace-write` without escalation. Refuse read-only Codex Nodes and ordinary Antigravity Nodes before launch because their adapters cannot enforce the required file isolation. Hub permissions, human gates and the ban on reading credentials still apply.
   - Codex CLI (`0.174.0+`) uses `--trust` and `-c mcp_servers.agent_todo.default_tools_approval_mode="approve"` for both `exec` and `resume`. Authorized graph operations use `approval_policy="on-request"` with `approvals_reviewer="auto_review"` unless the worker explicitly uses `bypass`. Other runs use `approval_policy="never"`. Legacy writable, research and scratch work defaults to `codex_write_sandbox="danger-full-access"`. `codex exec resume` rejects `-C`, `-s`, and `--add-dir` (set `cwd` on the subprocess and sandbox via `-c sandbox_mode=...`).

## Testing & Public-Repo Hygiene

- **Tests**: Use temporary SQLite files (`tmp_path`) and `Settings(run_background_loop=False)`. For async ASGI tests exercising the FastMCP lifespan, enter `app.router.lifespan_context(app)` in the test's own async context (not an async generator fixture) to avoid `anyio` cancel-scope task-mismatch errors on teardown.
- **Public repository**: This repository is public (`ningzio/agent-todo`). Never commit `.env`, `data/`, `.venv/`, real tokens, API keys, or private server IPs.

## Operational lessons (learned the hard way)

- **Upstream session cap**: Codex sessions served through the relay die at
  105 model turns with `session_turn_limit_exceeded` — that is the
  provider's per-session cap, not an AgentTodo limit (the `max_turns`
  task field is unrelated). Resuming an exhausted thread fails again
  within seconds; hand the work to a fresh session/task instead of
  reworking the dead one (T-70 → T-94).
- **Capability pinning deadlock**: a task's claim requirements are
  `required_capabilities ∪ {stage_executor}`. The research workflow's
  executor is antigravity, so pinning `server-ops` on a research task
  makes it unclaimable by every worker — it sits queued forever with no
  error (T-80/T-84). Never pin `server-ops` on research tasks; reserve
  the pin for codex-executor work.
- **Cross-task references**: briefs may cite other tasks (e.g. "依据见
  T-92"), but a task's deliverables live in its Hub record and in the
  *originating* worker's scratch dir — an executor on another machine
  cannot read that scratch (T-96 blocked until the text was relayed by
  hand; agent-side cross-task read tools are T-98).
- **Baseline rule**: when claiming a task, first merge the latest
  `origin/main` into the task branch and resolve conflicts there; never
  cherry-pick commits from unmerged branches.
- **Worktree cleanup is manual**: the cleanup tooling (T-18) only removes
  terminal-task artifacts older than 14 days and must be dry-run first.
  Nothing auto-deletes worktrees; do not improvise deletions.
