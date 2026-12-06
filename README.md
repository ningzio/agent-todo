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
| `/mcp/muse` | `Bearer MUSE_MCP_TOKEN` | Orchestrator MCP (9 tools), stateless Streamable HTTP |
| `/mcp/agent` | `Bearer AGENT_MCP_TOKEN` | Executor MCP (6 tools), stateless Streamable HTTP |
| `/api/workers/{heartbeat,claim,tasks/<id>/finalize}` | `Bearer WORKER_TOKEN` | Worker pull API |
| `/api/ui/*`, `/api/auth/*` | admin cookie or `Bearer ADMIN_TOKEN` | Dashboard API |
| `/health` | none | Liveness |

## Layout

- `shared/` models + workflow templates (`simple`, `research`, `dev_review`)
- `server/` FastAPI app, SQLite (WAL) db, workflow engine, MCP servers, notifier
- `server/notifier/` `EmailProvider` interface: `console`, `resend`, `smtp`
- `worker/` multi-node daemon, `git worktree` feature-branch manager, `codex` & `antigravity` adapters
- `deploy/` `systemd` and `launchd` service templates
