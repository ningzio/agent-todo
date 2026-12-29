# AgentTodo worker plugin

## Install and check the loaded version

Run `uv sync --locked` in a trusted worker checkout or install the AgentTodo wheel into the worker environment. The worker and Hub load the [plugin](../shared/agent_plugin/plugin.toml) from the Python package at process start. The standard worker installation includes the manifests and Markdown. It needs no global harness changes or files in task worktrees. Use the usual drain and restart procedure when upgrading a worker.

The worker reports the plugin version on each heartbeat. Check the worker ID and last heartbeat alongside the following fields.

| Interface | Field |
| --- | --- |
| Muse MCP `list_workers` | `plugin_version` |
| Admin `GET /api/ui/overview` | `workers[].metadata.plugin_version` |

Old workers and direct Dot connections have no worker plugin report. Muse returns null for an absent or invalid version. The next heartbeat replaces the previous value. This is a self-report independent of the package version and Git SHA. It grants no capabilities or permissions.

## Connection and assignment boundaries

The Hub URL and authentication come from the existing operator-managed worker configuration. Keep credentials out of the bundle, task text, worktrees and evidence. Only the worker uses its REST credential to claim a Node and renew the lease. The agent receives the claim identifiers and calls the executor MCP with its attempt and fence.

| Manifest | Connection and completion |
| --- | --- |
| Codex | CLI exec, resume and app-server share the `agent_todo` Streamable HTTP settings for `/mcp/agent`. Only the environment variable name goes into CLI settings. The worker collects the returned summary. |
| Antigravity | Existing CLI scoped configuration and SDK use runtime headers. The worker collects the summary. The manifest does not select or enable this executor. |
| Cue | The remote has its own executor MCP connection. The webhook carries instructions and assignment data. Cue submits a fenced result and the worker confirms it. |
| Dot | Separate `/mcp/dot` connection and project grants. Dot fetches assigned work and returns read-only advice. Its tool set excludes expansion. |

The worker injects applicable [skills](../shared/agent_plugin/skills) into the prompt. Supported root agents may split work when `can_expand` is true. A publishing parent must already be allowed to publish its clean checkpoint. A confined writer without that access should keep work local or request clarification. A successful expansion yields the parent session. Child attempts receive their own workspaces and immutable inputs. The resumed parent reviews the settled results and owns the integrated delivery. The Hub and worker enforce permissions, branch checks, fences, limits, gates and retry policy.

## Offline installation check

With Python 3.12 and the locked development dependencies, run the following from the repository root. The temporary target takes precedence over the editable installation. The tests use temporary SQLite and Git repositories, an in-process Hub, a scripted writer and a simulated Cue endpoint. No live model, worker registration or deployment is needed.

```bash
uv sync --locked --extra dev
root="$PWD"
check="$(mktemp -d)"
uv build --wheel --out-dir "$check"
uv pip install --no-deps --target "$check/site" "$check"/*.whl
(
  cd "$check"
  export PYTHONPATH="$check/site"
  "$root/.venv/bin/python" -c 'import shared.agent_plugin as p; print(p.__file__, p.VERSION)'
  "$root/.venv/bin/python" -m pytest -v --import-mode=importlib \
    "$root/tests/test_agent_plugin.py" \
    "$root/tests/test_worker_requirement_graph.py::test_expand_plan_real_parent_branch_parallel_children_and_integration"
)
```
