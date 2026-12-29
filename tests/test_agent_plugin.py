"""Plugin contract tests run from a checkout or from an installed wheel."""

import httpx
import pytest

from server.main import create_app
from shared.agent_plugin import HARNESSES, MCP, SKILLS, VERSION, codex_settings, harness_instructions
from shared.requirement_graph import RequirementNodeSpec
from worker.config import WorkerConfig
from worker.hub_client import HubClient
from worker.main import WorkerDaemon
from worker.prompt import build_graph_prompt
from worker.worktree import WorktreeHandle, WorktreeManager


def test_harness_bindings_and_portable_skill_example():
    assert set(HARNESSES) == {"codex", "antigravity", "cue", "dot"}
    assert MCP == {
        "name": "agent_todo", "transport": "streamable_http", "path": "/mcp/agent",
        "bearer_token_env_var": "AGENT_TODO_MCP_TOKEN",
    }
    assert codex_settings("https://hub.test/") == {
        "mcp_servers.agent_todo.url": "https://hub.test/mcp/agent",
        "mcp_servers.agent_todo.bearer_token_env_var": "AGENT_TODO_MCP_TOKEN",
        "mcp_servers.agent_todo.default_tools_approval_mode": "approve",
    }
    for name in ("cue", "dot"):
        assert HARNESSES[name]["auth"] == "external"
        assert HARNESSES[name]["completion"] in harness_instructions(name)
        assert MCP["bearer_token_env_var"] not in harness_instructions(name)
    assert HARNESSES["dot"]["path"] == "/mcp/dot"
    assert "expand_plan" not in harness_instructions("dot")
    example = SKILLS["brief"].split("```json")[1].split("```")[0]
    reader = RequirementNodeSpec.model_validate_json(example)
    assert reader.permission_mode == "readonly" and reader.instruction and reader.acceptance
    assert reader.legacy_stage_config["default_executor"] == "cue"


@pytest.mark.parametrize("enabled", [True, False])
def test_readonly_dispatch_respects_node_opt_out(tmp_path, enabled):
    task = {"id": "T-1", "stage_executor": "cue", "permission_mode": "readonly"}
    node = {"node_id": "n", "can_expand": enabled, "instruction": "Check the manual."}
    handle = WorktreeHandle(workdir=tmp_path, repo_path=tmp_path, branch_name=None, is_git=True)
    prompt = build_graph_prompt(task, node, handle, attempt_id="a", fence=3, worker_id="w")
    assert ("expand_plan" in prompt) is enabled
    assert (SKILLS["brief"] in prompt) is enabled
    assert "parent_commit_sha" not in prompt and "request_child_rework" not in prompt
    assert SKILLS["credentials"] in prompt and SKILLS["evidence"] in prompt
    assert "get_my_requirement_graph_node" in prompt and "report_requirement_graph_progress" in prompt


async def test_plugin_heartbeat_is_visible_and_legacy_heartbeat_clears_it(settings, tmp_path):
    app = create_app(settings)
    config = WorkerConfig(
        worker_id="osaka-a1-01", hub_url="http://hub.test", worker_token=settings.worker_token,
        agent_mcp_token=settings.agent_mcp_token, capabilities=["codex"],
        scratch_root=str(tmp_path / "scratch"), worktree_root=str(tmp_path / "worktrees"),
    )
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url=config.hub_url) as client:
            hub = HubClient(config.hub_url, config.worker_token, client=client)
            daemon = WorkerDaemon(
                config, hub, WorktreeManager({}, config.worktree_root, config.scratch_root), {},
            )

            async def reported():
                response = await client.post("/mcp/muse", headers={
                    "Authorization": f"Bearer {settings.muse_mcp_token}",
                    "Accept": "application/json, text/event-stream",
                }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                         "params": {"name": "list_workers", "arguments": {}}})
                worker, = response.json()["result"]["structuredContent"]["result"]
                assert worker["id"] == config.worker_id
                assert "metadata" not in worker
                return worker["plugin_version"]

            await daemon.heartbeat_once()
            overview = await client.get("/api/ui/overview", headers={
                "Authorization": f"Bearer {settings.admin_token}",
            })
            assert overview.json()["workers"][0]["metadata"]["plugin_version"] == VERSION
            assert await reported() == VERSION
            for metadata, expected in [({}, None), ({"plugin_version": {"invalid": 1}}, None),
                                       ({"plugin_version": "0.2.1"}, "0.2.1")]:
                await hub.heartbeat(
                    worker_id=config.worker_id, name=None, capabilities=["codex"],
                    max_concurrency=1, running_task_ids=[], metadata=metadata,
                )
                assert await reported() == expected
