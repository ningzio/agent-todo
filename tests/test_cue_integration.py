"""Tests for Cue Trigger-and-Monitor executor and Hub 4-fix regressions (T-135)."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import signal
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import ValidationError

from server.config import Settings
from server.engine import EngineError
from server.main import create_app
from shared.models import (
    TaskCreate,
    WorkerFinalizeRequest,
    WorkerHeartbeatRequest,
    WorkflowType,
)
from shared.workflows import DEFAULT_CONFIG, StageDef, task_stage
from shared.requirement_graph import RequirementNodeSpec
from worker.adapters.base import ExecutionResult
from worker.adapters.cue_webhook import (
    MAX_WEBHOOK_BODY_BYTES,
    CueWebhookAdapter,
    build_cloudevents_payload,
)
from worker.config import WorkerConfig, load_worker_config
from worker.hub_client import HubClient
from worker.main import WorkerDaemon, build_adapters
from worker.worktree import WorktreeManager

FAKE_HOOK_TOKEN = "fake-cue-hook-secret-do-not-leak-987654"
FAKE_CUE_MCP_TOKEN = "fake-cue-agent-mcp-token-123456"


@asynccontextmanager
async def open_hub(settings: Settings):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://hub.test"
        ) as async_client:
            hub = HubClient(
                "http://hub.test", settings.worker_token, client=async_client
            )
            yield app, hub, async_client


async def _mcp_call(
    client: httpx.AsyncClient, token: str, tool: str, args: dict[str, Any]
) -> dict[str, Any]:
    r = await client.post(
        "/mcp/agent",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": args},
        },
    )
    assert r.status_code == 200, r.text
    return r.json()["result"]


@dataclass
class RecordedRequest:
    method: str
    path: str
    headers: dict[str, str]
    raw_body: bytes
    json_body: dict[str, Any] | None


class FakeCueWebhookServer:
    """Minimal real loopback HTTP/1.1 server simulating a local Cue Webhook Trigger."""

    def __init__(
        self,
        handler: Callable[[RecordedRequest], Awaitable[tuple[int, str]]],
    ) -> None:
        self._handler = handler
        self.requests: list[RecordedRequest] = []
        self._server: asyncio.Server | None = None
        self.port: int = 0
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/hooks/agenttodo"

    def spawn(self, coro: Awaitable[Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def __aenter__(self) -> "FakeCueWebhookServer":
        self._server = await asyncio.start_server(
            self._handle_conn, "127.0.0.1", 0
        )
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        for t in list(self._bg_tasks):
            if not t.done():
                t.cancel()
        if self._bg_tasks:
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle_conn(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.decode("utf-8", errors="replace").split("\r\n")
            req_line = lines[0].split(" ")
            method, path = req_line[0], req_line[1]
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            content_len = int(headers.get("content-length", "0"))
            raw_body = await reader.readexactly(content_len) if content_len > 0 else b""
            try:
                parsed = json.loads(raw_body.decode("utf-8")) if raw_body else None
            except ValueError:
                parsed = None
            rec = RecordedRequest(method, path, headers, raw_body, parsed)
            self.requests.append(rec)

            status, body_text = await self._handler(rec)
            reason = {
                200: "OK",
                202: "Accepted",
                401: "Unauthorized",
                503: "Service Unavailable",
            }.get(status, "Status")
            body_bytes = body_text.encode("utf-8")
            response = (
                f"HTTP/1.1 {status} {reason}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(body_bytes)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("utf-8") + body_bytes
            writer.write(response)
            await writer.drain()
        except asyncio.IncompleteReadError:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


def _make_cue_daemon(
    tmp_path: Path,
    hub: HubClient,
    webhook_url: str,
    *,
    worker_id: str = "cue-vm-01",
    worker_token: str = "work-tok",
    webhook_token: str | None = FAKE_HOOK_TOKEN,
    ack_timeout_sec: float = 5.0,
    idle_timeout_sec: float = 5.0,
    state_poll_interval_sec: float = 0.05,
    dispatch_timeout_sec: float = 5.0,
    dispatch_max_retries: int = 2,
    heartbeat_interval_sec: float = 0.2,
    poll_interval_sec: float = 0.05,
    inflight_path: Path | None = None,
    retry_base_delay_sec: float = 0.01,
    read_timeout_ack_window_sec: float = 0.3,
) -> tuple[WorkerDaemon, CueWebhookAdapter, WorkerConfig]:
    journal_file = inflight_path or (tmp_path / "cue-inflight.json")
    cfg = WorkerConfig(
        worker_id=worker_id,
        hub_url="http://hub.test",
        worker_token=worker_token,
        # Cue-only node intentionally omits agent_mcp_token!
        capabilities=["cue"],
        max_concurrency=1,
        poll_interval_sec=poll_interval_sec,
        heartbeat_interval_sec=heartbeat_interval_sec,
        progress_interval_sec=0.01,
        worktree_root=str(tmp_path / "wt"),
        scratch_root=str(tmp_path / "sc"),
        cue_webhook_url=webhook_url,
        cue_webhook_token=webhook_token,
        cue_dispatch_timeout_sec=dispatch_timeout_sec,
        cue_dispatch_max_retries=dispatch_max_retries,
        cue_ack_timeout_sec=ack_timeout_sec,
        cue_idle_timeout_sec=idle_timeout_sec,
        cue_state_poll_interval_sec=state_poll_interval_sec,
        cue_worktree_mode="disabled",
        cue_inflight_state_path=str(journal_file),
    )
    adapter = CueWebhookAdapter(
        hub=hub,
        worker_id=cfg.worker_id,
        webhook_url=cfg.cue_webhook_url,  # type: ignore[arg-type]
        webhook_token=cfg.cue_webhook_token,
        ca_bundle=cfg.cue_webhook_ca_bundle,
        verify_tls=cfg.cue_webhook_verify_tls,
        dispatch_timeout_sec=cfg.cue_dispatch_timeout_sec,
        dispatch_max_retries=cfg.cue_dispatch_max_retries,
        ack_timeout_sec=cfg.cue_ack_timeout_sec,
        idle_timeout_sec=cfg.cue_idle_timeout_sec,
        state_poll_interval_sec=cfg.cue_state_poll_interval_sec,
        inflight_state_path=cfg.cue_inflight_state_path,
        retry_base_delay_sec=retry_base_delay_sec,
        read_timeout_ack_window_sec=read_timeout_ack_window_sec,
    )
    wt = WorktreeManager({}, cfg.worktree_root, cfg.scratch_root)
    daemon = WorkerDaemon(cfg, hub, wt, {"cue": adapter})
    return daemon, adapter, cfg


# =============================================================================
# 1. Config & Payload Tests (12 options, webhook URL validation, size limit)
# =============================================================================


def test_cue_worker_config_12_options_defaults_and_validation(tmp_path, monkeypatch):
    # Cue-only node works WITHOUT agent_mcp_token and expands env + paths.
    monkeypatch.setenv("TEST_WORKER_TOK", "wt-val")
    monkeypatch.setenv("TEST_CUE_HOOK_TOK", "hk-val")
    toml_file = tmp_path / "cue.toml"
    toml_file.write_text(
        """
worker_id = "cue-vm-01"
hub_url = "https://hub.example.test/"
worker_token = "${TEST_WORKER_TOK}"
capabilities = ["cue"]
cue_webhook_url = "http://127.0.0.1:8787/hook"
cue_webhook_token = "${TEST_CUE_HOOK_TOK}"
""",
        encoding="utf-8",
    )
    cfg = load_worker_config(toml_file)
    assert cfg.agent_mcp_token is None
    assert cfg.cue_webhook_url == "http://127.0.0.1:8787/hook"
    assert cfg.cue_webhook_token == "hk-val"
    assert cfg.cue_webhook_ca_bundle is None
    assert cfg.cue_webhook_verify_tls is True
    assert cfg.cue_dispatch_timeout_sec == 15.0
    assert cfg.cue_dispatch_max_retries == 2
    assert cfg.cue_ack_timeout_sec == 300.0
    assert cfg.cue_idle_timeout_sec == 600.0
    assert cfg.cue_state_poll_interval_sec == 5.0
    assert cfg.cue_worktree_mode == "disabled"
    assert cfg.cue_inflight_state_path == str(
        Path("~/.agent-todo/cue-inflight.json").expanduser()
    )

    adapters = build_adapters(cfg)
    assert "cue" in adapters and isinstance(adapters["cue"], CueWebhookAdapter)
    assert adapters["cue"].ack_timeout_sec == 300.0
    toml_file.write_text(toml_file.read_text() + "\ncue_ack_timeout_sec = 450.0\n")
    assert build_adapters(load_worker_config(toml_file))["cue"].ack_timeout_sec == 450.0

    # Invalid schemes, missing hosts, and embedded credentials are rejected.
    for bad_url in (
        "http://user:pass@127.0.0.1:8080/hook",
        "ftp://127.0.0.1/hook",
        "http:///hook",
    ):
        with pytest.raises(ValidationError):
            WorkerConfig(
                worker_id="cue-vm-01",
                hub_url="http://hub.test",
                worker_token="wt",
                capabilities=["cue"],
                cue_webhook_url=bad_url,
            )

    # Missing cue_webhook_url when capabilities includes "cue" is rejected.
    with pytest.raises(ValidationError, match="cue_webhook_url"):
        WorkerConfig(
            worker_id="cue-vm-01",
            hub_url="http://hub.test",
            worker_token="wt",
            capabilities=["cue"],
        )

    # Missing agent_mcp_token when capabilities includes codex/antigravity is rejected.
    with pytest.raises(ValidationError, match="agent_mcp_token"):
        WorkerConfig(
            worker_id="mac",
            hub_url="http://hub.test",
            worker_token="wt",
            capabilities=["codex"],
        )


@pytest.mark.parametrize(
    "webhook_url",
    [
        "https://localhost:8443/hook",
        "http://[::1]:8787/hook",
        "https://public.example.com/hook",
        "http://10.0.0.2:8080/hook",
        "http://192.168.1.10:9000/hook",
        "https://cue.internal/hook",
        "http://cue-worker:9000/hook",
        "http://[2001:db8::10]:9000/hook",
    ],
)
async def test_cue_webhook_accepts_and_dispatches_to_any_host(webhook_url):
    cfg = WorkerConfig(
        worker_id="cue-vm-01",
        hub_url="http://hub.test",
        worker_token="wt",
        capabilities=["cue"],
        cue_webhook_url=f"  {webhook_url}  ",
    )
    assert cfg.cue_webhook_url == webhook_url

    requests: list[httpx.Request] = []

    def handle_hook(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(202, json={"accepted": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle_hook)) as client:
        hub = HubClient(cfg.hub_url, cfg.worker_token, client=client)
        adapter = CueWebhookAdapter(
            hub=hub,
            worker_id=cfg.worker_id,
            webhook_url=f"  {webhook_url}  ",
            http_client=client,
        )
        assert adapter.webhook_url == webhook_url
        dispatch_id = "agenttodo:T-500:execute:cid-1"
        payload, raw = build_cloudevents_payload(
            {"id": "T-500", "title": "Dispatch to any host"},
            stage="execute",
            claim_id="cid-1",
            dispatch_id=dispatch_id,
        )
        outcome, status, _ = await adapter._dispatch_webhook(raw, dispatch_id)

    assert (outcome, status) == ("accepted", 202)
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert str(request.url) == webhook_url
    assert request.headers["content-type"] == "application/json"
    assert request.headers["x-idempotency-key"] == dispatch_id
    assert "authorization" not in request.headers
    assert json.loads(request.content) == payload


def test_cloudevents_payload_enforces_size_limit_and_omits_secrets():
    huge_desc = "A" * (MAX_WEBHOOK_BODY_BYTES + 200_000)
    task = {
        "id": "T-500",
        "title": "Big payload",
        "description": huge_desc,
        "acceptance_criteria": "Must fit",
        "workflow_type": "simple",
        "permission_mode": "workspace-write",
        "retry_count": 0,
        "repo": None,
    }
    payload, raw = build_cloudevents_payload(
        task,
        stage="execute",
        claim_id="cid-1",
        dispatch_id="agenttodo:T-500:execute:cid-1",
    )
    assert len(raw) <= MAX_WEBHOOK_BODY_BYTES
    assert payload["specversion"] == "1.0"
    assert payload["id"] == "agenttodo:T-500:execute:cid-1"
    assert payload["source"] == "agenttodo"
    assert payload["type"] == "task.claimed"
    assert payload["data"]["task_id"] == "T-500"
    assert payload["data"]["attempt"] == 1
    assert "get_my_task" in payload["data"]["description"]


def _quick_fix_task(stack, **fields):
    # quick_fix is a deployment-defined preset, not part of the shipped catalog.
    config = Path(stack.settings.workflow_config_path)
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(DEFAULT_CONFIG.read_text() + (
        '\n[[workflows.quick_fix.stages]]\nname = "execute"\nrole = "dev"\n'
    ))
    return stack.engine.create_task(TaskCreate(workflow_type="quick_fix", **fields))


def _graph_cue_task(stack):
    task = _quick_fix_task(
        stack, title="Cue graph dispatch",
        description="Root task context, not the QC instruction.",
        acceptance_criteria="Root acceptance.",
    )
    assert [stage["name"] for stage in task["plan"]["stages"]] == ["execute"]
    policy = StageDef(
        name="cue_qc", role="qc", default_executor="cue",
        default_permission="readonly", requires_verdict=True,
        allow_fallback_advance=False, required_capabilities=["cue", "macos"],
        required_permissions=["task.claim", "task.submit", "code.read"],
        session_permissions_max=["task.claim", "task.submit", "code.read"],
        prompt_contract="Verify the delivered commit and attach screenshots.",
    ).model_dump()
    task.update(
        current_stage="cue_qc", stage_executor="cue", permission_mode="readonly",
        _graph_execution={
            "node_id": f"node:{task['id']}:cue_qc", "attempt_id": "graph-attempt-3",
            "fence": 3, "worker_id": "cue-mac-01", "legacy_stage_config": policy,
            "upstream_artifacts": [{
                "repo": "agent-todo", "commit_sha": "a" * 40,
                "node_id": "writer", "attempt_id": "writer-attempt", "fence": 1,
            }],
            "current_delivery": {
                "repo": "agent-todo", "commit_sha": "a" * 40,
                "source_attempts": [{
                    "node_id": "writer", "attempt_id": "writer-attempt", "fence": 1,
                }],
            },
        },
    )
    return task


@pytest.mark.parametrize("include_plan", [True, False])
def test_graph_cue_payload_uses_node_contract_instead_of_root_plan(stack, include_plan):
    task = _graph_cue_task(stack)
    if not include_plan:
        task.pop("plan")
    graph = task["_graph_execution"]
    payload, raw = build_cloudevents_payload(
        task, stage="cue_qc", claim_id=graph["attempt_id"],
        dispatch_id=f"agenttodo:{task['id']}:cue_qc:{graph['attempt_id']}",
    )
    data = payload["data"]
    assert json.loads(raw) == payload
    assert data["agent_capabilities"] == {
        "viewport": False, "theme": False, "network-count": False, "attachment-max": 12288,
    }
    assert "next_offset" in data["attachment_read"]
    assert data["stage"] == "cue_qc"
    assert data["role"] == "qc"
    assert data["stage_config"] == graph["legacy_stage_config"]
    assert data["permission_mode"] == "readonly"
    assert data["attempt"] == 3
    for key in (
        "node_id", "attempt_id", "fence", "worker_id", "upstream_artifacts", "current_delivery",
    ):
        assert data[key] == graph[key]
    assert "get_my_requirement_graph_node" in data["instructions"]
    assert "node.instruction" in data["instructions"]
    assert "node.acceptance" in data["instructions"]
    assert "Do not call the legacy task-level submit_stage_result" in data["instructions"]


def test_legacy_cue_payload_preserves_routed_stage_contract(stack):
    task = _quick_fix_task(
        stack, title="Legacy Cue", stage_executor="cue",
        description="Legacy instructions.", acceptance_criteria="Legacy acceptance.",
    )
    policy = task_stage(task)
    payload, raw = build_cloudevents_payload(
        task, stage="execute", claim_id="legacy-claim",
        dispatch_id=f"agenttodo:{task['id']}:execute:legacy-claim",
        prompt="Legacy launch prompt remains unused by the webhook protocol.",
    )
    data = payload["data"]
    assert json.loads(raw) == payload
    assert data["stage"] == "execute"
    assert data["role"] == policy.role
    assert data["stage_config"] == policy.model_dump()
    assert data["description"] == "Legacy instructions."
    assert data["acceptance_criteria"] == "Legacy acceptance."
    assert data["attempt_id"] == "legacy-claim"
    assert data["instructions"] == (
        "First call get_my_task; read stage_history and artifacts for upstream reports and evidence. "
        "Follow the stage contract and submit an explicit verdict when required."
    )
    assert data["upstream_artifacts"] == {
        "branch_name": None, "commit_sha": None, "pr_url": None, "pushed": None,
    }
    assert "node_id" not in data
    assert "fence" not in data


@pytest.mark.asyncio
async def test_graph_cue_dispatch_forwards_prompt_and_fenced_identity(stack, tmp_path, monkeypatch):
    task = _graph_cue_task(stack)
    graph = task["_graph_execution"]
    requests = []
    monitors = []

    def receive(request):
        requests.append(request)
        return httpx.Response(202)

    async def monitor(**kwargs):
        monitors.append(kwargs)
        return ExecutionResult(exit_code=0, summary="Monitor stub: dispatch test only.")

    async with httpx.AsyncClient(transport=httpx.MockTransport(receive)) as client:
        adapter = CueWebhookAdapter(
            hub=stack, worker_id=graph["worker_id"], webhook_url="https://cue.test/hook",
            inflight_state_path=tmp_path / "cue-inflight.json", http_client=client,
        )
        monkeypatch.setattr(adapter, "_monitor_until_settled", monitor)
        prompt = "Node instruction\nInspect the frozen commit and upload a Cue screenshot."
        result = await adapter.run(
            task, None, prompt, is_resume=False, session_ref={"claim_id": "stale-legacy-claim"},
        )
    assert result.exit_code == 0
    assert len(requests) == 1
    data = json.loads(requests[0].content)["data"]
    assert prompt in data["instructions"]
    assert data["attempt_id"] == graph["attempt_id"]
    assert data["fence"] == graph["fence"]
    assert requests[0].headers["x-idempotency-key"] == (
        f"agenttodo:{task['id']}:cue_qc:{graph['attempt_id']}"
    )
    assert monitors[0]["claim_id"] == graph["attempt_id"]


@pytest.mark.asyncio
async def test_worker_graph_claim_reaches_cue_webhook_with_node_contract(stack, tmp_path, monkeypatch):
    task = _graph_cue_task(stack)
    graph = task.pop("_graph_execution")
    graph["upstream_artifacts"] = []  # This dispatch-only claim has no repository.
    graph["current_delivery"] = None
    task.update(current_stage="execute", permission_mode="workspace-write")
    instruction = "Check the delivered commit in Cue and attach a screenshot."
    node = {
        "node_id": graph["node_id"], "node_key": "cue_qc", "task_id": task["id"],
        "instruction": instruction, "acceptance": "A Cue screenshot is attached.",
        "permission_mode": "readonly", "required_capabilities": ["cue", "macos"],
        "legacy_stage_config": graph["legacy_stage_config"],
        "workspace_policy": "none", "require_verdict": True,
    }
    claim = {
        **{key: graph[key] for key in (
            "node_id", "attempt_id", "fence", "worker_id", "upstream_artifacts", "current_delivery",
        )},
        "task_id": task["id"], "task": task, "node": node, "executor": "cue",
        "permission_mode": "readonly", "capabilities": ["cue", "macos"],
    }
    hub = AsyncMock()
    hub.claim_requirement_graph_node.return_value = claim
    hub.report_requirement_graph_node_result.return_value = {"ok": True}
    hub.finalize_requirement_graph_node.return_value = {"ok": True}
    requests = []

    def receive(request):
        requests.append(request)
        return httpx.Response(202)

    async def monitor(**kwargs):
        # This regression covers claim -> dispatch, not external Cue completion.
        return ExecutionResult(exit_code=124, summary="Dispatch-only monitor stub.", allow_fallback_advance=False)

    daemon, adapter, cfg = _make_cue_daemon(
        tmp_path, hub, "https://cue.test/hook", worker_id=graph["worker_id"],
        webhook_token=None,
    )
    cfg.capabilities.append("macos")
    cfg.drain_marker_path = str(tmp_path / "worker.drain")
    async with httpx.AsyncClient(transport=httpx.MockTransport(receive)) as client:
        adapter._client = client
        monkeypatch.setattr(adapter, "_monitor_until_settled", monitor)
        assert await daemon.poll_once()
        await asyncio.wait_for(asyncio.gather(*list(daemon._running.values())), timeout=3)

    assert len(requests) == 1
    data = json.loads(requests[0].content)["data"]
    assert data["stage"] == "cue_qc"
    assert data["role"] == "qc"
    assert data["stage_config"] == node["legacy_stage_config"]
    assert data["permission_mode"] == "readonly"
    assert instruction in data["instructions"]
    assert node["acceptance"] in data["instructions"]
    for key in (
        "node_id", "attempt_id", "fence", "worker_id", "upstream_artifacts", "current_delivery",
    ):
        assert data[key] == graph[key]
    assert "current_delivery is the authoritative checkout binding" in data["instructions"]
    assert requests[0].headers["x-idempotency-key"].endswith(f":cue_qc:{graph['attempt_id']}")
    assert hub.report_requirement_graph_node_result.await_args.kwargs["exit_code"] == 124
    hub.finalize.assert_not_awaited()
    hub.claim.assert_not_awaited()


def test_graph_cue_large_prompt_keeps_fenced_instruction_lookup(stack):
    task = _graph_cue_task(stack)
    graph = task["_graph_execution"]
    payload, raw = build_cloudevents_payload(
        task, stage="cue_qc", claim_id=graph["attempt_id"], dispatch_id="graph-large",
        prompt="Node instruction\n" + "检查截图" * MAX_WEBHOOK_BODY_BYTES,
    )
    assert len(raw) <= MAX_WEBHOOK_BODY_BYTES
    assert json.loads(raw) == payload
    assert "Truncated" in payload["data"]["instructions"]
    assert "get_my_requirement_graph_node" in payload["data"]["instructions"]
    assert payload["data"]["node_id"] == graph["node_id"]
    assert payload["data"]["attempt_id"] == graph["attempt_id"]
    assert payload["data"]["fence"] == graph["fence"]


@pytest.mark.asyncio
async def test_graph_cue_monitor_does_not_settle_on_root_stage(stack, tmp_path):
    task = _graph_cue_task(stack)
    graph = task["_graph_execution"]
    hub = AsyncMock()
    hub.get_task_state.return_value = {
        "status": "running", "current_stage": "execute",
    }
    hub.get_requirement_graph_attempt_state.return_value = {
        "task_id": task["id"], **{k: graph[k] for k in ("node_id", "attempt_id", "fence", "worker_id")},
        "outcome": "running", "node_status": "running", "is_current": True,
    }
    daemon, adapter, _ = _make_cue_daemon(tmp_path, hub, "https://cue.test/hook")
    adapter.worker_id = graph["worker_id"]
    adapter._dispatch_webhook = AsyncMock(return_value=("accepted", 202, "HTTP 202"))
    runner = asyncio.create_task(adapter.run(task, None, "QC instruction", is_resume=False, session_ref={}))
    try:
        await asyncio.sleep(0.1)
        assert not runner.done(), "root execute + running must not settle cue_qc"
        adapter.notify_settled(task["id"], {"status": "done"})
        adapter.notify_settled(f"graph:{graph['attempt_id']}", {"status": "done"})
        await asyncio.sleep(0.06)
        assert not runner.done(), "a heartbeat wake must still read the fenced Node"
        hub.get_task_state.assert_not_awaited()
        assert hub.get_requirement_graph_attempt_state.await_count >= 1
    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)
        await adapter.close()


async def _live_cue_graph(
    app, hub, settings, tmp_path, *, human_gate=False, require_verdict=True,
    ack_timeout_sec=5.0, idle_timeout_sec=5.0, max_retries=2,
):
    daemon, adapter, config = _make_cue_daemon(
        tmp_path, hub, "https://cue.test/hook", worker_id="mac-local", webhook_token=None,
        ack_timeout_sec=ack_timeout_sec,
        idle_timeout_sec=idle_timeout_sec,
    )
    config.capabilities.append("macos")
    config.drain_marker_path = str(tmp_path / "worker.drain")
    daemon.worktrees.repos["agent-todo"] = tmp_path
    adapter._dispatch_webhook = AsyncMock(return_value=("accepted", 202, "HTTP 202"))
    await daemon.heartbeat_once()
    engine = app.state.engine
    task = engine.create_task(TaskCreate(
        title="Live Cue graph", repo="agent-todo", draft=True, max_retries=max_retries,
    ))
    assert [s["name"] for s in task["plan"]["stages"]] == ["execute"]
    engine.create_requirement_graph_draft(task["id"])
    permissions = ["task.claim", "task.submit", "code.read"]
    nodes = [RequirementNodeSpec(
        node_key="cue_qc", instruction="Inspect the delivered page.",
        acceptance="Upload report evidence.", workspace_policy="none", code_input="none",
        required_capabilities=["cue", "macos"], required_permissions=permissions,
        require_verdict=require_verdict,
        legacy_stage_config={"name": "cue_qc", "role": "qc", "default_executor": "cue"},
    )]
    if human_gate:
        nodes.append(RequirementNodeSpec(
            node_key="human", kind="approval", execution_mode="interactive",
            required_gate=True, required_permissions=["task.review"], depends_on=["cue_qc"],
            legacy_stage_config={"human_gate": True},
        ))
    engine.edit_requirement_graph_draft(task["id"], 0, nodes)
    engine.approve_proposal(task["id"])
    engine.seal_requirement_graph(task["id"], 1)
    return task, daemon, adapter, config


async def _graph_cue_identity(daemon):
    assert await daemon.poll_once()
    for _ in range(100):
        entries = daemon.adapters["cue"].journal.load()
        if entries:
            return next(iter(entries.values()))["graph_execution"]
        await asyncio.sleep(0.01)
    pytest.fail("Cue dispatch did not reach the monitor")


async def _submit_cue_mcp(client, settings, task_id, graph, *, verdict="approved", evidence=True):
    identity = {"task_id": task_id, **graph}
    ack = await _mcp_call(client, settings.agent_mcp_token, "report_requirement_graph_progress",
                          {**identity, "message": "Cue is inspecting the page."})
    assert not ack.get("isError"), ack
    if evidence:
        uploaded = await _mcp_call(
            client, settings.agent_mcp_token, "upload_requirement_graph_node_evidence",
            {**identity, "filename": "cue-report.txt", "media_type": "text/plain",
             "content_base64": base64.b64encode(b"Synthetic Cue test evidence.\n").decode()},
        )
        assert not uploaded.get("isError"), uploaded
    summary = "Cue inspection completed.\nAgentTodo acceptance: satisfied"
    result = await _mcp_call(
        client, settings.agent_mcp_token, "submit_requirement_graph_node_result",
        {**identity, "summary": summary, "verdict": verdict},
    )
    assert not result.get("isError"), result
    return summary


@pytest.mark.parametrize("verdict,evidence,expected", [
    ("approved", True, "completed"),
    ("changes_requested", True, "rejected"),
    ("approved", False, "blocked"),
])
async def test_graph_cue_mcp_result_preserves_verdict_evidence_and_human_gate(
    tmp_path, settings, verdict, evidence, expected,
):
    async with open_hub(settings) as (app, hub, client):
        task, daemon, adapter, _ = await _live_cue_graph(app, hub, settings, tmp_path, human_gate=True)
        hub.report_requirement_graph_node_result = AsyncMock(wraps=hub.report_requirement_graph_node_result)
        hub.finalize_requirement_graph_node = AsyncMock(wraps=hub.finalize_requirement_graph_node)
        hub.finalize = AsyncMock(wraps=hub.finalize)
        hub.get_task_state = AsyncMock(side_effect=AssertionError("graph must not read root state"))
        graph = await _graph_cue_identity(daemon)
        runners = list(daemon._running.values())
        try:
            await asyncio.sleep(0.08)
            assert all(not runner.done() for runner in runners)
            root = app.state.db.get_task(task["id"])
            assert (root["current_stage"], root["status"]) == ("execute", "running")
            summary = await _submit_cue_mcp(client, settings, task["id"], graph, verdict=verdict, evidence=evidence)
            await asyncio.wait_for(asyncio.gather(*runners), timeout=3)
            state = await hub.get_requirement_graph_attempt_state(task["id"], graph["node_id"],
                worker_id=graph["worker_id"], attempt_id=graph["attempt_id"], fence=graph["fence"])
            assert state["outcome"] == expected
            assert state["verdict"] == verdict
            assert state["summary"] == summary
            assert bool(state["evidence_artifact_ids"]) == evidence
            assert hub.report_requirement_graph_node_result.await_count == 1
            assert hub.report_requirement_graph_node_result.await_args.kwargs["verdict"] == verdict
            assert hub.finalize_requirement_graph_node.await_count == 1
            hub.finalize.assert_not_awaited()
            hub.get_task_state.assert_not_awaited()
            summaries = app.state.db.query_all("SELECT * FROM result_summaries WHERE source_attempt_id=?", (graph["attempt_id"],))
            assert len(summaries) == 1
            artifacts = app.state.db.query_all("SELECT * FROM artifacts WHERE attempt_id=?", (graph["attempt_id"],))
            assert [item["artifact_id"] for item in artifacts] == state["evidence_artifact_ids"]
            assert all(item["node_id"] == graph["node_id"] for item in artifacts)
            gate = next(n for n in app.state.engine.get_requirement_graph_state(task["id"])["graph"]["nodes"] if n["node_key"] == "human")
            assert gate["status"] != "succeeded"
            assert app.state.db.get_task(task["id"])["status"] != "done"
            assert not adapter.journal.load()
            assert not daemon.graph_journal.load()
        finally:
            for runner in runners:
                runner.cancel()
            await asyncio.gather(*runners, return_exceptions=True)
            await adapter.close()


@pytest.mark.parametrize("verdict,exit_code,require_verdict", [
    (None, 1, True),  # T-695: blocked was only declared in the summary.
    ("blocked", 0, True),
    ("blocked", 1, True),
    ("blocked", 1, False),
])
@pytest.mark.parametrize("resume", ["answer_clarification", "request_rework"])
async def test_graph_cue_blocked_result_holds_without_retry_and_preserves_evidence(
    tmp_path, settings, verdict, exit_code, require_verdict, resume,
):
    async with open_hub(settings) as (app, hub, client):
        task, daemon, adapter, _ = await _live_cue_graph(
            app, hub, settings, tmp_path, require_verdict=require_verdict,
        )
        hub.report_requirement_graph_node_result = AsyncMock(wraps=hub.report_requirement_graph_node_result)
        graph = await _graph_cue_identity(daemon)
        runners = list(daemon._running.values())
        reason = "Browser cannot inspect the page because it is behind a login wall."
        summary = ("Verdict: blocked。" if verdict is None else "") + reason + "\nAgentTodo acceptance: incomplete"
        try:
            uploaded = await _mcp_call(client, settings.agent_mcp_token, "upload_requirement_graph_node_evidence", {
                "task_id": task["id"], **graph, "filename": "login-wall.txt",
                "content_base64": base64.b64encode(b"Synthetic login-wall evidence.\n").decode(),
            })
            assert not uploaded.get("isError"), uploaded
            submitted = await _mcp_call(client, settings.agent_mcp_token, "submit_requirement_graph_node_result", {
                "task_id": task["id"], **graph, "summary": summary, "exit_code": exit_code, "verdict": verdict,
            })
            assert not submitted.get("isError"), submitted
            await asyncio.wait_for(asyncio.gather(*runners), timeout=3)
            state = await hub.get_requirement_graph_attempt_state(
                task["id"], graph["node_id"],
                **{key: graph[key] for key in ("worker_id", "attempt_id", "fence")},
            )
            assert (state["outcome"], state["node_status"], state["task_status"]) == ("blocked", "in_review", "in_review")
            assert state["summary"] == summary
            expected_verdict = verdict or "blocked"
            assert state["verdict"] == expected_verdict
            engine = app.state.engine
            held = app.state.db.get_task(task["id"])
            assert held["needs_human"] and reason in held["blocking_question"]
            assert "Node cue_qc (blocked)" in held["result_summary"]
            assert summary in held["result_summary"]
            assert app.state.db.query_one(
                "SELECT status FROM requirements WHERE task_id=? AND depth=0", (task["id"],)
            )["status"] == "needs_review"
            evidence, = engine.list_attachments(task["id"])
            assert evidence["node_id"] == graph["node_id"]
            assert evidence["attempt_id"] == graph["attempt_id"]
            assert state["evidence_artifact_ids"] == [evidence["id"]]
            result_kwargs = hub.report_requirement_graph_node_result.await_args.kwargs
            assert result_kwargs["verdict"] == expected_verdict
            replay = engine.report_requirement_graph_node_result(
                task["id"], graph["node_id"], graph["attempt_id"], graph["fence"], graph["worker_id"],
                exit_code=result_kwargs["exit_code"], summary=result_kwargs["summary"],
                verdict=result_kwargs["verdict"], session_ref=result_kwargs["session_ref"],
            )
            assert replay["idempotent_replay"]
            # Neither a scheduler refresh nor a late timeout may replace the blocker.
            for _ in range(2):
                engine.refresh_requirement_graph(task["id"])
                assert not await daemon.poll_once()
            with pytest.raises(EngineError) as late_timeout:
                engine.report_requirement_graph_node_result(
                    task["id"], graph["node_id"], graph["attempt_id"], graph["fence"], graph["worker_id"],
                    exit_code=124, summary="cue did not acknowledge within ack_timeout (300s)",
                )
            assert late_timeout.value.code == "result_conflict"
            assert app.state.db.get_task(task["id"])["result_summary"] == held["result_summary"]
            assert app.state.db.query_one("SELECT COUNT(*) AS n FROM attempt_history WHERE node_id=?", (graph["node_id"],))["n"] == 1
            assert adapter._dispatch_webhook.await_count == 1
            assert not adapter.journal.load() and not daemon.graph_journal.load()

            if resume == "request_rework":
                engine.request_rework(task["id"], "Inspect a public page.", node_id=graph["node_id"])
                engine.refresh_requirement_graph(task["id"])
            else:
                engine.answer_clarification(task["id"], "Inspect a public page.")
            fresh = await hub.claim_requirement_graph_node(graph["worker_id"], available_executors=["cue"])
            assert fresh["attempt_id"] != graph["attempt_id"] and fresh["fence"] == graph["fence"] + 1
            assert app.state.db.query_one("SELECT outcome FROM attempt_history WHERE attempt_id=?", (graph["attempt_id"],))["outcome"] == "blocked"
            assert engine.list_attachments(task["id"]) == [evidence]
        finally:
            for runner in runners:
                runner.cancel()
            await asyncio.gather(*runners, return_exceptions=True)
            await adapter.close()


@pytest.mark.parametrize("silent", [False, True])
@pytest.mark.parametrize("read_timeout_mode", [False, True])
async def test_graph_cue_monitor_ignores_local_ack_and_idle_deadlines(
    tmp_path, silent, read_timeout_mode,
):
    graph = {"node_id": "qc", "attempt_id": "cue-attempt", "fence": 1, "worker_id": "cue-test"}
    times = iter([0.0, 121.0, 299.0, 400.0] if silent else [0.0, 121.0, 180.0, 400.0])
    observed = []
    current = 0.0

    async def state_at_time(*args, **kwargs):
        nonlocal current
        current = next(times)
        observed.append(current)
        state = {**graph, "outcome": "running", "node_status": "running", "is_current": True}
        if not silent and current >= 180:
            state["last_agent_activity_at"] = "2026-12-22T18:03:00Z"
        if current == 400:
            state["pending_result"] = {"exit_code": 0, "summary": "QC complete", "verdict": "approved"}
        return state

    hub = AsyncMock()
    hub.get_requirement_graph_attempt_state.side_effect = state_at_time
    adapter = CueWebhookAdapter(
        hub=hub, worker_id=graph["worker_id"], webhook_url="https://cue.test/hook",
        inflight_state_path=str(tmp_path / "ack.json"), state_poll_interval_sec=0.01,
        ack_timeout_sec=1.0, idle_timeout_sec=0.2, clock=lambda: current,
    )
    try:
        assert adapter.ack_timeout_sec == 1.0
        result = await adapter._monitor_until_settled(
            task_id="cue-task", stage="qc", claim_id=graph["attempt_id"], dispatch_id="dispatch",
            elapsed_before_start=0, read_timeout_mode=read_timeout_mode, graph=graph,
        )
        assert len(observed) == 4  # It waited past the configured local deadlines.
        assert result.exit_code == 0
        assert result.summary == "QC complete"
        assert not result.allow_fallback_advance
        hub.get_task_state.assert_not_awaited()
    finally:
        await adapter.close()


async def test_graph_cue_silent_attempt_waits_for_hub_owned_progress_hold(tmp_path, settings):
    async with open_hub(settings) as (app, hub, client):
        task, daemon, adapter, _ = await _live_cue_graph(
            app, hub, settings, tmp_path, ack_timeout_sec=0.12,
            idle_timeout_sec=0.12, max_retries=1,
        )
        try:
            graph = await _graph_cue_identity(daemon)
            await asyncio.sleep(0.25)  # Exceed both configured Cue-local deadlines.
            state = await hub.get_requirement_graph_attempt_state(
                task["id"], graph["node_id"],
                **{key: graph[key] for key in ("worker_id", "attempt_id", "fence")},
            )
            assert state["outcome"] == "running"
            await _submit_cue_mcp(client, settings, task["id"], graph)
            await asyncio.wait_for(
                asyncio.gather(*list(daemon._running.values())), timeout=3,
            )
            state = await hub.get_requirement_graph_attempt_state(
                task["id"], graph["node_id"],
                **{key: graph[key] for key in ("worker_id", "attempt_id", "fence")},
            )
            assert state["outcome"] == "completed" and state["node_status"] == "succeeded"
            assert state["fence"] == graph["fence"]
            assert adapter._dispatch_webhook.await_count == 1
            assert not await daemon.poll_once()
        finally:
            await adapter.close()


@pytest.mark.parametrize("changed", [
    {"outcome": "cancelled"}, {"outcome": "revoked"}, {"outcome": "lease_expired"},
    {"is_current": False}, {"worker_id": "other-worker"}, {"fence": 4},
    {"node_status": "cancelled"}, {"lease_expires_at": "2000-01-01T00:00:00Z"},
])
async def test_graph_cue_monitor_fails_closed_on_abort_or_takeover(stack, tmp_path, changed):
    task = _graph_cue_task(stack)
    graph = task["_graph_execution"]
    identity = {k: graph[k] for k in ("node_id", "attempt_id", "fence", "worker_id")}
    hub = AsyncMock()
    hub.get_requirement_graph_attempt_state.return_value = {
        **identity, "outcome": "running", "node_status": "running", "is_current": True, **changed,
    }
    _, adapter, _ = _make_cue_daemon(tmp_path, hub, "https://cue.test/hook")
    result = await adapter.monitor_recovered({
        "task_id": task["id"], "stage": "cue_qc", "claim_id": graph["attempt_id"],
        "dispatch_id": "fenced-dispatch", "graph_execution": identity,
    })
    assert result.exit_code == 1
    assert result.skip_finalize
    assert not result.settled_remotely
    hub.get_task_state.assert_not_awaited()
    await adapter.close()


@pytest.mark.parametrize("outcome,verdict", [("completed", "approved"), ("blocked", None)])
async def test_graph_cue_does_not_resubmit_a_remotely_committed_result(
    tmp_path, settings, outcome, verdict,
):
    async with open_hub(settings) as (app, hub, client):
        task, daemon, adapter, _ = await _live_cue_graph(app, hub, settings, tmp_path)
        observed = []
        monitor = adapter._monitor_until_settled

        async def capture_result(**kwargs):
            result = await monitor(**kwargs)
            observed.append(result)
            return result

        adapter._monitor_until_settled = capture_result
        hub.report_requirement_graph_node_result = AsyncMock(wraps=hub.report_requirement_graph_node_result)
        hub.finalize_requirement_graph_node = AsyncMock(wraps=hub.finalize_requirement_graph_node)
        graph = await _graph_cue_identity(daemon)
        runners = list(daemon._running.values())
        try:
            if outcome == "completed":
                uploaded = await _mcp_call(client, settings.agent_mcp_token, "upload_requirement_graph_node_evidence", {
                    "task_id": task["id"], **graph, "filename": "qc.txt",
                    "content_base64": base64.b64encode(b"Synthetic finalized result evidence.").decode(),
                })
                assert not uploaded.get("isError"), uploaded
                app.state.engine.finish_requirement_graph_node(
                    task["id"], graph["node_id"], graph["attempt_id"], graph["fence"],
                    graph["worker_id"], "Already committed QC.\nAgentTodo acceptance: satisfied", verdict=verdict,
                )
            else:
                app.state.engine.request_requirement_graph_clarification(
                    task["id"], graph["node_id"], graph["attempt_id"], graph["fence"], "Human input needed.",
                )
            # Losing the lease after a remote submit must wake, not cancel, Cue.
            await daemon.heartbeat_once()
            await asyncio.wait_for(asyncio.gather(*runners), timeout=3)
            assert len(observed) == 1
            assert observed[0].settled_remotely
            assert observed[0].verdict == verdict
            assert bool(observed[0].artifacts["evidence_artifact_ids"]) == (outcome == "completed")
            hub.report_requirement_graph_node_result.assert_not_awaited()
            hub.finalize_requirement_graph_node.assert_not_awaited()
            state = await hub.get_requirement_graph_attempt_state(task["id"], graph["node_id"],
                worker_id=graph["worker_id"], attempt_id=graph["attempt_id"], fence=graph["fence"])
            assert state["outcome"] == outcome
            assert not daemon.graph_journal.load()
        finally:
            for runner in runners:
                runner.cancel()
            await asyncio.gather(*runners, return_exceptions=True)
            await adapter.close()


@pytest.mark.parametrize("journal_source", ["graph_and_cue", "cue_only", "legacy"])
async def test_graph_cue_restart_reattaches_fenced_monitor_without_retrigger(
    tmp_path, settings, journal_source,
):
    async with open_hub(settings) as (app, hub, client):
        task, first, adapter1, config = await _live_cue_graph(app, hub, settings, tmp_path)
        graph = await _graph_cue_identity(first)
        first._shutting_down = True
        runners = list(first._running.values())
        for runner in runners:
            runner.cancel()
        await asyncio.gather(*runners)
        assert first.graph_journal.load()[graph["attempt_id"]].get("exit_code") is None
        entry = adapter1.journal.load()[f"graph:{graph['attempt_id']}"]
        assert entry["graph_execution"] == graph
        assert entry["require_verdict"] is True
        # Checkout proof is local worker state and survives monitor recovery.
        entry["observed_head"] = "a" * 40
        adapter1.journal.upsert(f"graph:{graph['attempt_id']}", entry)
        if journal_source == "cue_only":
            first.graph_journal.remove(graph["attempt_id"])
        elif journal_source == "legacy":
            old_graph = first.graph_journal.load()[graph["attempt_id"]]
            old_graph.pop("graph_execution", None)
            old_graph.pop("require_verdict", None)
            first.graph_journal.put(graph["attempt_id"], old_graph)
            old_cue = adapter1.journal.load().pop(f"graph:{graph['attempt_id']}")
            old_cue.pop("graph_execution", None)
            old_cue.pop("require_verdict", None)
            adapter1.journal.remove(f"graph:{graph['attempt_id']}")
            adapter1.journal.upsert(task["id"], old_cue)
        second, adapter2, cfg = _make_cue_daemon(
            tmp_path, hub, "https://cue.test/hook", worker_id=config.worker_id, webhook_token=None,
        )
        cfg.capabilities.append("macos")
        cfg.drain_marker_path = config.drain_marker_path
        adapter2._dispatch_webhook = AsyncMock(side_effect=AssertionError("must not retrigger Cue"))
        second.worktrees.prepare = AsyncMock(side_effect=AssertionError("must not recreate checkout"))
        hub.report_requirement_graph_node_result = AsyncMock(wraps=hub.report_requirement_graph_node_result)
        hub.finalize = AsyncMock(wraps=hub.finalize)
        hub.get_task_state = AsyncMock(side_effect=AssertionError("must not read legacy task state"))
        try:
            recovered = await second.recover_graph_attempts()
            recovered += await second.recover_inflight_tasks()
            assert recovered
            resumed = list(second._running.values())
            await asyncio.sleep(0.08)
            assert all(not runner.done() for runner in resumed)
            await second.heartbeat_once()
            await _submit_cue_mcp(client, settings, task["id"], graph)
            await asyncio.wait_for(asyncio.gather(*resumed), timeout=3)
            result = hub.report_requirement_graph_node_result.await_args.kwargs
            assert result["verdict"] == "approved"
            assert result["session_ref"]["observed_head"] == "a" * 40
            assert hub.report_requirement_graph_node_result.await_count == 1
            assert adapter1._dispatch_webhook.await_count == 1
            adapter2._dispatch_webhook.assert_not_awaited()
            second.worktrees.prepare.assert_not_awaited()
            hub.finalize.assert_not_awaited()
            hub.get_task_state.assert_not_awaited()
            assert not second.graph_journal.load()
            assert not adapter2.journal.load()
        finally:
            for runner in second._running.values():
                runner.cancel()
            await asyncio.gather(*second._running.values(), return_exceptions=True)
            await adapter1.close()
            await adapter2.close()


async def test_graph_cue_result_and_activity_are_fenced_and_cannot_replace_first_submission(tmp_path, settings):
    async with open_hub(settings) as (app, hub, client):
        task, _, adapter, config = await _live_cue_graph(app, hub, settings, tmp_path, human_gate=True)
        claim = await hub.claim_requirement_graph_node(config.worker_id, available_executors=["cue"])
        graph = {key: claim[key] for key in ("node_id", "attempt_id", "fence", "worker_id")}
        args = {"task_id": task["id"], **graph}
        state_args = {key: graph[key] for key in ("worker_id", "attempt_id", "fence")}
        app.state.db.update_task(task["id"], last_agent_activity_at="2099-01-01T00:00:00Z")
        state = await hub.get_requirement_graph_attempt_state(task["id"], graph["node_id"], **state_args)
        assert state["last_agent_activity_at"] is None, "root activity cannot acknowledge this Node"
        assert state["pending_result"] is None
        for wrong in ({"worker_id": "other"}, {"fence": graph["fence"] + 1}):
            with pytest.raises(httpx.HTTPStatusError) as denied:
                await hub.get_requirement_graph_attempt_state(task["id"], graph["node_id"], **{**state_args, **wrong})
            assert denied.value.response.status_code == 400
            assert denied.value.response.json()["error"]["code"] == "forbidden"
        for wrong in ({"worker_id": "other"}, {"fence": graph["fence"] + 1}, {"node_id": "unknown-node"}):
            for tool, content in (
                ("report_requirement_graph_progress", {"message": "Wrong owner"}),
                ("submit_requirement_graph_node_result", {"summary": "Wrong owner", "verdict": "approved"}),
            ):
                rejected = await _mcp_call(client, settings.agent_mcp_token, tool, {**args, **content, **wrong})
                assert rejected.get("isError"), rejected
        engine = app.state.engine
        with pytest.raises(EngineError) as denied_actor:
            engine.submit_requirement_graph_node_result(
                task["id"], graph["node_id"], graph["attempt_id"], graph["fence"], config.worker_id,
                "Forged actor", verdict="approved", actor="executor:codex-osaka",
            )
        assert denied_actor.value.code == "forbidden"
        no_verdict = await _mcp_call(client, settings.agent_mcp_token, "submit_requirement_graph_node_result",
                                    {**args, "summary": "Missing verdict"})
        assert no_verdict.get("isError")
        forged_proof = await _mcp_call(client, settings.agent_mcp_token, "submit_requirement_graph_node_result",
            {**args, "summary": "Forged proof", "verdict": "approved", "session_ref": {"observed_head": "a" * 40}})
        assert forged_proof.get("isError")
        await _submit_cue_mcp(client, settings, task["id"], graph)
        summary = "Cue inspection completed.\nAgentTodo acceptance: satisfied"
        replay = engine.submit_requirement_graph_node_result(
            task["id"], graph["node_id"], graph["attempt_id"], graph["fence"], config.worker_id,
            summary, verdict="approved", actor="executor:cue",
        )
        assert replay["idempotent_replay"] is True
        with pytest.raises(EngineError) as conflict:
            engine.submit_requirement_graph_node_result(
                task["id"], graph["node_id"], graph["attempt_id"], graph["fence"], config.worker_id,
                "Replacement", verdict="changes_requested", actor="executor:cue",
            )
        assert conflict.value.code == "result_conflict"
        state = await hub.get_requirement_graph_attempt_state(task["id"], graph["node_id"], **state_args)
        assert state["last_agent_activity_at"]
        assert state["pending_result"] == {"summary": summary, "verdict": "approved", "exit_code": 0}
        assert state["outcome"] == "running", "only the worker can add checkout proof and commit"
        # Revocation still blocks both progress and result submission.
        with app.state.db.transaction() as conn:
            conn.execute("UPDATE project_agent_grants SET enabled=0 WHERE project_id=? AND agent_id=?",
                         ("agent-todo", "cue"))
        revoked = await _mcp_call(client, settings.agent_mcp_token, "submit_requirement_graph_node_result",
                                  {**args, "summary": summary, "verdict": "approved"})
        assert revoked.get("isError")
        await adapter.close()


# =============================================================================
# 2. Targeted Regression Tests for the 4 Hub Issues Confirmed in T-124
# =============================================================================


def test_regression_1_finalize_fallback_advance_fuse(stack):
    """Issue ①: finalize(exit_code=0) must never advance running tasks when
    allow_fallback_advance=False or stage_executor=='cue'."""
    e = stack.engine

    # Case A: explicit allow_fallback_advance=False on a generic task
    t1 = e.create_task(TaskCreate(title="generic no fallback", max_retries=0))
    claimed1 = e.claim("w1", ["codex"])
    c1 = claimed1["session_refs"]["execute"]["claim_id"]
    after1 = e.finalize_from_worker(
        t1["id"],
        WorkerFinalizeRequest(
            worker_id="w1",
            stage="execute",
            stage_attempt_id=c1,
            exit_code=0,
            summary="empty exit",
            allow_fallback_advance=False,
        ),
    )
    assert after1["status"] == "failed"
    assert after1["needs_human"] is True
    assert after1["status"] != "in_review"

    # Case B: stage_executor=='cue' defense-in-depth even if caller omits allow_fallback_advance
    t2 = e.create_task(
        TaskCreate(title="cue no fallback", stage_executor="cue", max_retries=1)
    )
    claimed2 = e.claim("cue-vm-01", ["cue"])
    c2 = claimed2["session_refs"]["execute"]["claim_id"]
    after2 = e.finalize_from_worker(
        t2["id"],
        WorkerFinalizeRequest(
            worker_id="cue-vm-01",
            stage="execute",
            stage_attempt_id=c2,
            exit_code=0,
            allow_fallback_advance=True,  # Hub fuse still blocks cue fallback!
        ),
    )
    assert after2["status"] == "queued"
    assert after2["retry_count"] == 1
    assert after2["status"] != "in_review"
    e.cancel_task(t2["id"], "done testing case B")

    # Case C: once Cue already submitted via MCP, finalize(exit_code=0, allow_fallback_advance=False)
    # records session_ref cleanly without overwriting status or summary.
    t3 = e.create_task(TaskCreate(title="cue already settled", stage_executor="cue"))
    claimed3 = e.claim("cue-vm-01", ["cue"])
    assert claimed3["id"] == t3["id"]
    c3 = claimed3["session_refs"]["execute"]["claim_id"]
    e.submit_stage_result(t3["id"], "real cue output", attempt_id=c3)
    after3 = e.finalize_from_worker(
        t3["id"],
        WorkerFinalizeRequest(
            worker_id="cue-vm-01",
            stage="execute",
            stage_attempt_id=c3,
            exit_code=0,
            session_ref={"executor": "cue", "dispatch_id": f"agenttodo:{t3['id']}:execute:{c3}"},
            allow_fallback_advance=False,
        ),
    )
    assert after3["status"] == "in_review"
    assert after3["result_summary"] == "real cue output"
    assert after3["session_refs"]["execute"]["dispatch_id"].endswith(c3)


def test_regression_2_heartbeat_distinguishes_settled_vs_abort(stack):
    """Issue ②: heartbeat classifies MCP-settled states (in_review/blocked/done/
    advanced stage) into settled_task_ids instead of abort_task_ids."""
    e = stack.engine

    # in_review -> settled
    t_rev = e.create_task(TaskCreate(title="rev", stage_executor="cue"))
    e.claim("cue-vm-01", ["cue"])
    e.submit_stage_result(t_rev["id"], "done")
    hb = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_rev["id"]]
        )
    )
    assert hb["settled_task_ids"] == [t_rev["id"]]
    assert hb["abort_task_ids"] == []

    # done -> settled
    e.complete_task(t_rev["id"], "ok")
    hb_done = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_rev["id"]]
        )
    )
    assert hb_done["settled_task_ids"] == [t_rev["id"]]
    assert hb_done["abort_task_ids"] == []

    # blocked -> settled
    t_blk = e.create_task(TaskCreate(title="blk", stage_executor="cue"))
    e.claim("cue-vm-01", ["cue"])
    e.request_clarification(t_blk["id"], "need info")
    hb_blk = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_blk["id"]]
        )
    )
    assert hb_blk["settled_task_ids"] == [t_blk["id"]]
    assert hb_blk["abort_task_ids"] == []

    # Multi-stage dev_review: dev completed -> review queued AND even claimed by reviewer -> settled for dev worker!
    t_multi = e.create_task(
        TaskCreate(title="multi", workflow_type=WorkflowType.DEV_REVIEW, stage_executor="cue")
    )
    e.claim("cue-vm-01", ["cue"])
    e.submit_stage_result(t_multi["id"], "dev complete")
    hb_q = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_multi["id"]]
        )
    )
    assert hb_q["settled_task_ids"] == [t_multi["id"]]
    assert hb_q["abort_task_ids"] == []

    e.claim("mac-reviewer", ["antigravity"])
    hb_claimed_next = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_multi["id"]]
        )
    )
    assert hb_claimed_next["settled_task_ids"] == [t_multi["id"]]
    assert hb_claimed_next["abort_task_ids"] == []

    # cancelled -> abort
    t_can = e.create_task(TaskCreate(title="can", stage_executor="cue"))
    e.claim("cue-vm-01", ["cue"])
    e.cancel_task(t_can["id"], "stop")
    hb_can = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_can["id"]]
        )
    )
    assert hb_can["abort_task_ids"] == [t_can["id"]]
    assert hb_can["settled_task_ids"] == []

    # lease expired & requeued on same stage -> abort
    t_exp = e.create_task(TaskCreate(title="exp", stage_executor="cue", max_retries=2))
    e.claim("cue-vm-01", ["cue"])
    stack.db.update_task(t_exp["id"], lease_expires_at="2000-01-01T00:00:00+00:00")
    assert e.reclaim_expired_leases() == 1
    hb_exp = e.heartbeat(
        WorkerHeartbeatRequest(
            worker_id="cue-vm-01", capabilities=["cue"], running_task_ids=[t_exp["id"]]
        )
    )
    assert hb_exp["abort_task_ids"] == [t_exp["id"]]
    assert hb_exp["settled_task_ids"] == []


def test_regression_4_claim_id_and_attempt_id_fencing_on_cue_path(stack):
    """Issue ④: claim_id/attempt_id fencing covers cue and all workflows
    (not only design_first), including MCP idempotency & stale write rejection."""
    e = stack.engine
    t = e.create_task(TaskCreate(title="fenced cue", stage_executor="cue", max_retries=2))

    # Attempt 1
    c1_task = e.claim("cue-vm-01", ["cue"])
    c1 = c1_task["session_refs"]["execute"]["claim_id"]
    assert c1

    # Timeout -> re-queued -> Attempt 2 with distinct claim_id
    e.finalize_from_worker(
        t["id"],
        WorkerFinalizeRequest(
            worker_id="cue-vm-01",
            stage="execute",
            stage_attempt_id=c1,
            exit_code=124,
            allow_fallback_advance=False,
        ),
    )
    c2_task = e.claim("cue-vm-01", ["cue"])
    c2 = c2_task["session_refs"]["execute"]["claim_id"]
    assert c2 and c2 != c1

    # Stale worker finalize with missing or old claim_id C1 is ignored
    for bad_attempt in (None, c1):
        res = e.finalize_from_worker(
            t["id"],
            WorkerFinalizeRequest(
                worker_id="cue-vm-01",
                stage="execute",
                stage_attempt_id=bad_attempt,
                exit_code=1,
                summary="stale failure",
                allow_fallback_advance=False,
            ),
        )
        assert res["status"] == "running"
        assert res["session_refs"]["execute"]["claim_id"] == c2
        assert stack.db.list_events(t["id"])[-1]["payload"]["ignored"] is True

    # Stale MCP report_progress / request_clarification / submit_stage_result with C1 are rejected
    with pytest.raises(EngineError, match="stale attempt_id"):
        e.report_progress(t["id"], "late progress from attempt 1", attempt_id=c1)
    with pytest.raises(EngineError, match="stale attempt_id"):
        e.request_clarification(t["id"], "late question", attempt_id=c1)
    with pytest.raises(EngineError, match="stale attempt_id"):
        e.submit_stage_result(t["id"], "stale result from attempt 1", attempt_id=c1)
    assert stack.db.get_task(t["id"])["status"] == "running"

    # Attempt 2 submits successfully with C2
    done2 = e.submit_stage_result(t["id"], "fresh attempt 2 result", attempt_id=c2)
    assert done2["status"] == "in_review"
    assert done2["result_summary"] == "fresh attempt 2 result"
    events_before = len(stack.db.list_events(t["id"]))

    # Duplicate submit_stage_result with the SAME attempt_id C2 is idempotent (no error, no dup event)
    dup = e.submit_stage_result(t["id"], "fresh attempt 2 result", attempt_id=c2)
    assert dup["status"] == "in_review"
    assert dup["result_summary"] == "fresh attempt 2 result"
    assert len(stack.db.list_events(t["id"])) == events_before

    # Late report_progress after task left running is silently ignored
    assert e.report_progress(t["id"], "late noise") is None
    assert len(stack.db.list_events(t["id"])) == events_before


# =============================================================================
# 3. Six End-to-End Fake Cue Endpoint Scenarios
# =============================================================================


async def test_e2e_scenario_1_normal_flow_trigger_mcp_progress_submit_settle(
    tmp_path, settings, caplog
):
    """Scenario 1: Normal flow (trigger -> MCP get_my_task + report_progress +
    submit_stage_result -> clean worker wrap-up, zero overwrite, named actor audit)."""
    s = settings.model_copy(update={"agent_mcp_tokens": f"cue={FAKE_CUE_MCP_TOKEN}"})
    caplog.set_level(logging.INFO)

    async with open_hub(s) as (app, hub, client):
        async def handle_hook(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.method == "POST"
            assert rec.headers.get("authorization") == f"Bearer {FAKE_HOOK_TOKEN}"
            assert rec.headers.get("content-type") == "application/json"
            assert rec.json_body is not None
            assert len(rec.raw_body) < 2 * 1024 * 1024
            assert FAKE_HOOK_TOKEN.encode() not in rec.raw_body
            assert s.worker_token.encode() not in rec.raw_body
            assert FAKE_CUE_MCP_TOKEN.encode() not in rec.raw_body

            ce = rec.json_body
            assert ce["specversion"] == "1.0"
            assert ce["source"] == "agenttodo"
            assert ce["type"] == "task.claimed"
            assert rec.headers.get("x-idempotency-key") == ce["id"]
            data = ce["data"]
            assert data["attempt"] == 1
            tid = data["task_id"]
            attempt_id = data["attempt_id"]

            async def run_cue_agent():
                await asyncio.sleep(0.05)
                ctx = await _mcp_call(
                    client, FAKE_CUE_MCP_TOKEN, "get_my_task", {"task_id": tid}
                )
                assert not ctx.get("isError")
                assert ctx["structuredContent"]["attempt_id"] == attempt_id
                p = await _mcp_call(
                    client,
                    FAKE_CUE_MCP_TOKEN,
                    "report_progress",
                    {"task_id": tid, "message": "Cue started working", "attempt_id": attempt_id},
                )
                assert not p.get("isError")
                await asyncio.sleep(0.05)
                sub = await _mcp_call(
                    client,
                    FAKE_CUE_MCP_TOKEN,
                    "submit_stage_result",
                    {
                        "task_id": tid,
                        "summary": "Cue final deliverable",
                        "attempt_id": attempt_id,
                    },
                )
                assert not sub.get("isError")

            fake_cue.spawn(run_cue_agent())
            return 202, json.dumps({"accepted": True})

        async with FakeCueWebhookServer(handle_hook) as fake_cue:
            daemon, adapter, cfg = _make_cue_daemon(tmp_path, hub, fake_cue.url)
            task = app.state.engine.create_task(
                TaskCreate(
                    title="Cue E2E normal",
                    description="Run via fake Cue webhook",
                    stage_executor="cue",
                )
            )
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            await adapter.close()

            assert len(fake_cue.requests) == 1
            final = app.state.db.get_task(task["id"])
            assert final["status"] == "in_review"
            assert final["result_summary"] == "Cue final deliverable"
            assert final["session_refs"]["execute"]["executor"] == "cue"
            assert final["session_refs"]["execute"]["dispatch_id"].startswith(
                f"agenttodo:{task['id']}:execute:"
            )
            # Journal emptied cleanly
            assert adapter.journal.load() == {}
            # Named actor recorded cleanly; no spurious abort warning; no secret in logs
            events = app.state.db.list_events(task["id"], 20)
            assert any(
                ev["event_type"] == "stage_completed" and ev["actor"] == "executor:cue"
                for ev in events
            )
            assert any(
                ev["event_type"] == "finalized" and "state already 'in_review'" in ev["content"]
                for ev in events
            )
            assert not any("aborting task" in r.message for r in caplog.records)
            assert not any(FAKE_HOOK_TOKEN in r.getMessage() for r in caplog.records)


async def test_e2e_scenario_2_duplicate_dispatch_preserves_same_id(
    tmp_path, settings
):
    """Scenario 2: Retryable webhook error (503 -> 202) retries with the EXACT
    same CloudEvents id and X-Idempotency-Key; ReadTimeout does NOT blind-retry."""
    async with open_hub(settings) as (app, hub, client):
        seen_ids: list[str] = []
        seen_idem_keys: list[str] = []

        async def handle_flaky(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.json_body is not None
            seen_ids.append(rec.json_body["id"])
            seen_idem_keys.append(rec.headers["x-idempotency-key"])
            if len(seen_ids) == 1:
                return 503, json.dumps({"error": "temporary overload"})
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]

            async def complete():
                await asyncio.sleep(0.03)
                # Duplicate submit with same attempt_id also succeeds idempotently
                for _ in range(2):
                    r = await _mcp_call(
                        client,
                        settings.agent_mcp_token,
                        "submit_stage_result",
                        {"task_id": tid, "summary": "dedup ok", "attempt_id": attempt_id},
                    )
                    assert not r.get("isError")

            fake_cue.spawn(complete())
            return 202, json.dumps({"accepted": True})

        async with FakeCueWebhookServer(handle_flaky) as fake_cue:
            daemon, adapter, _ = _make_cue_daemon(tmp_path, hub, fake_cue.url)
            task = app.state.engine.create_task(
                TaskCreate(title="Retry same id", stage_executor="cue")
            )
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            await adapter.close()

            assert len(seen_ids) == 2
            assert seen_ids[0] == seen_ids[1]
            assert seen_idem_keys[0] == seen_idem_keys[1] == seen_ids[0]
            final = app.state.db.get_task(task["id"])
            assert final["status"] == "in_review"
            assert final["result_summary"] == "dedup ok"

        # ReadTimeout sub-check: request arrives, Cue doesn't answer HTTP in time
        # but DOES call MCP -> worker must NOT send a duplicate POST!
        async def handle_slow_response(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.json_body is not None
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]

            async def finish_via_mcp():
                await asyncio.sleep(0.15)
                await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {"task_id": tid, "summary": "recovered from read timeout", "attempt_id": attempt_id},
                )

            slow_cue.spawn(finish_via_mcp())
            await asyncio.sleep(0.4)  # exceeds dispatch_timeout_sec=0.1
            return 202, "{}"

        async with FakeCueWebhookServer(handle_slow_response) as slow_cue:
            daemon2, adapter2, _ = _make_cue_daemon(
                tmp_path,
                hub,
                slow_cue.url,
                dispatch_timeout_sec=0.1,
                read_timeout_ack_window_sec=1.0,
                inflight_path=tmp_path / "slow-inflight.json",
            )
            t2 = app.state.engine.create_task(
                TaskCreate(title="ReadTimeout observe", stage_executor="cue")
            )
            assert await daemon2.poll_once() is True
            await asyncio.gather(*list(daemon2._running.values()))
            await adapter2.close()

            assert len(slow_cue.requests) == 1  # NO blind duplicate POST!
            assert app.state.db.get_task(t2["id"])["status"] == "in_review"
            assert app.state.db.get_task(t2["id"])["result_summary"] == "recovered from read timeout"


async def test_e2e_scenario_3_webhook_accepted_but_never_writes_back_timeouts(
    tmp_path, settings
):
    """Scenario 3: Webhook returns 200/202 but Cue never writes back ->
    ack_timeout and idle_timeout reclaim with exit_code=124, NEVER in_review."""
    async with open_hub(settings) as (app, hub, client):
        # 3a: Silent 200 OK (handshake mode / dead agent) -> ack_timeout reclaims
        async def handle_silent(rec: RecordedRequest) -> tuple[int, str]:
            return 200, json.dumps({"handshake": "ok"})

        async with FakeCueWebhookServer(handle_silent) as silent_cue:
            daemon, adapter, _ = _make_cue_daemon(
                tmp_path,
                hub,
                silent_cue.url,
                ack_timeout_sec=0.15,
                idle_timeout_sec=5.0,
                state_poll_interval_sec=0.03,
            )
            t = app.state.engine.create_task(
                TaskCreate(title="Silent webhook", stage_executor="cue", max_retries=1)
            )
            # Attempt 1 -> ack_timeout -> re-queued
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            mid = app.state.db.get_task(t["id"])
            assert mid["status"] == "queued"
            assert mid["retry_count"] == 1
            assert mid["status"] != "in_review"

            # Attempt 2 -> ack_timeout -> failed + needs_human + Muse outbox
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            await adapter.close()

            final = app.state.db.get_task(t["id"])
            assert final["status"] == "failed"
            assert final["needs_human"] is True
            assert "ack_timeout" in (final["result_summary"] or "")
            assert adapter.journal.load() == {}
            assert len(silent_cue.requests) == 2
            assert silent_cue.requests[0].json_body["data"]["attempt"] == 1
            assert silent_cue.requests[1].json_body["data"]["attempt"] == 2
            assert silent_cue.requests[0].json_body["id"] != silent_cue.requests[1].json_body["id"]
            assert any(r["trigger_event"] == "failed" for r in app.state.db.list_outbox())

        # 3b: Cue calls report_progress once, then hangs -> idle_timeout reclaims
        async def handle_stall_after_progress(rec: RecordedRequest) -> tuple[int, str]:
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]

            async def report_once_then_hang():
                await asyncio.sleep(0.02)
                await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "report_progress",
                    {"task_id": tid, "message": "started then stalled", "attempt_id": attempt_id},
                )

            stall_cue.spawn(report_once_then_hang())
            return 202, json.dumps({"accepted": True})

        async with FakeCueWebhookServer(handle_stall_after_progress) as stall_cue:
            daemon2, adapter2, _ = _make_cue_daemon(
                tmp_path,
                hub,
                stall_cue.url,
                ack_timeout_sec=1.0,
                idle_timeout_sec=0.18,
                state_poll_interval_sec=0.03,
                inflight_path=tmp_path / "stall-inflight.json",
            )
            t2 = app.state.engine.create_task(
                TaskCreate(title="Stall after progress", stage_executor="cue", max_retries=0)
            )
            assert await daemon2.poll_once() is True
            await asyncio.gather(*list(daemon2._running.values()))
            await adapter2.close()

            final2 = app.state.db.get_task(t2["id"])
            assert final2["status"] == "failed"
            assert final2["needs_human"] is True
            assert "idle_timeout" in (final2["result_summary"] or "")
            assert adapter2.journal.load() == {}


async def test_e2e_scenario_4_worker_restart_while_waiting_no_retrigger(
    tmp_path, settings
):
    """Scenario 4: Worker shuts down and restarts while Cue is still running ->
    no finalize(1), journal recovers monitor without re-POSTing webhook, Cue finishes."""
    async with open_hub(settings) as (app, hub, client):
        dispatched = asyncio.Event()
        allow_submit = asyncio.Event()
        captured: dict[str, str] = {}

        async def handle_long_cue(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.json_body is not None
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]
            captured["task_id"] = tid
            captured["attempt_id"] = attempt_id
            dispatched.set()

            async def delayed_submit():
                await allow_submit.wait()
                r = await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {
                        "task_id": tid,
                        "summary": "completed across worker restart",
                        "attempt_id": attempt_id,
                    },
                )
                assert not r.get("isError")

            fake_cue.spawn(delayed_submit())
            return 202, json.dumps({"accepted": True})

        journal_file = tmp_path / "shared-cue-inflight.json"
        async with FakeCueWebhookServer(handle_long_cue) as fake_cue:
            task = app.state.engine.create_task(
                TaskCreate(title="Survive restart", stage_executor="cue")
            )

            # Worker instance 1 claims, dispatches, then gracefully shuts down
            daemon1, adapter1, _ = _make_cue_daemon(
                tmp_path,
                hub,
                fake_cue.url,
                ack_timeout_sec=10.0,
                inflight_path=journal_file,
                heartbeat_interval_sec=0.1,
                poll_interval_sec=0.05,
            )
            stop1 = asyncio.Event()
            runner1 = asyncio.create_task(daemon1.run_forever(stop1))
            await asyncio.wait_for(dispatched.wait(), timeout=2.0)
            await asyncio.sleep(0.05)

            stop1.set()
            await asyncio.wait_for(runner1, timeout=2.0)

            # Hub task MUST still be running (NOT finalized with exit_code=1!)
            mid = app.state.db.get_task(task["id"])
            assert mid["status"] == "running"
            assert mid["retry_count"] == 0
            assert mid["locked_by_worker_id"] == "cue-vm-01"
            assert task["id"] in adapter1.journal.load()

            # Worker instance 2 boots with the same worker_id and journal path
            daemon2, adapter2, _ = _make_cue_daemon(
                tmp_path,
                hub,
                fake_cue.url,
                ack_timeout_sec=10.0,
                inflight_path=journal_file,
                heartbeat_interval_sec=0.1,
                poll_interval_sec=0.05,
            )
            recovered = await daemon2.recover_inflight_tasks()
            assert recovered == [task["id"]]
            assert task["id"] in daemon2._running
            # Heartbeat renews lease while recovered monitor is running
            await daemon2.heartbeat_once()

            # Release Cue submission and wait for recovered monitor to settle
            allow_submit.set()
            await asyncio.gather(*list(daemon2._running.values()))
            await adapter2.close()

            # Webhook was ONLY called once across the entire restart!
            assert len(fake_cue.requests) == 1
            final = app.state.db.get_task(task["id"])
            assert final["status"] == "in_review"
            assert final["result_summary"] == "completed across worker restart"
            assert adapter2.journal.load() == {}


async def test_e2e_scenario_5_sigterm_while_waiting_does_not_kill_cue_task(
    tmp_path, settings
):
    """Scenario 5 (Issue ③): Real OS SIGTERM while Cue task is in-flight detaches
    cleanly without calling finalize(1), preserving running state and journal;
    sync codex tasks still finalize on shutdown (no regression)."""
    async with open_hub(settings) as (app, hub, _client):
        dispatched = asyncio.Event()

        async def handle_hold(rec: RecordedRequest) -> tuple[int, str]:
            dispatched.set()
            return 202, json.dumps({"accepted": True})

        journal_file = tmp_path / "sigterm-inflight.json"
        async with FakeCueWebhookServer(handle_hold) as fake_cue:
            task = app.state.engine.create_task(
                TaskCreate(title="SIGTERM safety", stage_executor="cue")
            )
            daemon, adapter, _ = _make_cue_daemon(
                tmp_path,
                hub,
                fake_cue.url,
                ack_timeout_sec=30.0,
                inflight_path=journal_file,
                heartbeat_interval_sec=0.2,
                poll_interval_sec=0.05,
            )
            stop_event = asyncio.Event()
            loop = asyncio.get_running_loop()
            loop.add_signal_handler(signal.SIGTERM, stop_event.set)
            try:
                runner = asyncio.create_task(daemon.run_forever(stop_event))
                await asyncio.wait_for(dispatched.wait(), timeout=2.0)
                await asyncio.sleep(0.05)
                # Deliver a real SIGTERM signal to this process
                os.kill(os.getpid(), signal.SIGTERM)
                await asyncio.wait_for(runner, timeout=2.0)
            finally:
                loop.remove_signal_handler(signal.SIGTERM)

            cur = app.state.db.get_task(task["id"])
            assert cur["status"] == "running"
            assert cur["retry_count"] == 0
            assert cur["locked_by_worker_id"] == "cue-vm-01"
            assert task["id"] in adapter.journal.load()
            events = app.state.db.list_events(task["id"], 20)
            assert not any(ev["event_type"] == "finalized" for ev in events)

        # Contrast: sync codex task on graceful shutdown STILL finalizes (exit_code=1, no regression)
        codex_started = asyncio.Event()

        class BlockingCodex:
            name = "codex"

            async def run(self, task, handle, prompt, *, is_resume, session_ref, on_progress=None):
                codex_started.set()
                await asyncio.sleep(30)

            async def close(self):
                pass

        sync_cfg = WorkerConfig(
            worker_id="codex-sync",
            hub_url="http://hub.test",
            worker_token=settings.worker_token,
            agent_mcp_token=settings.agent_mcp_token,
            capabilities=["codex"],
            poll_interval_sec=0.05,
            heartbeat_interval_sec=0.2,
            worktree_root=str(tmp_path / "wt2"),
            scratch_root=str(tmp_path / "sc2"),
        )
        sync_daemon = WorkerDaemon(
            sync_cfg,
            hub,
            WorktreeManager({}, sync_cfg.worktree_root, sync_cfg.scratch_root),
            {"codex": BlockingCodex()},
        )
        t_sync = app.state.engine.create_task(
            TaskCreate(title="Sync codex shutdown", max_retries=0)
        )
        stop_sync = asyncio.Event()
        sync_runner = asyncio.create_task(sync_daemon.run_forever(stop_sync))
        await asyncio.wait_for(codex_started.wait(), timeout=2.0)
        stop_sync.set()
        await asyncio.wait_for(sync_runner, timeout=2.0)
        sync_after = app.state.db.get_task(t_sync["id"])
        assert sync_after["status"] == "failed"
        assert "worker shutting down" in (sync_after["result_summary"] or "")


async def test_e2e_scenario_6_mcp_advance_vs_heartbeat_race(
    tmp_path, settings, caplog
):
    """Scenario 6: Cue advances task via MCP right as heartbeat fires (even with
    very slow state_poll_interval_sec) -> heartbeat settled_task_ids wakes monitor
    immediately with zero abort warnings and zero summary overwrite."""
    caplog.set_level(logging.INFO)
    async with open_hub(settings) as (app, hub, client):
        dispatched = asyncio.Event()
        cue_submitted = asyncio.Event()

        async def handle_fast_submit(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.json_body is not None
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]
            dispatched.set()

            async def submit_shortly():
                await asyncio.sleep(0.04)
                r = await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {
                        "task_id": tid,
                        "summary": "raced cleanly with heartbeat",
                        "attempt_id": attempt_id,
                    },
                )
                assert not r.get("isError")
                cue_submitted.set()

            fake_cue.spawn(submit_shortly())
            return 202, json.dumps({"accepted": True})

        async with FakeCueWebhookServer(handle_fast_submit) as fake_cue:
            # Set state_poll_interval_sec=60.0 so ONLY heartbeat settled_task_ids
            # can wake the monitor promptly!
            daemon, adapter, _ = _make_cue_daemon(
                tmp_path,
                hub,
                fake_cue.url,
                ack_timeout_sec=60.0,
                state_poll_interval_sec=60.0,
                heartbeat_interval_sec=0.05,
            )
            task = app.state.engine.create_task(
                TaskCreate(title="MCP heartbeat race", stage_executor="cue")
            )
            assert await daemon.poll_once() is True
            await asyncio.wait_for(dispatched.wait(), timeout=2.0)
            await asyncio.wait_for(cue_submitted.wait(), timeout=2.0)

            # Fire heartbeat right after MCP submission; monitor must wake immediately!
            await daemon.heartbeat_once()
            await asyncio.wait_for(
                asyncio.gather(*list(daemon._running.values())), timeout=1.5
            )
            await adapter.close()

            final = app.state.db.get_task(task["id"])
            assert final["status"] == "in_review"
            assert final["result_summary"] == "raced cleanly with heartbeat"
            assert adapter.journal.load() == {}
            assert not any("aborting task" in r.message for r in caplog.records)

        # Multi-stage dev_review race: Cue submits dev -> reviewer claims review
        # BEFORE Cue worker's heartbeat -> Cue worker still settles cleanly and
        # does NOT disturb the running review stage!
        dispatched2 = asyncio.Event()
        dev_submitted = asyncio.Event()

        async def handle_dev_submit(rec: RecordedRequest) -> tuple[int, str]:
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]
            dispatched2.set()

            async def submit_dev():
                await asyncio.sleep(0.03)
                r = await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {"task_id": tid, "summary": "cue dev ready", "attempt_id": attempt_id},
                )
                assert not r.get("isError")
                dev_submitted.set()

            fake_cue2.spawn(submit_dev())
            return 202, "{}"

        async with FakeCueWebhookServer(handle_dev_submit) as fake_cue2:
            daemon2, adapter2, _ = _make_cue_daemon(
                tmp_path,
                hub,
                fake_cue2.url,
                ack_timeout_sec=60.0,
                state_poll_interval_sec=60.0,
                inflight_path=tmp_path / "race2-inflight.json",
            )
            t_dev = app.state.engine.create_task(
                TaskCreate(
                    title="Cue dev + agy review race",
                    workflow_type=WorkflowType.DEV_REVIEW,
                    stage_executor="cue",
                )
            )
            assert await daemon2.poll_once() is True
            await asyncio.wait_for(dispatched2.wait(), timeout=2.0)
            await asyncio.wait_for(dev_submitted.wait(), timeout=2.0)

            # Reviewer immediately claims review BEFORE Cue worker heartbeats!
            rev_claimed = app.state.engine.claim("mac-reviewer", ["antigravity"])
            assert rev_claimed is not None
            assert rev_claimed["id"] == t_dev["id"]
            assert rev_claimed["current_stage"] == "review"

            await daemon2.heartbeat_once()
            await asyncio.wait_for(
                asyncio.gather(*list(daemon2._running.values())), timeout=1.5
            )
            await adapter2.close()

            still_review = app.state.db.get_task(t_dev["id"])
            assert still_review["status"] == "running"
            assert still_review["current_stage"] == "review"
            assert still_review["locked_by_worker_id"] == "mac-reviewer"
            assert adapter2.journal.load() == {}
            assert not any("aborting task" in r.message for r in caplog.records)


# =============================================================================
# 4. Clarification, Remote Cancel, and Secret Redaction Tests
# =============================================================================


async def test_cue_clarification_remote_cancel_and_token_redaction(
    tmp_path, settings, caplog
):
    """Covers blocked->answer->retrigger, remote cancel via heartbeat abort,
    and ensures cue_webhook_token is never leaked on 401/error paths."""
    caplog.set_level(logging.DEBUG)
    async with open_hub(settings) as (app, hub, client):
        # A: Clarification -> blocked -> answer -> re-triggered with new claim_id
        call_count = 0

        async def handle_clarify(rec: RecordedRequest) -> tuple[int, str]:
            nonlocal call_count
            call_count += 1
            tid = rec.json_body["data"]["task_id"]
            attempt_id = rec.json_body["data"]["attempt_id"]
            n = call_count

            async def act():
                await asyncio.sleep(0.03)
                if n == 1:
                    await _mcp_call(
                        client,
                        settings.agent_mcp_token,
                        "request_clarification",
                        {"task_id": tid, "question": "which region?", "attempt_id": attempt_id},
                    )
                else:
                    await _mcp_call(
                        client,
                        settings.agent_mcp_token,
                        "submit_stage_result",
                        {"task_id": tid, "summary": "resolved with answer", "attempt_id": attempt_id},
                    )

            clarify_cue.spawn(act())
            return 202, "{}"

        async with FakeCueWebhookServer(handle_clarify) as clarify_cue:
            daemon, adapter, _ = _make_cue_daemon(tmp_path, hub, clarify_cue.url)
            t = app.state.engine.create_task(
                TaskCreate(title="Clarify flow", stage_executor="cue")
            )
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            assert app.state.db.get_task(t["id"])["status"] == "blocked"
            assert adapter.journal.load() == {}

            app.state.engine.answer_clarification(t["id"], "us-west")
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            await adapter.close()

            assert app.state.db.get_task(t["id"])["status"] == "in_review"
            assert app.state.db.get_task(t["id"])["result_summary"] == "resolved with answer"
            assert len(clarify_cue.requests) == 2
            assert (
                clarify_cue.requests[0].json_body["id"]
                != clarify_cue.requests[1].json_body["id"]
            )

        # B: Remote cancel via heartbeat abort_task_ids + late MCP blocked
        dispatched_c = asyncio.Event()

        async def handle_cancel_wait(rec: RecordedRequest) -> tuple[int, str]:
            dispatched_c.set()
            return 202, "{}"

        async with FakeCueWebhookServer(handle_cancel_wait) as cancel_cue:
            daemon_c, adapter_c, _ = _make_cue_daemon(
                tmp_path,
                hub,
                cancel_cue.url,
                state_poll_interval_sec=60.0,
                inflight_path=tmp_path / "cancel-inflight.json",
            )
            tc = app.state.engine.create_task(
                TaskCreate(title="Cancel cue", stage_executor="cue")
            )
            assert await daemon_c.poll_once() is True
            await asyncio.wait_for(dispatched_c.wait(), timeout=2.0)

            app.state.engine.cancel_task(tc["id"], "no longer needed")
            await daemon_c.heartbeat_once()
            await asyncio.gather(*list(daemon_c._running.values()), return_exceptions=True)
            await adapter_c.close()

            assert app.state.db.get_task(tc["id"])["status"] == "cancelled"
            assert adapter_c.journal.load() == {}
            # Late MCP report_progress ignored; submit rejected
            late_p = await _mcp_call(
                client,
                settings.agent_mcp_token,
                "report_progress",
                {"task_id": tc["id"], "message": "late cue msg"},
            )
            assert late_p["content"][0]["text"] == "ignored"
            late_sub = await _mcp_call(
                client,
                settings.agent_mcp_token,
                "submit_stage_result",
                {"task_id": tc["id"], "summary": "too late"},
            )
            assert late_sub.get("isError") is True

        # C: 401 response echoing the secret token -> redacted everywhere (no retry!)
        async def handle_leaky_401(rec: RecordedRequest) -> tuple[int, str]:
            return 401, json.dumps({"error": f"bad Authorization: Bearer {FAKE_HOOK_TOKEN}"})

        async with FakeCueWebhookServer(handle_leaky_401) as leaky_cue:
            daemon_e, adapter_e, _ = _make_cue_daemon(
                tmp_path,
                hub,
                leaky_cue.url,
                dispatch_max_retries=2,
                inflight_path=tmp_path / "autherr-inflight.json",
            )
            te = app.state.engine.create_task(
                TaskCreate(title="Auth error redaction", stage_executor="cue", max_retries=0)
            )
            assert await daemon_e.poll_once() is True
            await asyncio.gather(*list(daemon_e._running.values()))
            await adapter_e.close()

            # 401 must NOT retry
            assert len(leaky_cue.requests) == 1
            failed = app.state.db.get_task(te["id"])
            assert failed["status"] == "failed"
            assert FAKE_HOOK_TOKEN not in (failed["result_summary"] or "")
            assert "[REDACTED]" in (failed["result_summary"] or "")
            for ev in app.state.db.list_events(te["id"], 20):
                assert FAKE_HOOK_TOKEN not in (ev["content"] or "")
                assert FAKE_HOOK_TOKEN not in json.dumps(ev["payload"])
            for row in app.state.db.list_outbox():
                assert FAKE_HOOK_TOKEN not in row["body"]
                assert FAKE_HOOK_TOKEN not in row["subject"]
            for rec in caplog.records:
                assert FAKE_HOOK_TOKEN not in rec.getMessage()


# =============================================================================
# 5. Optional cue_webhook_token Config & Dispatch Tests (T-150)
# =============================================================================


def test_cue_webhook_token_optional_config_and_blank_normalization(tmp_path, monkeypatch):
    """cue_webhook_token is optional: omitted, empty, or whitespace-only values
    normalize to None; unset ${ENV_VAR} references still fail fast on load."""
    monkeypatch.setenv("TEST_WORKER_TOK", "wt-val")
    monkeypatch.delenv("CUE_WEBHOOK_TOKEN", raising=False)

    # 1. Omitted cue_webhook_token in TOML loads and builds CueWebhookAdapter cleanly.
    omitted_toml = tmp_path / "cue-no-token.toml"
    omitted_toml.write_text(
        """
worker_id = "cue-vm-no-tok"
hub_url = "https://hub.example.test/"
worker_token = "${TEST_WORKER_TOK}"
capabilities = ["cue"]
cue_webhook_url = "http://127.0.0.1:8787/hooks/agenttodo"
""",
        encoding="utf-8",
    )
    cfg_omitted = load_worker_config(omitted_toml)
    assert cfg_omitted.cue_webhook_token is None
    adapters = build_adapters(cfg_omitted)
    assert isinstance(adapters["cue"], CueWebhookAdapter)
    assert adapters["cue"]._webhook_token is None

    # 2. Empty and whitespace-only strings normalize to None in both WorkerConfig and adapter.
    for blank in ("", "   ", "\t\n "):
        cfg_blank = WorkerConfig(
            worker_id="cue-vm-blank",
            hub_url="http://hub.test",
            worker_token="wt",
            capabilities=["cue"],
            cue_webhook_url="http://127.0.0.1:8787/hooks/agenttodo",
            cue_webhook_token=blank,
        )
        assert cfg_blank.cue_webhook_token is None
        direct_adapter = CueWebhookAdapter(
            hub=HubClient("http://hub.test", "wt"),
            worker_id="cue-vm-blank",
            webhook_url="http://127.0.0.1:8787/hooks/agenttodo",
            webhook_token=blank,
        )
        assert direct_adapter._webhook_token is None

    # 3. Empty env var with ${CUE_WEBHOOK_TOKEN} expands to "" -> normalized to None.
    monkeypatch.setenv("TEST_EMPTY_HOOK_TOK", "   ")
    empty_env_toml = tmp_path / "cue-empty-env.toml"
    empty_env_toml.write_text(
        """
worker_id = "cue-vm-empty-env"
hub_url = "https://hub.example.test/"
worker_token = "${TEST_WORKER_TOK}"
capabilities = ["cue"]
cue_webhook_url = "http://127.0.0.1:8787/hooks/agenttodo"
cue_webhook_token = "${TEST_EMPTY_HOOK_TOK}"
""",
        encoding="utf-8",
    )
    assert load_worker_config(empty_env_toml).cue_webhook_token is None

    # 4. Non-empty token trims surrounding whitespace.
    cfg_trimmed = WorkerConfig(
        worker_id="cue-vm-trim",
        hub_url="http://hub.test",
        worker_token="wt",
        capabilities=["cue"],
        cue_webhook_url="http://127.0.0.1:8787/hooks/agenttodo",
        cue_webhook_token="  tok-trimmed  ",
    )
    assert cfg_trimmed.cue_webhook_token == "tok-trimmed"

    # 5. Unset ${ENV_VAR} referenced in TOML fails fast during config load.
    unset_toml = tmp_path / "cue-unset-env.toml"
    unset_toml.write_text(
        """
worker_id = "cue-vm-unset"
hub_url = "https://hub.example.test/"
worker_token = "${TEST_WORKER_TOK}"
capabilities = ["cue"]
cue_webhook_url = "http://127.0.0.1:8787/hooks/agenttodo"
cue_webhook_token = "${CUE_WEBHOOK_TOKEN}"
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="CUE_WEBHOOK_TOKEN"):
        load_worker_config(unset_toml)


@pytest.mark.parametrize("token_value", [None, "", "   "])
async def test_cue_webhook_dispatch_without_token_omits_authorization_header(
    tmp_path, settings, token_value
):
    """When cue_webhook_token is omitted/empty/whitespace, worker dispatches
    without any Authorization header while keeping CloudEvents fields,
    X-Idempotency-Key retry dedup, and MCP settlement intact."""
    async with open_hub(settings) as (app, hub, client):
        seen_ids: list[str] = []

        async def handle_no_auth(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.method == "POST"
            assert "authorization" not in rec.headers
            assert rec.headers.get("content-type") == "application/json"
            assert rec.json_body is not None
            ce = rec.json_body
            assert ce["specversion"] == "1.0"
            assert ce["source"] == "agenttodo"
            assert ce["type"] == "task.claimed"
            assert rec.headers.get("x-idempotency-key") == ce["id"]
            seen_ids.append(ce["id"])

            if len(seen_ids) == 1:
                return 503, json.dumps({"error": "retry once"})

            tid = ce["data"]["task_id"]
            attempt_id = ce["data"]["attempt_id"]

            async def complete_via_mcp():
                await asyncio.sleep(0.03)
                ctx = await _mcp_call(
                    client, settings.agent_mcp_token, "get_my_task", {"task_id": tid}
                )
                assert not ctx.get("isError")
                sub = await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {
                        "task_id": tid,
                        "summary": "dispatched without auth token",
                        "attempt_id": attempt_id,
                    },
                )
                assert not sub.get("isError")

            fake_cue.spawn(complete_via_mcp())
            return 202, json.dumps({"accepted": True})

        async with FakeCueWebhookServer(handle_no_auth) as fake_cue:
            daemon, adapter, cfg = _make_cue_daemon(
                tmp_path,
                hub,
                fake_cue.url,
                webhook_token=token_value,
                inflight_path=tmp_path / f"no-tok-{repr(token_value)}.json",
            )
            assert cfg.cue_webhook_token is None
            assert adapter._webhook_token is None

            task = app.state.engine.create_task(
                TaskCreate(
                    title="Cue dispatch without token",
                    description="Verify no Authorization header",
                    stage_executor="cue",
                )
            )
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            await adapter.close()

            assert len(fake_cue.requests) == 2
            assert seen_ids[0] == seen_ids[1]
            assert all("authorization" not in r.headers for r in fake_cue.requests)
            final = app.state.db.get_task(task["id"])
            assert final["status"] == "in_review"
            assert final["result_summary"] == "dispatched without auth token"
            assert adapter.journal.load() == {}


async def test_cue_webhook_dispatch_with_token_sends_bearer_header(
    tmp_path, settings, monkeypatch, caplog
):
    """When cue_webhook_token is configured via TOML/env, worker sends
    Authorization: Bearer <token> and completes normal dispatch/settlement."""
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("TEST_WT_AUTH", settings.worker_token)
    monkeypatch.setenv("TEST_CUE_HOOK_AUTH", FAKE_HOOK_TOKEN)

    async with open_hub(settings) as (app, hub, client):
        async def handle_with_auth(rec: RecordedRequest) -> tuple[int, str]:
            assert rec.method == "POST"
            assert rec.headers.get("authorization") == f"Bearer {FAKE_HOOK_TOKEN}"
            assert rec.headers.get("content-type") == "application/json"
            assert rec.json_body is not None
            assert FAKE_HOOK_TOKEN.encode() not in rec.raw_body
            ce = rec.json_body
            assert ce["specversion"] == "1.0"
            assert ce["source"] == "agenttodo"
            assert ce["type"] == "task.claimed"
            assert rec.headers.get("x-idempotency-key") == ce["id"]

            tid = ce["data"]["task_id"]
            attempt_id = ce["data"]["attempt_id"]

            async def complete_via_mcp():
                await asyncio.sleep(0.03)
                sub = await _mcp_call(
                    client,
                    settings.agent_mcp_token,
                    "submit_stage_result",
                    {
                        "task_id": tid,
                        "summary": "dispatched with bearer token",
                        "attempt_id": attempt_id,
                    },
                )
                assert not sub.get("isError")

            fake_cue.spawn(complete_via_mcp())
            return 202, json.dumps({"accepted": True})

        async with FakeCueWebhookServer(handle_with_auth) as fake_cue:
            toml_file = tmp_path / "cue-with-token.toml"
            toml_file.write_text(
                f"""
worker_id = "cue-vm-auth"
hub_url = "http://hub.test"
worker_token = "${{TEST_WT_AUTH}}"
capabilities = ["cue"]
worktree_root = "{tmp_path / 'worktrees'}"
scratch_root = "{tmp_path / 'scratch'}"
cue_webhook_url = "{fake_cue.url}"
cue_webhook_token = "${{TEST_CUE_HOOK_AUTH}}"
cue_ack_timeout_sec = 300.0
cue_idle_timeout_sec = 5.0
cue_state_poll_interval_sec = 0.05
cue_inflight_state_path = "{tmp_path / 'auth-inflight.json'}"
""",
                encoding="utf-8",
            )
            cfg = load_worker_config(toml_file)
            assert cfg.cue_webhook_token == FAKE_HOOK_TOKEN
            adapters = build_adapters(cfg, hub=hub)
            wt = WorktreeManager({}, cfg.worktree_root, cfg.scratch_root)
            daemon = WorkerDaemon(cfg, hub, wt, adapters)

            task = app.state.engine.create_task(
                TaskCreate(
                    title="Cue dispatch with token",
                    description="Verify Bearer Authorization header",
                    stage_executor="cue",
                )
            )
            assert await daemon.poll_once() is True
            await asyncio.gather(*list(daemon._running.values()))
            await adapters["cue"].close()

            assert len(fake_cue.requests) == 1
            assert fake_cue.requests[0].headers.get("authorization") == f"Bearer {FAKE_HOOK_TOKEN}"
            final = app.state.db.get_task(task["id"])
            assert final["status"] == "in_review"
            assert final["result_summary"] == "dispatched with bearer token"
            assert not any(FAKE_HOOK_TOKEN in r.getMessage() for r in caplog.records)
