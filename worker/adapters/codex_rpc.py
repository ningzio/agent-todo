"""One Codex app-server stdio connection per attempt, with one outstanding RPC."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
from collections import Counter
from contextlib import suppress
from typing import Any

from ..progress import one_line
from .base import ProgressCallback
from .codex import _extract_progress

SUPPORTED_VERSION = "0.174.0"
log = logging.getLogger(__name__)
Json = dict[str, Any]


class ProtocolError(Exception):
    """Only include safe, locally constructed diagnostics in worker results."""


def denial(method: str) -> Json:
    # In-policy actions run in Codex itself. Even on-request uses the configured
    # automatic reviewer. The worker has no authority to grant extra access.
    if method in {"item/commandExecution/requestApproval", "item/fileChange/requestApproval"}:
        return {"result": {"decision": "decline"}}
    if method in {"applyPatchApproval", "execCommandApproval"}:
        return {"result": {"decision": "abort"}}
    if method == "item/permissions/requestApproval":
        return {"result": {"permissions": {}}}
    if method == "mcpServer/elicitation/request":
        return {"result": {"action": "decline"}}
    if method == "item/tool/requestUserInput":
        return {"result": {"answers": {}}}
    return {"error": {"code": -32601, "message": "Unsupported server request"}}


def failure(error: Json) -> str:
    # Provider errors can echo headers or user input. Preserve retry signals only.
    message = str(error.get("message", ""))
    for signal_name in ("session_turn_limit_exceeded", "403", "429", "401"):
        if signal_name in message:
            return f"codex app-server error ({signal_name})"
    return "codex app-server turn failed"


class Turn:
    def __init__(self, progress: ProgressCallback | None):
        self.progress = progress
        self.thread_id = ""
        self.turn_id = ""
        self.text = ""
        self.message_id = ""
        self.error = ""
        self.status = ""
        self.completed_ids: set[str] = set()
        self.usage: Json = {}
        self.counts: Counter[str] = Counter()

    def emit(self, message: str, kind: str) -> None:
        if self.progress:
            self.progress(message, kind)

    def notify(self, method: str, params: Json) -> None:
        if not self.thread_id or params.get("threadId") != self.thread_id:
            return
        if not self.turn_id:
            return
        if method == "turn/completed":
            turn = params["turn"]
            if turn["id"] != self.turn_id:
                return
            for item in turn.get("items", []):
                if item["id"] not in self.completed_ids:
                    self.notify("item/completed", {"item": item, "turnId": self.turn_id,
                                                   "threadId": self.thread_id})
            self.status = turn["status"]
            if self.status not in {"completed", "failed", "interrupted"}:
                raise ProtocolError("invalid turn completion")
            if self.status == "failed" or turn.get("error"):
                self.error = failure(turn.get("error") or {}) if turn.get("error") else (
                    self.error or "codex app-server turn failed"
                )
            self.emit(f"codex turn {self.status}", "lifecycle")
            return
        if params.get("turnId") != self.turn_id:
            return
        if method == "error":
            message = failure(params["error"])
            if not params.get("willRetry"):
                self.error = message
            self.emit(message, "error")
        elif method == "thread/tokenUsage/updated":
            usage = params["tokenUsage"]
            self.usage = {
                scope: {key: val for key, val in usage[scope].items()
                        if key in {"totalTokens", "inputTokens", "cachedInputTokens",
                                   "cacheWriteInputTokens", "outputTokens", "reasoningOutputTokens"}
                        and type(val) is int}
                for scope in ("total", "last")
            }
            self.emit(f"codex thread tokens {self.usage['total']['totalTokens']}", "lifecycle")
        elif method == "item/agentMessage/delta":
            if self.message_id != params["itemId"]:
                self.message_id = params["itemId"]
                self.text = ""
            self.text += params["delta"]
            self.emit(one_line(self.text[-180:]), "message")
        elif method in {"item/started", "item/completed"}:
            item = params["item"]
            kind = item["type"]
            if method == "item/completed":
                self.completed_ids.add(item["id"])
                self.counts[kind] += 1
                if kind == "agentMessage":
                    self.message_id = item["id"]
                    self.text = item["text"]
                if kind in {"commandExecution", "fileChange"}:
                    log.info("codex thread=%s turn=%s item=%s status=%s exit=%s",
                             self.thread_id, self.turn_id, kind, item.get("status"), item.get("exitCode"))
                    if item.get("status") in {"failed", "declined"}:
                        self.counts[kind + "Failed"] += 1
                        self.emit(f"{kind} {item['status']}", "error")
                        return
            mapped = {"commandExecution": "command_execution", "fileChange": "file_change",
                      "agentMessage": "agent_message", "mcpToolCall": "mcp_tool_call",
                      "webSearch": "web_search"}.get(kind, kind)
            progress = _extract_progress({
                "type": method.replace("/", "."),
                "item": {**item, "type": mapped, "exit_code": item.get("exitCode")},
            })
            if progress:
                self.emit(*progress)


class Connection:
    def __init__(self, proc: asyncio.subprocess.Process, turn: Turn):
        self.proc = proc
        self.turn = turn
        self.seq = 0
        self.starting = False
        self.early: list[tuple[str, Json]] = []

    async def send(self, msg: Json) -> None:
        assert self.proc.stdin
        self.proc.stdin.write(json.dumps(msg).encode() + b"\n")
        await self.proc.stdin.drain()

    async def receive(self) -> Json | None:
        assert self.proc.stdout
        line = await self.proc.stdout.readline()
        if not line:
            raise ProtocolError("codex app-server closed stdio")
        msg = json.loads(line)
        if not isinstance(msg, dict):
            raise ProtocolError("invalid app-server frame")
        if "method" not in msg:
            return msg
        method = msg["method"]
        if "id" in msg:
            reply = denial(method)
            self.turn.counts["denied"] += 1
            log.warning("codex thread=%s denied server request %r", self.turn.thread_id, method[:100])
            self.turn.emit(f"denied server request {one_line(method, 100)}", "error")
            await self.send({"id": msg["id"], **reply})
            if "error" in reply:
                raise ProtocolError("unsupported app-server request denied")
        else:
            params = msg.get("params") or {}
            if self.starting and params.get("threadId") == self.turn.thread_id:
                if len(self.early) >= 256:
                    raise ProtocolError("too many notifications before turn id")
                self.early.append((method, params))
            else:
                self.turn.notify(method, params)
        return None

    async def request(self, method: str, params: Json, timeout: float = 30) -> Json:
        self.seq += 1
        async with asyncio.timeout(timeout):
            await self.send({"id": self.seq, "method": method, "params": params})
            while True:
                msg = await self.receive()
                if msg is None:
                    continue
                if type(msg.get("id")) is not int or msg["id"] != self.seq:
                    raise ProtocolError("unexpected app-server response id")
                if "error" in msg:
                    raise ProtocolError(f"{method} rejected: {failure(msg['error'])}")
                if not isinstance(msg.get("result"), dict):
                    raise ProtocolError(f"invalid {method} response")
                return msg["result"]

    async def run(self, params: Json, prompt: str) -> None:
        init = await self.request("initialize", {"clientInfo": {"name": "agenttodo-worker", "version": "0.1.0"}})
        user_agent = init.get("userAgent", "")
        if user_agent.partition(" ")[0] != f"agenttodo-worker/{SUPPORTED_VERSION}":
            raise ProtocolError("unsupported codex app-server version")
        await self.send({"method": "initialized"})
        method = "thread/resume" if "threadId" in params else "thread/start"
        reply = await self.request(method, params)
        check_policy(params, reply)
        self.turn.thread_id = reply["thread"]["id"]
        if (not isinstance(self.turn.thread_id, str) or not self.turn.thread_id
                or self.turn.thread_id != params.get("threadId", self.turn.thread_id)):
            raise ProtocolError("unexpected thread id")
        self.turn.emit(f"codex session started ({self.turn.thread_id})", "lifecycle")
        self.starting = True
        result = await self.request("turn/start", {
            "threadId": self.turn.thread_id, "input": [{"type": "text", "text": prompt}],
        })
        self.turn.turn_id = result["turn"]["id"]
        if not isinstance(self.turn.turn_id, str) or not self.turn.turn_id:
            raise ProtocolError("missing turn id")
        self.starting = False
        for event, data in self.early:
            self.turn.notify(event, data)
        self.early.clear()
        while not self.turn.status:
            if await self.receive() is not None:
                raise ProtocolError("unexpected response during turn")

    async def close(self) -> None:
        try:
            if self.turn.turn_id and not self.turn.status and self.proc.returncode is None:
                with suppress(Exception):
                    await self.request("turn/interrupt", {
                        "threadId": self.turn.thread_id, "turnId": self.turn.turn_id,
                    }, timeout=2)
        finally:
            await reap(self.proc)


async def reap(proc: asyncio.subprocess.Process) -> None:
    """Own a separate Unix process group, including CLI wrappers and their children."""
    if proc.stdin:
        proc.stdin.close()

    async def drain() -> None:
        if proc.stdout:
            while await proc.stdout.read(65536):
                pass
        await proc.wait()

    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGTERM)
    # Drain pipes even on an oversized/invalid frame so wait cannot deadlock.
    try:
        async with asyncio.timeout(2):
            await drain()
    except TimeoutError:
        pass
    finally:
        with suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        # An escaped descendant can keep stdout open after the leader exits.
        with suppress(TimeoutError):
            async with asyncio.timeout(2):
                await drain()


def check_policy(params: Json, reply: Json) -> None:
    for key in ("cwd", "model", "modelProvider", "approvalPolicy", "approvalsReviewer"):
        if reply[key] != params[key]:
            raise ProtocolError(f"app-server {key} mismatch")
    sandbox = reply["sandbox"]
    mode = {"workspace-write": "workspaceWrite", "danger-full-access": "dangerFullAccess",
            "read-only": "readOnly"}[params["sandbox"]]
    if sandbox["type"] != mode or sandbox.get("networkAccess", False) is not False:
        raise ProtocolError("app-server sandbox mismatch")
    if mode == "workspaceWrite":
        expected = params["config"]["sandbox_workspace_write"]
        allowed = {params["cwd"], *expected["writable_roots"]}
        if not set(reply.get("runtimeWorkspaceRoots", [])).issubset(allowed):
            raise ProtocolError("app-server unexpected workspace roots")
        if (set(sandbox.get("writableRoots", [])) != set(expected["writable_roots"])
                or sandbox.get("excludeSlashTmp", False) != expected["exclude_slash_tmp"]
                or sandbox.get("excludeTmpdirEnvVar", False) != expected["exclude_tmpdir_env_var"]):
            raise ProtocolError("app-server writable roots mismatch")
