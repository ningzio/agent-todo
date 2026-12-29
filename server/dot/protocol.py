"""Dot MCP endpoint with task creation, MCP Events and readonly adviser tools.

The legacy initialize/events framing is self-contained in the Hub. OAuth
authentication lives in dot.oauth.
Assignment polling renews authorized subscriptions; task creation is limited to
explicitly authorized projects. Execution collaboration tools are fenced to the
authenticated node's attempt.
"""
from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError, field_validator, model_validator

from server.auth import tokens_equal
from server.db import iso, now_dt
from server.engine import EngineError
from server.task_queries import TaskQueries
from shared.models import Priority, StageCreateOverride, TaskCreate
from shared.workflows import pending_human_gate, next_task_stage
from shared.version import get_runtime_version

from .store import EVENTS
from .oauth_store import CREATE_TASK_SCOPE, DotOAuthStore, issuer
from .webhook import DotWebhookClient, WebhookError, decode_signing_secret, validate_callback_url


class Arguments(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class TaskArgs(Arguments):
    task_id: str = Field(min_length=1)


class DetailArgs(TaskArgs):
    result_offset: int = Field(default=0, ge=0)
    result_length: int = Field(default=12000, ge=1, le=20000)
    events_limit: int = Field(default=10, ge=0, le=50)
    events_before_id: int | None = Field(default=None, ge=1)


class EventArgs(TaskArgs):
    event_id: int = Field(ge=1)
    offset: int = Field(default=0, ge=0)
    length: int = Field(default=12000, ge=1, le=20000)


class AttachmentArgs(TaskArgs):
    attachment_id: str = Field(min_length=1)
    offset: int = Field(default=0, ge=0)
    length: int = Field(default=65536, ge=1, le=1024 * 1024)


class SearchArgs(Arguments):
    keyword: str | None = None
    status: Literal["draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled"] | None = None
    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0)


class CreateTaskArgs(Arguments):
    model_config = ConfigDict(extra="forbid", strict=True, json_schema_extra={
        "anyOf": [{"required": ["repo"]}, {"required": ["project_key"]}],
    })
    title: str = Field(min_length=1, max_length=500)
    description: str = Field(min_length=1, max_length=50000)
    repo: str | None = Field(default=None, min_length=1)
    project_key: str | None = Field(default=None, min_length=1)
    workflow_type: str = "simple"
    priority: Literal["P1", "P2"] = "P2"
    executor: str | None = Field(default=None, min_length=1)
    stage_overrides: dict[str, StageCreateOverride] = Field(default_factory=dict)

    @field_validator("title", "description")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @model_validator(mode="after")
    def resolve_project(self):
        if not self.repo and not self.project_key:
            raise ValueError("repo or project_key is required")
        if self.repo and self.project_key and self.repo != self.project_key:
            raise ValueError("repo and project_key must match")
        return self

    @property
    def project(self) -> str:
        return self.project_key or self.repo or ""


class ReviewArgs(TaskArgs):
    review_entry_id: str = Field(min_length=1)
    result_offset: int = Field(default=0, ge=0)
    result_length: int = Field(default=12000, ge=1, le=20000)


class FetchArgs(TaskArgs):
    dispatch_id: str = Field(min_length=1)


class AttemptArgs(TaskArgs):
    attempt_id: str = Field(min_length=1)


class ProgressArgs(AttemptArgs):
    message: str = Field(min_length=1, max_length=2000)


class ClarifyArgs(AttemptArgs):
    question: str = Field(min_length=1)


class SubmitArgs(AttemptArgs):
    summary: str = Field(min_length=1)
    verdict: Literal["approved", "changes_requested", "blocked"] | None = None


class ProjectArgs(Arguments):
    project_key: str = Field(min_length=1)


class LocalMode(Arguments):
    mode: Literal["local"]


class WebhookMode(Arguments):
    mode: Literal["webhook"]
    url: str = Field(min_length=1, max_length=4096)
    secret: SecretStr = Field(repr=False)


class SubscribeArgs(Arguments):
    name: Literal["task.assigned", "task.resumed", "task.review_ready"]
    arguments: ProjectArgs
    delivery: Annotated[LocalMode | WebhookMode, Field(discriminator="mode")]
    ttlMs: int | None = Field(default=None, ge=60_000)
    cursor: str | None = None


class WebhookUnsubscribeMode(Arguments):
    mode: Literal["webhook"]
    url: str = Field(min_length=1, max_length=4096)


class UnsubscribeArgs(Arguments):
    id: str | None = Field(default=None, min_length=1)
    name: Literal["task.assigned", "task.resumed", "task.review_ready"] | None = None
    arguments: ProjectArgs | None = None
    delivery: Annotated[LocalMode | WebhookUnsubscribeMode, Field(discriminator="mode")] | None = None

    @model_validator(mode="after")
    def require_subscription_identity(self):
        if self.id:
            if self.name is not None or self.arguments is not None or self.delivery is not None:
                raise ValueError("provide either an id or a subscription identity")
        elif not self.name or self.arguments is None or not isinstance(self.delivery, WebhookUnsubscribeMode):
            raise ValueError("subscription name, arguments and webhook URL are required")
        return self


# R0 reads and the minimum W1 collaboration subset from T-243 §3.2.
# No task-graph, code, shell, or generic admin tools.
TOOLS = {
    "create_task": (CreateTaskArgs, False, "Create a task in an authorized Dot project; duplicate normalized requests replay the existing task."),
    "get_task_detail": (DetailArgs, True, "Read an explicitly authorized project's task; never claims it."),
    "get_task_event": (EventArgs, True, "Read task history content without internal event payloads."),
    "list_attachments": (TaskArgs, True, "List metadata for attachments on an explicitly authorized task."),
    "get_attachment": (AttachmentArgs, True, "Read an authorized task attachment as bounded base64 chunks; no paths or download links."),
    "search_tasks": (SearchArgs, True, "Search only explicitly authorized projects."),
    "get_review_context": (ReviewArgs, True, "Read a current final-review visit; stale visits are rejected."),
    "list_assigned_tasks": (Arguments, False, "Renew authorized assignment subscriptions and recover active dispatch IDs without claiming."),
    "fetch_assigned_task": (FetchArgs, False, "Claim an explicit dispatch, or replay its task context."),
    "report_progress": (ProgressArgs, False, "Report progress on your own current attempt."),
    "request_clarification": (ClarifyArgs, False, "Block your own attempt and notify Muse; stop afterward."),
    "submit_stage_result": (SubmitArgs, False, "Submit only your own report/verdict; no workspace artifacts."),
}


def _created_task_result(task: dict, *, idempotent_replay: bool) -> dict:
    return {
        "id": task["id"],
        "title": task["title"],
        "status": task["status"],
        "workflow_type": task["workflow_type"],
        "stage": task["current_stage"],
        "repo": task["repo"],
        "priority": task.get("priority"),
        "created_by": task.get("created_by"),
        "idempotent_replay": idempotent_replay,
    }


def event_definition(name: str) -> dict:
    fields = ("review_entry_id",) if name == "task.review_ready" else ("stage", "dispatch_id")
    keys = ("project_key", "task_id", *fields)
    return {"name": name, "description": "Dot wake-up event; use its references to fetch the authorized task.",
            "delivery": ["webhook"], "inputSchema": ProjectArgs.model_json_schema(),
            "payloadSchema": {"type": "object", "properties": {key: {"type": "string"} for key in keys},
                              "required": list(keys), "additionalProperties": False}}


def rpc_result(request_id, result: dict) -> JSONResponse:
    return JSONResponse({"jsonrpc": "2.0", "id": request_id, "result": result})


def rpc_error(request_id, code: int, message: str, data: dict | None = None, *,
              status_code: int = 200, headers: dict[str, str] | None = None) -> JSONResponse:
    error = {"code": code, "message": message}
    if data is not None:
        error["data"] = data
    return JSONResponse({"jsonrpc": "2.0", "id": request_id, "error": error},
                        status_code=status_code, headers=headers)


def create_dot_router(engine) -> APIRouter:
    router = APIRouter()
    settings, store = engine.settings, engine.dot
    oauth = DotOAuthStore(engine.db, settings)
    webhook = getattr(engine, "dot_webhook_client", None) or DotWebhookClient()

    def queries() -> TaskQueries:
        # Read grants at every call so revocation takes effect immediately.
        return TaskQueries(engine.db, allowed_repos=store.projects(settings.dot_principal_id))

    def call_tool(name: str, args: Arguments) -> dict:
        principal = settings.dot_principal_id
        values = args.model_dump()
        with engine.db.transaction():
            q = queries()
            if name == "create_task":
                project = args.project
                if project not in {"agent-todo", "rss-pipeline"}:
                    raise EngineError("Dot can create tasks only in agent-todo and rss-pipeline")
                if project not in store.projects(principal):
                    raise EngineError(f"Dot project '{project}' is not authorized; an administrator must grant it first")
                request_key = json.dumps(
                    {"project": project, "title": args.title.strip(), "description": args.description.strip(),
                     "workflow_type": args.workflow_type, "priority": args.priority,
                     "executor": args.executor,
                     "stage_overrides": {name: route.model_dump(exclude_unset=True)
                                         for name, route in sorted(args.stage_overrides.items())}},
                    ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                )
                request_hash = hashlib.sha256(request_key.encode("utf-8")).hexdigest()
                existing_id = store.requested_task(principal, project, request_hash)
                if existing_id is not None:
                    task = q.get_task_detail(existing_id)["task"]
                    return _created_task_result(task, idempotent_replay=True)
                task = engine.create_task(
                    TaskCreate(
                        title=args.title, description=args.description, repo=project,
                        workflow_type=args.workflow_type, priority=Priority(args.priority),
                        stage_executor=args.executor, stage_overrides=args.stage_overrides,
                    ),
                    actor="dot",
                )
                store.record_task_request(principal, project, request_hash, task["id"], task["created_at"])
                # Read back through the project-scoped query path before returning.
                stored = q.get_task_detail(task["id"])["task"]
                return _created_task_result(stored, idempotent_replay=False)
            if name == "get_task_detail":
                return q.get_task_detail(**values)
            if name == "get_task_event":
                return q.get_task_event(**values)
            if name == "list_attachments":
                q._get(args.task_id)
                return engine.list_attachments(args.task_id)
            if name == "get_attachment":
                # Apply the same live project grants as task detail before reading
                # bytes. The engine then enforces task_id + attachment_id binding.
                q._get(args.task_id)
                try:
                    return engine.get_attachment(
                        args.task_id, args.attachment_id, args.offset, args.length, allow_past_eof=True,
                    )
                except ValueError as exc:
                    raise EngineError(str(exc)) from exc
            if name == "search_tasks":
                return q.search_tasks(**values)
            if name == "get_review_context":
                task = q._get(args.task_id)
                if (task["status"] != "in_review" or task["review_entry_id"] != args.review_entry_id
                        or pending_human_gate(task) or next_task_stage(task) is not None):
                    raise EngineError("stale_review")
                return q.get_task_detail(args.task_id, args.result_offset, args.result_length)
            if name == "list_assigned_tasks":
                engine.prepare_dot_poll()
                tasks = store.rows("SELECT task_id,stage,node_id,dispatch_id,status FROM dot_dispatches "
                                   "WHERE principal_id=? AND worker_id=? AND status IN ('assigned','wake_accepted','claimed') "
                                   "ORDER BY assigned_at LIMIT 100", (principal, settings.dot_worker_id))
                return {"tasks": [t for t in tasks if (engine._get(t["task_id"])["repo"] or "_none") in store.projects(principal)]}
            if name == "fetch_assigned_task":
                return engine.claim_for_push_node(args.task_id, args.dispatch_id, principal)
            if name == "submit_stage_result":
                return engine.submit_dot_result(args.task_id, args.attempt_id, principal, args.summary, args.verdict)
            if name == "request_clarification":
                return engine.clarify_from_dot(args.task_id, args.attempt_id, principal, args.question)
            if name == "report_progress":
                engine.touch_activity_lease(args.task_id, args.attempt_id, principal)
                dispatch = store.dispatch(args.attempt_id)
                if dispatch and dispatch.get("node_id"):
                    ts = engine.report_requirement_graph_progress(
                        args.task_id, dispatch["node_id"], dispatch["attempt_id"],
                        dispatch["fence"], settings.dot_worker_id, args.message,
                        actor=f"dot:{principal}", allow_push_node=True,
                    )
                else:
                    ts = engine.report_progress(args.task_id, args.message, actor=f"dot:{principal}", attempt_id=args.attempt_id)
                return {"ok": True, "recorded_at": ts}
        raise EngineError("forbidden")

    @router.api_route("/mcp/dot", methods=["POST", "GET", "DELETE"], include_in_schema=False)
    @router.api_route("/mcp/dot/", methods=["POST", "GET", "DELETE"], include_in_schema=False)
    async def mcp(request: Request):
        if not settings.dot_enabled:
            return JSONResponse({"error": "not_found"}, status_code=404)
        auth = request.headers.get("authorization", "")
        supplied = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
        access_scope = oauth.access_scope(supplied) if supplied else None
        is_static_token = bool(supplied and tokens_equal(supplied, settings.dot_mcp_token))
        if not supplied or not (is_static_token or access_scope is not None):
            challenge = "Bearer"
            if settings.dot_oauth_enabled:
                challenge += f' resource_metadata="{issuer(settings)}/.well-known/oauth-protected-resource"'
            return JSONResponse({"error": "unauthorized"}, status_code=401, headers={"WWW-Authenticate": challenge})
        store.record_activity(settings.dot_worker_id, settings.dot_principal_id,
                              "MCP/Bearer" if is_static_token else "MCP/OAuth")
        if request.method != "POST":
            return Response(status_code=405, headers={"Allow": "POST"})
        try:
            message = await request.json()
        except (ValueError, UnicodeDecodeError):
            return rpc_error(None, -32700, "Parse error")
        if (not isinstance(message, dict) or message.get("jsonrpc") != "2.0"
                or not isinstance(message.get("method"), str)
                or not isinstance(message.get("params", {}), dict)
                or isinstance(message.get("id"), (list, dict, bool))):
            return rpc_error(None, -32600, "Invalid Request")
        rid, method, params = message.get("id"), message["method"], message.get("params", {})
        if "id" not in message:
            if method == "notifications/initialized":
                return Response(status_code=202)
            return rpc_error(None, -32600, "Request ID required")
        try:
            if method == "initialize":
                return rpc_result(rid, {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}, "events": {}},
                                        "serverInfo": {"name": "agent-todo-dot", "version": get_runtime_version().package_version},
                                        "instructions": "Readonly adviser. Event callbacks contain task references; use list_assigned_tasks and fetch_assigned_task to read an assignment."})
            if method == "ping":
                return rpc_result(rid, {})
            if method == "events/list":
                return rpc_result(rid, {"events": [event_definition(name) for name in EVENTS]})
            if method == "events/subscribe":
                args = SubscribeArgs.model_validate(params)
                project = args.arguments.project_key
                principal, worker_id = settings.dot_principal_id, settings.dot_worker_id
                if project not in store.projects(principal):
                    raise EngineError("not_found")
                delivery_mode = args.delivery.mode
                callback_url = None
                signing_secret = None
                if isinstance(args.delivery, WebhookMode):
                    callback_url = args.delivery.url
                    signing_secret = args.delivery.secret.get_secret_value()
                    validate_callback_url(callback_url)
                    try:
                        decode_signing_secret(signing_secret)
                    except WebhookError:
                        return rpc_error(rid, -32602, "Invalid params")
                subscription_id = store.subscription_id(
                    principal, project, args.name, delivery_mode
                )
                if callback_url and not store.callback_verified(principal, callback_url):
                    try:
                        await webhook.verify_callback(subscription_id, callback_url, signing_secret)
                    except WebhookError as exc:
                        return rpc_error(rid, -32015, "Callback endpoint verification failed",
                                         {"reason": exc.reason})
                    store.mark_callback_verified(principal, callback_url)
                requested_seconds = (args.ttlMs / 1000) if args.ttlMs is not None else settings.dot_subscription_seconds
                ttl_seconds = min(requested_seconds, settings.dot_subscription_seconds)
                expires = iso(now_dt() + timedelta(seconds=ttl_seconds))
                result = store.subscribe(principal, worker_id, project, args.name, expires,
                                         delivery_mode=delivery_mode, callback_url=callback_url,
                                         signing_secret=signing_secret)
                return rpc_result(rid, result)
            if method == "events/unsubscribe":
                args = UnsubscribeArgs.model_validate(params)
                if args.id:
                    removed = store.unsubscribe(settings.dot_principal_id, args.id)
                    result = {"id": args.id}
                else:
                    removed = store.unsubscribe_matching(
                        settings.dot_principal_id, args.name, args.arguments.project_key, args.delivery.url
                    )
                    result = {}
                if not removed:
                    raise EngineError("not_found")
                return rpc_result(rid, result)
            if method == "tools/list":
                return rpc_result(rid, {"tools": [{"name": name, "description": desc,
                    "inputSchema": model.model_json_schema(), "annotations": {
                        "readOnlyHint": read, "destructiveHint": False,
                        "idempotentHint": read or name in {"create_task", "list_assigned_tasks", "fetch_assigned_task", "submit_stage_result", "request_clarification"},
                        "openWorldHint": False,
                    }} for name, (model, read, desc) in TOOLS.items()]})
            if method == "tools/call":
                name = params.get("name")
                if not isinstance(name, str) or name not in TOOLS:
                    return rpc_error(rid, -32003, "forbidden")
                if (name == "create_task" and access_scope is not None
                        and CREATE_TASK_SCOPE not in access_scope.split()):
                    return rpc_error(rid, -32010,
                                     "OAuth scope dot.create_task is required; reconnect with dot.read dot.create_task",
                                     status_code=403,
                                     headers={"WWW-Authenticate":
                                              f'Bearer error="insufficient_scope", scope="{CREATE_TASK_SCOPE}"'})
                raw_arguments = params.get("arguments", {})
                if name == "create_task" and isinstance(raw_arguments, dict):
                    if raw_arguments.get("priority") == "P0":
                        raise EngineError("P0 is not available to Dot; choose P1 or P2")
                    if isinstance(raw_arguments.get("description"), str) and not raw_arguments["description"].strip():
                        raise EngineError("description must not be blank")
                args = TOOLS[name][0].model_validate(raw_arguments)
                result = call_tool(name, args)
                return rpc_result(rid, {"content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
                                        "structuredContent": result, "isError": False})
            return rpc_error(rid, -32601, "Method not found")
        except ValidationError:
            # Do not echo invalid argument values (which may include secrets).
            return rpc_error(rid, -32602, "Invalid params")
        except WebhookError as exc:
            return rpc_error(rid, -32015, "Callback endpoint verification failed",
                             {"reason": exc.reason})
        except EngineError as exc:
            message = str(exc)
            return rpc_error(rid, -32004 if message == "not_found" else -32010, message)

    return router
