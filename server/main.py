"""Hub REST, stateless Muse/agent MCP, and the optional local Dot skeleton."""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from shared.models import (
    Priority,
    StageRouteOverride,
    CleanupRequest,
    TaskCreate,
    TaskPRUpdate,
    TaskStatus,
    WorkerClaimRequest,
    WorkerGraphClaimRequest,
    WorkerGraphAttemptRequest,
    WorkerGraphResultRequest,
    WorkerFinalizeRequest,
    WorkerHeartbeatRequest,
    WorkerProgressRequest,
    WorkerCleanupBegin,
    WorkerCleanupFinish,
    WorkerCleanupPreserve,
    WorkerWorkspaceRegister,
    WorkerMergeClaimRequest,
    WorkerMergeResult,
    WorkerMergeLease,
)
from shared.version import VersionInfo, get_runtime_version, versions_differ
from shared.spaces import SPACES, is_space_id, space_for_repo, tasks_in_space

from .auth import (
    COOKIE_NAME,
    BearerTokenMiddleware,
    get_settings,
    require_admin_auth,
    require_worker_token,
    session_cookie_value,
    tokens_equal,
)
from .analytics import RANGES, build_stats
from .attachments import HTML_PREVIEW_PREFIX, byte_range, preview_csp, preview_media_type
from .config import Settings
from .cleanup import SYSTEM_EVENTS
from .db import Database
from .dot.dispatcher import DotEventDispatcher
from .dot.protocol import create_dot_router
from .dot.webhook import DotWebhookClient
from .dot.oauth import create_dot_oauth_router
from .engine import EngineError, TaskEngine, WorkerBusyError, summarize
from .event_bus import ConnectionLimit, EventBus, EventStreamResponse, event_page
from .mcp_agent import create_agent_mcp
from .mcp_muse import create_muse_mcp
from .release import ExternalReleaseRecord
from .notifier.dispatcher import NotificationDispatcher
from .notifier.factory import create_email_provider

log = logging.getLogger("agent_todo")
WEB_DIR = Path(__file__).parent / "web"


class DashboardStaticFiles(StaticFiles):
    async def get_response(self, path: str, scope) -> Response:
        response = await super().get_response(path, scope)
        # Revalidate HTML and assets on every visit, including through a CDN.
        # StaticFiles retains its ETag/Last-Modified and conditional 304 handling.
        response.headers["Cache-Control"] = "no-cache"
        return response


class LoginBody(BaseModel):
    token: str


class AnswerBody(BaseModel):
    answer: str


class FeedbackBody(BaseModel):
    feedback: str


class ReworkBody(FeedbackBody):
    node_id: str | None = None


class NoteBody(BaseModel):
    note: str = ""


class ReasonBody(BaseModel):
    reason: str = ""


class DotGrantBody(BaseModel):
    enabled: bool = True


class AutoAssignmentProjectBody(BaseModel):
    enabled: bool


class StageRetryBody(StageRouteOverride):
    pass


class MergeRetryBody(BaseModel):
    job_id: int = Field(gt=0)


class ApproveBody(BaseModel):
    workflow_type: str | None = None
    required_capabilities: list[str] | None = None
    priority: Priority | None = None
    include_review: bool | None = None


async def _background_loop(app: FastAPI) -> None:
    s: Settings = app.state.settings
    while True:
        try:
            app.state.engine.reconcile_worker_liveness()
            app.state.engine.reclaim_expired_leases()
            app.state.engine.reclaim_expired_requirement_graph_leases()
            app.state.engine.detect_stalled_requirement_graph_attempts()
            app.state.engine.auto_assign_queued()
            await app.state.notifier.process_outbox_once()
            await app.state.dot_dispatcher.tick()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            log.exception("background loop iteration failed")
        await asyncio.sleep(s.background_interval_seconds)


async def _agent_registry_backfill_loop(app: FastAPI) -> None:
    """Backfill historical attempt attribution in bounded, restartable batches."""
    registry = app.state.db.agent_registry
    await asyncio.to_thread(registry.start_attempt_backfill)
    while True:
        try:
            await asyncio.to_thread(registry.backfill_legacy_attempt_ownership)
            if registry.attempt_backfill_complete():
                return
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("agent registry attempt backfill failed")
        await asyncio.sleep(0.1)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    hub_version = get_runtime_version()
    event_bus = EventBus()
    db = Database(settings.db_path, on_events_committed=event_bus.publish,
                  agent_registry_enabled=settings.agent_registry_enabled)
    provider = create_email_provider(settings, db)
    notifier = NotificationDispatcher(db, settings, provider)
    engine = TaskEngine(db, settings, notifier)
    engine.dot_webhook_client = DotWebhookClient()
    if settings.dot_enabled:
        engine.register_dot_node()

    muse_mcp = create_muse_mcp(engine, db)
    agent_mcp = create_agent_mcp(engine, db)
    muse_asgi = muse_mcp.streamable_http_app()
    agent_asgi = agent_mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(muse_mcp.session_manager.run())
            await stack.enter_async_context(agent_mcp.session_manager.run())
            background_tasks = []
            if settings.run_background_loop:
                background_tasks.append(asyncio.create_task(_background_loop(app)))
            if settings.agent_registry_enabled:
                background_tasks.append(asyncio.create_task(_agent_registry_backfill_loop(app)))
            try:
                yield
            finally:
                for task in background_tasks:
                    task.cancel()
                for task in background_tasks:
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass

    app = FastAPI(title="AgentTodo", lifespan=lifespan)
    app.state.settings = settings
    app.state.db = db
    app.state.event_bus = event_bus
    app.state.engine = engine
    app.state.notifier = notifier
    app.state.dot_webhook_client = engine.dot_webhook_client
    app.state.dot_dispatcher = DotEventDispatcher(engine)
    app.include_router(create_dot_router(engine))
    app.include_router(create_dot_oauth_router(db, settings))
    dashboard_static = DashboardStaticFiles(directory=WEB_DIR)

    def normalized_origin(
        value: str, *, scheme: str | None = None,
    ) -> tuple[str, str, int | None] | None:
        """Return a canonical HTTP origin, rejecting URL components outside an origin."""
        if not value or value != value.strip() or any(char.isspace() for char in value):
            return None
        try:
            parsed = urlsplit(value)
            url_scheme = parsed.scheme.lower()
            parsed_scheme = (scheme or url_scheme).lower()
            hostname = parsed.hostname
            port = parsed.port
        except ValueError:
            return None
        if (parsed_scheme not in {"http", "https"} or not hostname
                or parsed.username is not None or parsed.password is not None
                or parsed.path not in {"", "/"} or parsed.query or parsed.fragment
                or "?" in value or "#" in value
                or parsed.netloc.endswith(":")):
            return None
        if ((url_scheme == "http" and port == 80)
                or (url_scheme == "https" and port == 443)
                or (parsed_scheme == "http" and port == 80)
                or (parsed_scheme == "https" and port == 443)):
            port = None
        return parsed_scheme, hostname.lower(), port

    @app.exception_handler(ValueError)
    @app.exception_handler(EngineError)
    async def _engine_error(_: Request, exc: EngineError):
        body = {"detail": str(exc)}
        if isinstance(exc, EngineError):
            body["error"] = {
                "code": exc.code, "message": str(exc),
                "fields": [{"field": exc.field}] if exc.field else [],
                **exc.context,
            }
        return JSONResponse(body, status_code=400)

    # ---------------------------------------------------------------- misc

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"ok": True, "version": hub_version.model_dump()}

    @app.get("/")
    async def index(request: Request) -> Response:
        return await dashboard_static.get_response("index.html", request.scope)

    # ---------------------------------------------------------------- auth

    @app.post("/api/auth/login")
    def login(
        body: LoginBody, response: Response, s: Settings = Depends(get_settings)
    ) -> dict[str, Any]:
        if not tokens_equal(body.token, s.admin_token):
            raise HTTPException(status_code=401, detail="invalid token")
        response.set_cookie(
            COOKIE_NAME,
            session_cookie_value(s.admin_token),
            httponly=True,
            secure=s.cookie_secure,
            samesite="lax",
            max_age=60 * 60 * 24 * 30,
        )
        return {"ok": True}

    @app.post("/api/auth/logout")
    def logout(response: Response) -> dict[str, Any]:
        response.delete_cookie(COOKIE_NAME)
        return {"ok": True}

    @app.get("/api/auth/me", dependencies=[Depends(require_admin_auth)])
    def me() -> dict[str, Any]:
        return {"ok": True}

    # ------------------------------------------------------------- workers

    @app.post("/api/workers/heartbeat", dependencies=[Depends(require_worker_token)])
    def worker_heartbeat(req: WorkerHeartbeatRequest) -> dict[str, Any]:
        return engine.heartbeat(req)

    @app.post("/api/workers/claim", dependencies=[Depends(require_worker_token)])
    def worker_claim(req: WorkerClaimRequest) -> dict[str, Any]:
        return {
            "task": engine.claim(
                req.worker_id,
                req.capabilities,
                available_executors=req.available_executors,
                finalize_push_check=req.finalize_push_check,
            )
        }

    @app.post(
        "/api/workers/requirement-graph/claim",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_graph_claim(req: WorkerGraphClaimRequest) -> dict[str, Any]:
        return {
            "claim": engine.claim_next_requirement_graph_node(
                req.worker_id, available_executors=req.available_executors,
            )
        }

    @app.post(
        "/api/workers/tasks/{task_id}/nodes/{node_id}/heartbeat",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_graph_heartbeat(
        task_id: str, node_id: str, req: WorkerGraphAttemptRequest,
    ) -> dict[str, Any]:
        return engine.renew_requirement_graph_lease(
            task_id, node_id, req.attempt_id, req.fence, req.worker_id,
        )

    @app.post(
        "/api/workers/tasks/{task_id}/nodes/{node_id}/result",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_graph_result(
        task_id: str, node_id: str, req: WorkerGraphResultRequest,
    ) -> dict[str, Any]:
        try:
            return engine.report_requirement_graph_node_result(
                task_id, node_id, req.attempt_id, req.fence, req.worker_id,
                exit_code=req.exit_code,
                summary=req.summary,
                verdict=req.verdict,
                session_ref=req.session_ref,
            )
        except (EngineError, ValueError):
            raise
        except Exception:  # noqa: BLE001
            log.exception(
                "worker graph result failed task_id=%s node_id=%s attempt_id=%s worker_id=%s fence=%s",
                task_id, node_id, req.attempt_id, req.worker_id, req.fence,
            )
            return JSONResponse(
                status_code=500,
                content={
                    "detail": "graph result could not be persisted",
                    "error": {
                        "code": "graph_result_failed",
                        "message": "graph result could not be persisted",
                        "fields": [],
                    },
                },
            )

    @app.post(
        "/api/workers/tasks/{task_id}/nodes/{node_id}/finalize",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_graph_finalize(
        task_id: str, node_id: str, req: WorkerGraphAttemptRequest,
    ) -> dict[str, Any]:
        return engine.finalize_requirement_graph_attempt(
            task_id, node_id, req.attempt_id, req.fence, req.worker_id,
        )

    @app.get(
        "/api/workers/tasks/{task_id}/nodes/{node_id}/attempts/{attempt_id}",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_graph_attempt_state(
        task_id: str, node_id: str, attempt_id: str,
        worker_id: str = Query(min_length=1), fence: int = Query(gt=0),
    ) -> dict[str, Any]:
        return engine.worker_requirement_graph_attempt_state(
            task_id, node_id, attempt_id, fence, worker_id,
        )

    @app.post(
        "/api/workers/tasks/{task_id}/progress",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_progress(task_id: str, req: WorkerProgressRequest) -> dict[str, Any]:
        return engine.report_progress_from_worker(task_id, req)

    @app.post(
        "/api/workers/tasks/{task_id}/finalize",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_finalize(task_id: str, req: WorkerFinalizeRequest) -> dict[str, Any]:
        return {"task": engine.finalize_from_worker(task_id, req)}

    @app.get(
        "/api/workers/tasks/{task_id}/state",
        dependencies=[Depends(require_worker_token)],
    )
    def worker_task_state(task_id: str) -> dict[str, Any]:
        return engine.worker_task_state(task_id)

    @app.post("/api/workers/merge-jobs/claim", dependencies=[Depends(require_worker_token)])
    def worker_merge_claim(req: WorkerMergeClaimRequest) -> dict[str, Any]:
        return {"job": engine.claim_merge_job(req)}

    @app.post("/api/workers/merge-jobs/{job_id}/result", dependencies=[Depends(require_worker_token)])
    def worker_merge_result(job_id: int, req: WorkerMergeResult) -> dict[str, Any]:
        return {"job": engine.report_merge_job(job_id, req)}

    @app.post("/api/workers/merge-jobs/{job_id}/lease", dependencies=[Depends(require_worker_token)])
    def worker_merge_lease(job_id: int, req: WorkerMergeLease) -> dict[str, Any]:
        return {"job": engine.renew_merge_job(job_id, req)}

    @app.get("/api/workers/cleanup/candidates", dependencies=[Depends(require_worker_token)])
    def worker_cleanup_candidates() -> dict[str, Any]:
        return engine.cleanup.candidates()

    @app.get("/api/workers/cleanup/lifecycle", dependencies=[Depends(require_worker_token)])
    def worker_lifecycle_candidates(worker_id: str) -> dict[str, Any]:
        return engine.cleanup.lifecycle_candidates(worker_id)

    @app.post("/api/workers/tasks/{task_id}/workspace", dependencies=[Depends(require_worker_token)])
    def worker_workspace_register(task_id: str, req: WorkerWorkspaceRegister) -> dict[str, Any]:
        return engine.cleanup.register_workspace(task_id, req.worker_id)

    @app.post("/api/workers/tasks/{task_id}/cleanup/begin", dependencies=[Depends(require_worker_token)])
    def worker_cleanup_begin(task_id: str, req: WorkerCleanupBegin) -> dict[str, Any]:
        return engine.cleanup.begin_worker(task_id, req.worker_id, req.finished_at, lifecycle=req.lifecycle)

    @app.post("/api/workers/tasks/{task_id}/cleanup/preserve", dependencies=[Depends(require_worker_token)])
    def worker_cleanup_preserve(task_id: str, req: WorkerCleanupPreserve) -> dict[str, Any]:
        return engine.cleanup.preserve_worker(task_id, req)

    @app.post("/api/workers/tasks/{task_id}/cleanup/finish", dependencies=[Depends(require_worker_token)])
    def worker_cleanup_finish(task_id: str, req: WorkerCleanupFinish) -> dict[str, Any]:
        return engine.cleanup.finish_worker(task_id, req)

    # ----------------------------------------------------------- dashboard

    admin = [Depends(require_admin_auth)]

    def require_known_space(space_id: str | None) -> None:
        if space_id is not None and not is_space_id(space_id):
            raise HTTPException(status_code=422, detail="space_id must identify a fixed v1 space")

    def require_task_space(task_id: str, space_id: str | None = Query(default=None)) -> None:
        if space_id is None:
            return
        require_known_space(space_id)
        task = db.get_task(task_id)
        if task is None or space_for_repo(task.get("repo")) != space_id:
            raise HTTPException(status_code=404, detail="task not found in this space")

    task_admin = [*admin, Depends(require_task_space)]

    @app.get("/api/admin/agent-shadow-report", dependencies=admin)
    def agent_shadow_report() -> Response:
        if not settings.agent_registry_enabled or not settings.agent_shadow_enabled:
            raise HTTPException(status_code=404, detail="agent shadow report is disabled")
        return JSONResponse(
            engine.agent_shadow_report(),
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/admin/tasks/{task_id}/requirement-graph/external-release", dependencies=task_admin)
    def external_release_context(task_id: str, node_id: str) -> Response:
        return JSONResponse(engine.external_release_context(task_id, node_id),
                            headers={"Cache-Control": "no-store"})

    @app.post("/api/admin/tasks/{task_id}/requirement-graph/external-release", dependencies=task_admin)
    def attest_external_release(task_id: str, body: ExternalReleaseRecord) -> dict[str, Any]:
        """Attest to verified external evidence and authorize this exact final decision."""
        return engine.attest_external_release(task_id, body, actor="admin")

    @app.get("/api/admin/tasks/{task_id}/requirement-graph/shadow", dependencies=admin)
    def requirement_graph_shadow(task_id: str) -> Response:
        return JSONResponse(
            engine.preview_requirement_graph_shadow(task_id),
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/admin/requirement-graph/batch-rollout", dependencies=admin)
    def requirement_graph_batch_rollout_status(rollout_id: str | None = Query(default=None)) -> Response:
        return JSONResponse(
            engine.requirement_graph_batch_rollout_status(rollout_id),
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/admin/auto-assignment/projects", dependencies=admin)
    def auto_assignment_projects() -> dict[str, Any]:
        return {"projects": db.auto_assignment.list_projects()}

    @app.get("/api/admin/auto-assignment/projects/{project_id}", dependencies=admin)
    def auto_assignment_project(project_id: str) -> dict[str, Any]:
        return db.auto_assignment.get_project(project_id)

    @app.put("/api/admin/auto-assignment/projects/{project_id}", dependencies=admin)
    def set_auto_assignment_project(
        project_id: str, body: AutoAssignmentProjectBody,
    ) -> dict[str, Any]:
        if not project_id or project_id != project_id.strip():
            raise HTTPException(status_code=422, detail="project_id must be nonempty and trimmed")
        return db.auto_assignment.set_project_enabled(
            project_id, body.enabled, actor="admin",
        )

    @app.get("/api/admin/auto-assignment/events", dependencies=admin)
    def auto_assignment_events(
        project_id: str | None = Query(default=None),
        task_id: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, Any]:
        return {
            "events": db.auto_assignment.list_events(
                project_id=project_id, task_id=task_id, limit=limit,
            ),
        }

    @app.put("/api/ui/dot/projects/{project_key}", dependencies=admin)
    def dot_project_grant(project_key: str, body: DotGrantBody) -> dict[str, Any]:
        if not settings.dot_enabled:
            raise HTTPException(status_code=404, detail="Dot is disabled")
        engine.grant_dot_project(project_key, body.enabled)
        return {"project_key": project_key, "enabled": body.enabled}

    @app.post("/api/admin/cleanup", dependencies=admin)
    def admin_cleanup(body: CleanupRequest = CleanupRequest()) -> dict[str, Any]:
        return engine.cleanup.run(body.dry_run, body.confirmation)

    @app.get("/api/admin/cleanup/events", dependencies=admin)
    def admin_cleanup_events() -> dict[str, Any]:
        return {"events": db.list_events(SYSTEM_EVENTS, 100)}

    @app.post("/api/admin/cleanup/reservations/{task_id}/release", dependencies=admin)
    def admin_release_cleanup(task_id: str, body: CleanupRequest) -> dict[str, Any]:
        if body.dry_run or not body.confirmation:
            raise EngineError("release requires dry_run=false and confirmation=reservation_id; stop the worker cleanup process first")
        return engine.cleanup.release_worker(task_id, body.confirmation)

    @app.get("/api/ui/overview", dependencies=admin)
    def ui_overview(space_id: str | None = Query(default=None)) -> dict[str, Any]:
        require_known_space(space_id)
        # Read before the snapshot: later commits will be replayed by the stream.
        # Until list_tasks exposes pagination + totals (T-248), return the full
        # compact snapshot so old active tasks and historical search cannot be
        # lost at the former 300-row boundary. Counts share this same snapshot.
        tasks = db.list_tasks(limit=-1)
        if space_id is not None:
            tasks = tasks_in_space(tasks, space_id)
        event_cursor = db.event_head(space_id)
        by_status = {status.value: 0 for status in TaskStatus}
        by_status.update(Counter(t["status"] for t in tasks))
        worker_ids: set[str] | None = None
        running_counts: Counter[str] = Counter()
        running_by_executor: dict[str, Counter[str]] = {}
        if space_id is not None:
            worker_ids = set()
            for task in tasks:
                current_worker = task.get("locked_by_worker_id")
                refs = task.get("session_refs", {})
                task_workers = {current_worker} if current_worker else set()
                if isinstance(refs, dict):
                    task_workers.update(
                        ref.get("worker_id") for ref in refs.values()
                        if isinstance(ref, dict) and ref.get("worker_id")
                    )
                worker_ids.update(task_workers)
                if task.get("status") == TaskStatus.RUNNING.value and current_worker:
                    running_counts[current_worker] += 1
                    executor = task.get("stage_executor") or "auto"
                    running_by_executor.setdefault(current_worker, Counter())[executor] += 1
        workers = db.list_workers(settings.lease_seconds)
        if worker_ids is not None:
            workers = [
                {**worker,
                 "running_count": running_counts[worker["id"]],
                 "running_by_executor": dict(running_by_executor.get(worker["id"], {}))}
                for worker in workers if worker["id"] in worker_ids
            ]
        queued_ids = [task["id"] for task in tasks if task["status"] == TaskStatus.QUEUED.value]
        eligibility = engine.task_eligibility_for_tasks(queued_ids)
        task_rows = []
        for task in tasks:
            row = {**summarize(task), "repo": task["repo"], "finished_at": task["finished_at"],
                   "worker_id": task["locked_by_worker_id"]
                   or task["session_refs"].get(task["current_stage"], {}).get("worker_id")}
            if task["id"] in eligibility:
                row["eligibility"] = eligibility[task["id"]]
                row["claim_reason"] = eligibility[task["id"]].get("claim_reason")
            task_rows.append(row)
        return {
            "event_cursor": event_cursor,
            "total": len(tasks),
            "by_status": by_status,
            "spaces": [dict(space) for space in SPACES],
            "space_id": space_id,
            "hub_version": hub_version.model_dump(),
            "workers": [
                {**w, "version_mismatch": None if w["node_kind"] == "push_mcp" else versions_differ(
                    VersionInfo.model_validate(w["version"]) if w["version"] is not None else None,
                    hub_version,
                )}
                for w in workers
            ],
            "tasks": task_rows,
        }

    @app.get("/api/ui/stats", dependencies=admin)
    def ui_stats(
        range_name: str = Query(default="7d", alias="range"),
        space_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        if range_name not in RANGES:
            raise HTTPException(status_code=422, detail="range must be one of 7d, 30d, all")
        require_known_space(space_id)
        return build_stats(db, range_name, space_id)

    @app.delete("/api/ui/workers/{worker_id}", dependencies=admin)
    def ui_deregister_worker(
        worker_id: str, space_id: str | None = Query(default=None)
    ) -> dict[str, Any]:
        require_known_space(space_id)
        if space_id is not None:
            tasks = tasks_in_space(db.list_tasks(limit=-1), space_id)
            member_ids = {
                worker
                for task in tasks
                for worker in (
                    task.get("locked_by_worker_id"),
                    *(ref.get("worker_id") for ref in (task.get("session_refs") or {}).values()
                      if isinstance(ref, dict)),
                )
                if worker
            }
            if worker_id not in member_ids:
                raise HTTPException(status_code=404, detail="worker not found in this space")
        try:
            removed = engine.deregister_worker(worker_id)
        except WorkerBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not removed:
            raise HTTPException(status_code=404, detail="worker not found")
        return {"id": worker_id, "deregistered": True}

    @app.get("/api/ui/events", dependencies=admin)
    def ui_events(
        after_id: int = Query(default=0, ge=0, le=2**63 - 1),
        limit: int = Query(default=100, ge=1, le=500),
        space_id: str | None = Query(default=None),
    ) -> Response:
        require_known_space(space_id)
        return JSONResponse(event_page(db, after_id, limit, space_id), headers={"Cache-Control": "no-store"})

    @app.get("/api/ui/events/stream", dependencies=admin)
    async def ui_event_stream(
        request: Request, after_id: int = Query(default=0, ge=0, le=2**63 - 1),
        space_id: str | None = Query(default=None),
    ) -> Response:
        require_known_space(space_id)
        origin = request.headers.get("origin")
        if origin is not None:
            base_url = str(request.base_url)
            base_scheme = urlsplit(base_url).scheme
            # A secure-cookie deployment is served over public HTTPS even when
            # Uvicorn sees the proxy's internal HTTP connection. Do not trust
            # an unvalidated X-Forwarded-Proto header to establish this policy.
            expected_scheme = "https" if settings.cookie_secure else base_scheme
            expected_origin = normalized_origin(base_url, scheme=expected_scheme)
            supplied_origin = normalized_origin(origin)
            if expected_origin is None or supplied_origin != expected_origin:
                raise HTTPException(status_code=403, detail="same-origin stream required")
        last_id = request.headers.get("last-event-id")
        if last_id is not None:
            if not last_id.isascii() or not last_id.isdecimal() or len(last_id) > 19 or int(last_id) > 2**63 - 1:
                raise HTTPException(status_code=422, detail="invalid Last-Event-ID")
            after_id = int(last_id)
        try:
            subscriber = event_bus.subscribe()
        except ConnectionLimit:
            raise HTTPException(status_code=429, detail="event stream connection limit", headers={"Retry-After": "5"})
        return EventStreamResponse(db, subscriber, after_id, space_id)

    @app.get("/api/ui/tasks/{task_id}", dependencies=admin)
    def ui_task(
        task_id: str,
        events_limit: int = 100,
        events_before_id: int | None = None,
        events_cursor: int | None = None,
        events_offset: int = 0,
        space_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        require_known_space(space_id)
        detail = engine.task_detail(
            task_id,
            events_limit=events_limit,
            events_before_id=events_before_id,
            events_cursor=events_cursor,
            events_offset=events_offset,
        )
        if space_id is not None:
            if space_for_repo(detail["task"].get("repo")) != space_id:
                raise HTTPException(status_code=404, detail="task not found in this space")
            for key in ("children", "proposals"):
                detail[key] = [
                    item for item in detail[key]
                    if (related := db.get_task(item["id"])) is not None
                    and space_for_repo(related.get("repo")) == space_id
                ]
        detail["eligibility"] = engine.task_eligibility(task_id)
        detail["claim_reason"] = detail["eligibility"].get("claim_reason")
        return detail

    @app.get("/api/ui/tasks/{task_id}/attachments/{attachment_id}", dependencies=admin)
    def ui_attachment(
        request: Request, task_id: str, attachment_id: str, preview: bool = False,
        space_id: str | None = Query(default=None),
    ) -> Response:
        require_known_space(space_id)
        with db.transaction():
            task = engine._get(task_id)
            if space_id is not None and space_for_repo(task.get("repo")) != space_id:
                raise HTTPException(status_code=404, detail="task not found in this space")
            record = db.get_attachment(task_id, attachment_id)
            if record is None:
                # Keep the existing REST error contract for a cross-task id.
                raise ValueError("attachment not found (or already cleaned)")
            media_type = preview_media_type(record) if preview else "application/octet-stream"
            if media_type is None:
                raise HTTPException(status_code=415, detail="attachment type cannot be previewed; download instead")
            headers = {
                "Content-Disposition": f"{'inline' if preview else 'attachment'}; filename*=UTF-8''{quote(record['name'])}",
                "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store",
                "Content-Security-Policy": preview_csp(media_type) if preview else "sandbox",
            }
            selected = None
            if preview and media_type.startswith(("audio/", "video/")):
                headers["Accept-Ranges"] = "bytes"
                # No cache validator is emitted; an If-Range request gets the full file.
                if request.headers.get("range") and not request.headers.get("if-range"):
                    try:
                        selected = byte_range(request.headers["range"], record["size_bytes"])
                    except ValueError:
                        return Response(status_code=416, headers={**headers, "Content-Range": f"bytes */{record['size_bytes']}"})
            start, end = selected if selected is not None else (0, record["size_bytes"] - 1)
            record, data = engine.attachments.read(
                task_id, attachment_id, start, end - start + 1
            )
        if selected is not None:
            headers["Content-Range"] = f"bytes {start}-{end}/{record['size_bytes']}"
        if preview and media_type == "text/html":
            data = HTML_PREVIEW_PREFIX + data
        return Response(data, status_code=206 if selected is not None else 200, media_type=media_type, headers=headers)

    @app.post("/api/ui/tasks", dependencies=admin)
    def ui_create(data: TaskCreate, space_id: str | None = Query(default=None)) -> dict[str, Any]:
        require_known_space(space_id)
        if space_id is not None:
            if space_id == "inbox":
                if space_for_repo(data.repo) != "inbox":
                    raise HTTPException(status_code=422, detail="repo does not belong to the selected space")
            else:
                source = next(space["source"] for space in SPACES if space["id"] == space_id)
                data = data.model_copy(update={"repo": source})
        return summarize(engine.create_task(data, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/approve", dependencies=task_admin)
    def ui_approve(task_id: str, body: ApproveBody) -> dict[str, Any]:
        return summarize(
            engine.approve_proposal(task_id, body.model_dump(), actor="admin")
        )

    @app.post("/api/ui/tasks/{task_id}/clarify", dependencies=task_admin)
    def ui_clarify(task_id: str, body: AnswerBody) -> dict[str, Any]:
        return summarize(engine.answer_clarification(task_id, body.answer, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/complete", dependencies=task_admin)
    def ui_complete(task_id: str, body: NoteBody) -> dict[str, Any]:
        return summarize(engine.complete_task(task_id, body.note, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/nodes/{node_id}/approve", dependencies=task_admin)
    def ui_approve_requirement_node(
        task_id: str, node_id: str, body: NoteBody = NoteBody(),
    ) -> dict[str, Any]:
        return engine.decide_requirement_graph_approval(
            task_id, node_id, approved=True, note=body.note, actor="admin",
        )

    @app.post("/api/ui/tasks/{task_id}/nodes/{node_id}/reject", dependencies=task_admin)
    def ui_reject_requirement_node(
        task_id: str, node_id: str, body: FeedbackBody,
    ) -> dict[str, Any]:
        return engine.decide_requirement_graph_approval(
            task_id, node_id, approved=False, note=body.feedback, actor="admin",
        )

    @app.post("/api/ui/tasks/{task_id}/pr", dependencies=task_admin)
    def ui_set_task_pr(task_id: str, body: TaskPRUpdate) -> dict[str, Any]:
        return summarize(engine.set_task_pr(task_id, **body.model_dump(), actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/retry-merge", dependencies=task_admin)
    def ui_retry_merge(task_id: str, body: MergeRetryBody) -> dict[str, Any]:
        job = db.get_merge_job(body.job_id)
        if job is None or job["task_id"] != task_id:
            raise EngineError("merge job does not belong to this task")
        return engine.retry_merge_job(body.job_id, actor="admin")

    @app.post("/api/ui/tasks/{task_id}/approve-design", dependencies=task_admin)
    def ui_approve_design(task_id: str) -> dict[str, Any]:
        return summarize(engine.approve_design(task_id, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/design-rework", dependencies=task_admin)
    def ui_design_rework(task_id: str, body: FeedbackBody) -> dict[str, Any]:
        return summarize(engine.request_design_rework(task_id, body.feedback, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/rework", dependencies=task_admin)
    def ui_rework(task_id: str, body: ReworkBody) -> dict[str, Any]:
        return summarize(engine.request_rework(
            task_id, body.feedback, actor="admin", node_id=body.node_id,
        ))

    @app.post("/api/ui/tasks/{task_id}/retry-review", dependencies=task_admin)
    def ui_retry_review(task_id: str) -> dict[str, Any]:
        return summarize(engine.retry_review(task_id, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/retry-stage", dependencies=task_admin)
    def ui_retry_stage(task_id: str, body: StageRetryBody = StageRetryBody()) -> dict[str, Any]:
        return summarize(engine.retry_stage(task_id, routing=body, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/approve-gate", dependencies=task_admin)
    def ui_approve_gate(task_id: str, body: NoteBody = NoteBody()) -> dict[str, Any]:
        return summarize(engine.approve_gate(task_id, body.note, actor="admin"))

    @app.post("/api/ui/tasks/{task_id}/reject-gate", dependencies=task_admin)
    def ui_reject_gate(task_id: str, body: FeedbackBody) -> dict[str, Any]:
        return summarize(engine.reject_gate(task_id, body.feedback, actor="admin"))

    @app.get("/api/ui/workflows", dependencies=admin)
    def ui_workflows() -> dict[str, Any]:
        return engine.workflow_presets()

    @app.post("/api/ui/tasks/{task_id}/cancel", dependencies=task_admin)
    def ui_cancel(task_id: str, body: ReasonBody) -> dict[str, Any]:
        return summarize(engine.cancel_task(task_id, body.reason, actor="admin"))

    @app.get("/api/ui/outbox", dependencies=admin)
    def ui_outbox(
        space_id: str | None = Query(default=None),
        status: str | None = Query(default=None),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=25, ge=1, le=100),
    ) -> dict[str, Any]:
        require_known_space(space_id)
        allowed_statuses = {"pending", "sending", "consumed", "failed", "superseded", "sent",
                            "accepted", "skipped", "suppressed"}
        if status is not None and status not in allowed_statuses:
            raise HTTPException(status_code=422, detail="unsupported notification status")
        return db.list_notification_outbox(
            status=status, limit=page_size, offset=(page - 1) * page_size, space_id=space_id,
        )

    # ----------------------------------------------------------------- MCP

    app.mount("/mcp/muse", muse_asgi)
    app.mount("/mcp/agent", agent_asgi)
    app.mount("/static", dashboard_static, name="dashboard-static")
    app.add_middleware(BearerTokenMiddleware, settings=settings)
    return app


def app_factory() -> FastAPI:
    """For ``uvicorn server.main:app_factory --factory``."""
    return create_app()


_app_singleton: FastAPI | None = None


def __getattr__(name: str):
    """Lazy module-level ``app`` so ``uvicorn server.main:app`` works without
    creating a database as an import side effect (tests use ``create_app``)."""
    global _app_singleton
    if name == "app":
        if _app_singleton is None:
            _app_singleton = create_app()
        return _app_singleton
    raise AttributeError(name)
