"""Lightweight token auth: admin cookie/bearer, worker bearer, MCP bearer middleware."""

from __future__ import annotations

import hashlib
import hmac
import json

from fastapi import Depends, HTTPException, Request

from .config import Settings

COOKIE_NAME = "agent_todo_session"
MCP_PATHS = ("/mcp/muse", "/mcp/agent")


def tokens_equal(a: str, b: str) -> bool:
    return hmac.compare_digest(a.encode(), b.encode())


def session_cookie_value(admin_token: str) -> str:
    """Derived value so the raw admin token is never stored in the browser."""
    return hmac.new(
        admin_token.encode(), b"agent-todo-admin-session", hashlib.sha256
    ).hexdigest()


def _bearer(request: Request) -> str:
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return header[7:].strip()
    return ""


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def require_worker_token(
    request: Request, settings: Settings = Depends(get_settings)
) -> None:
    if not tokens_equal(_bearer(request), settings.worker_token):
        raise HTTPException(status_code=401, detail="invalid worker token")


def require_admin_auth(
    request: Request, settings: Settings = Depends(get_settings)
) -> None:
    cookie = request.cookies.get(COOKIE_NAME, "")
    if cookie and tokens_equal(cookie, session_cookie_value(settings.admin_token)):
        return
    bearer = _bearer(request)
    if bearer and tokens_equal(bearer, settings.admin_token):
        return
    raise HTTPException(status_code=401, detail="unauthorized")


class BearerTokenMiddleware:
    """Pure-ASGI guard for the two MCP endpoints.

    * 401 JSON when the bearer token is missing/wrong for that endpoint.
    * Rewrites the exact path ``/mcp/muse`` -> ``/mcp/muse/`` so Starlette's
      Mount never answers a stateless POST with a 307 redirect.
    """

    def __init__(self, app, settings: Settings):
        self.app = app
        self.tokens = {
            "/mcp/muse": settings.muse_mcp_token,
            "/mcp/agent": settings.agent_mcp_token,
        }

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        path = scope["path"]
        base = next(
            (p for p in MCP_PATHS if path == p or path.startswith(p + "/")), None
        )
        if base is None:
            return await self.app(scope, receive, send)

        headers = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
        auth = headers.get("authorization", "")
        supplied = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
        if not tokens_equal(supplied, self.tokens[base]):
            body = json.dumps({"error": "unauthorized"}).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"www-authenticate", b"Bearer"),
                        (b"content-length", str(len(body)).encode()),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return

        if path == base:
            scope = dict(scope)
            scope["path"] = base + "/"
            scope["raw_path"] = (base + "/").encode()
        return await self.app(scope, receive, send)
