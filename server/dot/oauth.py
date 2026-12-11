"""Minimal authorization code + S256 facade for one configured Dot client.

No DCR or anonymous access. Owner login reuses /api/auth/login and its cookie.
"""
from __future__ import annotations

import base64
import binascii
from urllib.parse import parse_qsl, unquote_plus, urlencode, urlsplit

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, RedirectResponse

from server.auth import COOKIE_NAME, session_cookie_value, tokens_equal
from server.config import Settings
from server.db import Database

from .oauth_pages import CACHE_HEADERS, consent_page, login_page
from .oauth_store import CHALLENGE, SCOPES, DotOAuthStore, issuer, normalize_scope, resource_url

MAX_FORM_BYTES = 16 * 1024


def oauth_error(error: str, description: str, *, status: int = 400) -> JSONResponse:
    headers = dict(CACHE_HEADERS)
    if status == 401:
        headers["WWW-Authenticate"] = 'Basic realm="Dot OAuth"'
    return JSONResponse({"error": error, "error_description": description}, status_code=status, headers=headers)


def callback(params: dict, **result: str) -> RedirectResponse:
    uri = params["redirect_uri"]
    if params.get("state") is not None:
        result["state"] = params["state"]
    separator = "&" if "?" in uri else "?"
    return RedirectResponse(uri + separator + urlencode(result), status_code=302,
                            headers={**CACHE_HEADERS, "Referrer-Policy": "no-referrer"})


def unique_params(pairs) -> dict[str, str]:
    params = {}
    for key, value in pairs:
        if key in params:
            raise ValueError("Duplicate parameter")
        params[key] = value
    return params


async def form_params(request: Request) -> dict[str, str]:
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/x-www-form-urlencoded":
        raise ValueError("Expected form encoding")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > MAX_FORM_BYTES:
            raise ValueError("Form too large")
    return unique_params(parse_qsl(body.decode("utf-8"), keep_blank_values=True,
                                   max_num_fields=32, errors="strict"))


def authenticated_client(request: Request, params: dict, settings: Settings) -> bool:
    auth = request.headers.get("authorization", "")
    if (len(request.headers.getlist("authorization")) != 1
            or not auth.lower().startswith("basic ") or "client_secret" in params):
        return False
    try:
        encoded = base64.b64decode(auth[6:].strip(), validate=True).decode("ascii")
        client, secret = (unquote_plus(part, errors="strict") for part in encoded.split(":", 1))
    except (ValueError, UnicodeError, binascii.Error):
        return False
    # RFC 6749 §2.3.1: the id/secret are form-encoded before HTTP Basic encoding.
    valid_id = tokens_equal(client, settings.dot_oauth_client_id)
    valid_secret = tokens_equal(secret, settings.dot_oauth_client_secret)
    return valid_id and valid_secret and params.get("client_id", client) == client


def create_dot_oauth_router(db: Database, settings: Settings) -> APIRouter:
    router = APIRouter(include_in_schema=False)
    store = DotOAuthStore(db, settings)

    def session(request: Request) -> str:
        value = request.cookies.get(COOKIE_NAME, "")
        return value if value and tokens_equal(value, session_cookie_value(settings.admin_token)) else ""

    def validate_authorization(params: dict):
        # Establish a trusted redirect before returning ANY errors through it.
        if not tokens_equal(params.get("client_id", ""), settings.dot_oauth_client_id):
            return oauth_error("invalid_request", "Unknown or missing client_id")
        if params.get("redirect_uri") not in settings.parsed_dot_oauth_redirect_uris():
            return oauth_error("invalid_request", "redirect_uri must exactly match a registered URI")
        if params.get("response_type") != "code":
            return callback(params, error="unsupported_response_type", error_description="response_type must be code")
        if (params.get("code_challenge_method") != "S256"
                or not CHALLENGE.fullmatch(params.get("code_challenge", ""))):
            return callback(params, error="invalid_request", error_description="S256 PKCE code_challenge is required")
        scope = normalize_scope(params.get("scope"))
        if scope is None:
            return callback(params, error="invalid_scope",
                            error_description="Supported scopes are dot.read and dot.create_task (dot.read is required)")
        params["scope"] = scope
        if params.get("resource", resource_url(settings)) != resource_url(settings):
            return callback(params, error="invalid_target", error_description="Unknown resource")
        return None

    @router.get("/.well-known/oauth-authorization-server")
    def authorization_metadata():
        if not settings.dot_oauth_enabled:
            return JSONResponse({"error": "not_found"}, status_code=404)
        base = issuer(settings)
        return {
            "issuer": base, "authorization_endpoint": base + "/oauth/authorize",
            "token_endpoint": base + "/oauth/token", "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["client_secret_basic"],
            "scopes_supported": list(SCOPES),
        }

    @router.get("/.well-known/oauth-protected-resource")
    @router.get("/.well-known/oauth-protected-resource/mcp/dot")
    def resource_metadata():
        if not settings.dot_oauth_enabled:
            return JSONResponse({"error": "not_found"}, status_code=404)
        return {"resource": resource_url(settings), "authorization_servers": [issuer(settings)],
                "scopes_supported": list(SCOPES), "bearer_methods_supported": ["header"],
                "resource_name": "Dot adviser and task creator"}

    @router.get("/oauth/authorize")
    @router.get("/oauth/login")
    def authorize(request: Request):
        if not settings.dot_oauth_enabled:
            return JSONResponse({"error": "not_found"}, status_code=404)
        try:
            params = unique_params(request.query_params.multi_items())
        except ValueError:
            return oauth_error("invalid_request", "Duplicate authorization parameter")
        error = validate_authorization(params)
        if error is not None:
            return error
        return_url = "/oauth/authorize?" + urlencode(params)
        owner_session = session(request)
        if not owner_session:
            if request.url.path == "/oauth/login":
                return login_page(return_url)
            return RedirectResponse("/oauth/login?" + urlencode(params), status_code=302, headers=CACHE_HEADERS)
        if request.url.path == "/oauth/login":
            return RedirectResponse(return_url, status_code=302, headers=CACHE_HEADERS)
        nonce = store.request_consent(params, owner_session)
        return consent_page(params["client_id"], params["redirect_uri"], params["scope"], nonce)

    @router.post("/oauth/authorize")
    async def approve(request: Request):
        if not settings.dot_oauth_enabled:
            return JSONResponse({"error": "not_found"}, status_code=404)
        owner_session = session(request)
        origin = request.headers.get("origin")
        public = urlsplit(issuer(settings))
        if not owner_session or (origin is not None and origin != f"{public.scheme}://{public.netloc}"):
            return oauth_error("access_denied", "Log in and reopen the authorization request", status=403)
        try:
            params = await form_params(request)
        except (ValueError, UnicodeError):
            return oauth_error("invalid_request", "Expected a valid consent form")
        if params.get("decision") not in {"allow", "deny"}:
            return oauth_error("invalid_request", "Choose allow or deny")
        result = store.consent(params.get("consent_token", ""), owner_session, allow=params["decision"] == "allow")
        if result is None:
            return oauth_error("invalid_request", "Consent expired or was already used; reopen the authorization request")
        grant, code = result
        if code is None:
            return callback(grant, error="access_denied", error_description="The administrator denied access")
        return callback(grant, code=code)

    @router.post("/oauth/token")
    async def token(request: Request):
        if not settings.dot_oauth_enabled:
            return JSONResponse({"error": "not_found"}, status_code=404)
        try:
            params = await form_params(request)
        except (ValueError, UnicodeError):
            return oauth_error("invalid_request", "Expected a valid form-encoded token request")
        if not authenticated_client(request, params, settings):
            return oauth_error("invalid_client", "Client authentication failed", status=401)
        if params.get("resource", resource_url(settings)) != resource_url(settings):
            return oauth_error("invalid_target", "Unknown resource")
        if params.get("grant_type") == "authorization_code":
            if not all(params.get(key) for key in ("code", "redirect_uri", "code_verifier")):
                return oauth_error("invalid_request", "code, redirect_uri and code_verifier are required")
            result = store.exchange(params["code"], params["redirect_uri"], params["code_verifier"])
        elif params.get("grant_type") == "refresh_token":
            if not params.get("refresh_token"):
                return oauth_error("invalid_request", "refresh_token is required")
            requested_scope = normalize_scope(params["scope"]) if "scope" in params else None
            if "scope" in params and requested_scope is None:
                return oauth_error("invalid_scope", "Supported scopes are dot.read and dot.create_task (dot.read is required)")
            result = store.refresh(params["refresh_token"], requested_scope)
        else:
            return oauth_error("unsupported_grant_type", "Use authorization_code or refresh_token")
        if result is None:
            return oauth_error("invalid_grant", "Grant is invalid, expired or already used")
        return JSONResponse(result, headers=CACHE_HEADERS)

    return router
