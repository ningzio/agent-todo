"""Dot OAuth integration contracts with a temporary SQLite DB and real Hub login."""
from __future__ import annotations

import asyncio
import base64
import json
from contextlib import asynccontextmanager
from datetime import timedelta
from html.parser import HTMLParser
from urllib.parse import parse_qs, quote_plus, urlsplit

import httpx
import pytest
from pydantic import ValidationError

from server.config import Settings
from server.db import Database, iso, now_dt
from server.dot.oauth_store import DotOAuthStore, digest
from server.main import create_app
from shared.models import TaskCreate

CLIENT = "dot-client"
SECRET = "synthetic-dot-client-secret"
REDIRECT = "https://client.example/return?preserved=yes"
BASE = "https://hub.example"
RESOURCE = BASE + "/mcp/dot"
# RFC 7636 Appendix B's independent S256 test vector.
VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
STATE = "space + & % / ? # 中文"


@pytest.fixture
def oauth_settings(settings):
    return Settings(**{**settings.model_dump(), "dot_enabled": True, "dot_mcp_token": "dot-static",
                      "dot_oauth_client_id": CLIENT, "dot_oauth_client_secret": SECRET,
                      "dot_oauth_redirect_uris": REDIRECT, "hub_public_url": BASE}, _env_file=None)


@pytest.fixture
def oauth_app(oauth_settings):
    app = create_app(oauth_settings)
    yield app
    app.state.db.close()


@asynccontextmanager
async def connected(app):
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url=BASE) as c:
            yield c


def authorization(**changes):
    return {"client_id": CLIENT, "redirect_uri": REDIRECT, "response_type": "code",
            "code_challenge": CHALLENGE, "code_challenge_method": "S256", "state": STATE,
            "resource": RESOURCE, "scope": "dot.read", **changes}


def query(response):
    return {key: values[0] for key, values in parse_qs(urlsplit(response.headers["location"]).query,
                                                    keep_blank_values=True).items()}


class ConsentForm(HTMLParser):
    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "input" and fields.get("name") == "consent_token":
            self.nonce = fields["value"]


def consent_nonce(response):
    assert response.status_code == 200, response.text
    form = ConsentForm()
    form.feed(response.text)
    return form.nonce


async def login(c):
    r = await c.post("/api/auth/login", json={"token": "adm"})
    assert r.status_code == 200
    assert "HttpOnly" in r.headers["set-cookie"]


async def issue_code(c, **changes):
    await login(c)
    r = await c.get("/oauth/authorize", params=authorization(**changes))
    r = await c.post("/oauth/authorize", data={"consent_token": consent_nonce(r), "decision": "allow"})
    assert r.status_code == 302, r.text
    assert query(r)["state"] == changes.get("state", STATE)
    assert query(r)["preserved"] == "yes"
    return query(r)["code"]


async def exchange(c, code, *, secret=SECRET, verifier=VERIFIER, **changes):
    return await c.post("/oauth/token", auth=httpx.BasicAuth(CLIENT, secret), data={
        "grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT,
        "code_verifier": verifier, "resource": RESOURCE, **changes,
    })


async def refresh(c, token, **changes):
    return await c.post("/oauth/token", auth=httpx.BasicAuth(CLIENT, SECRET), data={
        "grant_type": "refresh_token", "refresh_token": token, "resource": RESOURCE, **changes,
    })


async def rpc(c, access="", *, path="/mcp/dot", method="initialize", params=None):
    return await c.post(path, headers={"Authorization": "Bearer " + access}, json={
        "jsonrpc": "2.0", "id": 1, "method": method, "params": params or {},
    })


async def test_oauth_adviser_poll_fetch_submit_without_events(oauth_app):
    engine, db = oauth_app.state.engine, oauth_app.state.db
    engine.grant_dot_project('agent-todo')
    task = engine.create_task(TaskCreate(title='OAuth advice', workflow_type='adviser', repo='agent-todo'))
    async with connected(oauth_app) as c:
        pair = (await exchange(c, await issue_code(c))).json()
        access = pair['access_token']

        async def tool(name, args=None):
            response = await rpc(c, access, method='tools/call', params={'name': name, 'arguments': args or {}})
            assert response.status_code == 200 and 'error' not in response.json(), response.text
            return response.json()['result']['structuredContent']

        dispatch = (await tool('list_assigned_tasks'))['tasks'][0]['dispatch_id']
        assert db.get_task(task['id'])['status'] == 'queued'
        context = await tool('fetch_assigned_task', {'task_id': task['id'], 'dispatch_id': dispatch})
        assert context['permission_mode'] == 'readonly' and context['role'] == 'adviser'
        result = await tool('submit_stage_result', {
            'task_id': task['id'], 'attempt_id': dispatch, 'summary': 'OAuth review passed', 'verdict': 'approved'})
        assert result['status'] == 'in_review' and result['review_entry_id']
        assert engine.dot.dispatch(dispatch)['status'] == 'submitted'
        worker = db.list_workers()[0]
        assert worker['last_seen_at'] and worker['connection_method'] == 'MCP/OAuth'
        assert worker['last_heartbeat_at'] is None and worker['version'] is None
        seen = worker['last_seen_at']
        DotOAuthStore(db, oauth_app.state.settings).revoke(access)
        assert (await rpc(c, access)).status_code == 401
        assert db.list_workers()[0]['last_seen_at'] == seen


async def tokens(c, **changes):
    r = await exchange(c, await issue_code(c, **changes))
    assert r.status_code == 200, r.text
    return r.json()


async def test_discovery_login_consent_exchange_initialize_and_rotation(oauth_app):
    async with connected(oauth_app) as c:
        # A normal MCP 401 leads to RFC 9728 and then RFC 8414 discovery.
        unauthorized = await rpc(c)
        assert unauthorized.status_code == 401
        assert unauthorized.headers["www-authenticate"] == (
            'Bearer resource_metadata="' + BASE + '/.well-known/oauth-protected-resource"')
        for path in ("/mcp/dot", "/mcp/dot/"):
            assert (await c.get(path)).status_code == 401
        for path in ("/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp/dot"):
            metadata = (await c.get(path)).json()
            assert metadata["resource"] == RESOURCE
            assert metadata["authorization_servers"] == [BASE]
            assert metadata["scopes_supported"] == ["dot.read", "dot.create_task"]
        metadata = (await c.get("/.well-known/oauth-authorization-server")).json()
        assert metadata == {
            "issuer": BASE, "authorization_endpoint": BASE + "/oauth/authorize",
            "token_endpoint": BASE + "/oauth/token", "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["client_secret_basic"],
            "scopes_supported": ["dot.read", "dot.create_task"],
        }
        r = await c.get(metadata["authorization_endpoint"], params=authorization())
        assert r.status_code == 302 and urlsplit(r.headers["location"]).path == "/oauth/login"
        login_page = await c.get(r.headers["location"])
        assert "登录以授权 Dot" in login_page.text and "/api/auth/login" in login_page.text
        await login(c)
        r = await c.get(metadata["authorization_endpoint"], params=authorization())
        assert "Dot adviser" in r.text and "无工作区写入或管理员权限" in r.text
        assert "dot.read" in r.text and "frame-ancestors 'none'" in r.headers["content-security-policy"]
        assert "form-action 'self' https://client.example;" in r.headers["content-security-policy"]
        assert r.headers["referrer-policy"] == "same-origin"
        assert r.headers["cache-control"] == "no-store"
        consent = await c.post("/oauth/authorize", headers={"Origin": BASE},
                               data={"consent_token": consent_nonce(r), "decision": "allow"})
        assert consent.status_code == 302
        assert query(consent)["state"] == STATE
        code = query(consent)["code"]
        response = await exchange(c, code)
        assert response.status_code == 200, response.text
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["pragma"] == "no-cache"
        token = response.json()
        assert token["token_type"] == "Bearer" and token["expires_in"] == 3600
        assert token["scope"] == "dot.read"
        for path in ("/mcp/dot", "/mcp/dot/"):
            initialized = await rpc(c, token["access_token"], path=path)
            assert initialized.status_code == 200
            assert initialized.json()["result"]["protocolVersion"] == "2025-03-26"
        rotated = await refresh(c, token["refresh_token"])
        assert rotated.status_code == 200, rotated.text
        new = rotated.json()
        assert new["access_token"] != token["access_token"]
        assert new["refresh_token"] != token["refresh_token"]
        assert (await rpc(c, new["access_token"])).status_code == 200
        assert (await rpc(c, token["access_token"])).status_code == 401
        assert (await refresh(c, token["refresh_token"])).json()["error"] == "invalid_grant"
        assert (await rpc(c, new["access_token"])).status_code == 401
        # Only hashes persist, including the one-use consent nonce and authorization code.
        with oauth_app.state.db.transaction() as db:
            persisted = json.dumps({table: [dict(row) for row in db.execute("SELECT * FROM " + table)]
                                    for table in ("dot_oauth_requests", "dot_oauth_codes", "dot_oauth_tokens")})
            row = db.execute("SELECT * FROM dot_oauth_codes WHERE code_hash=?", (digest(code),)).fetchone()
            assert row["used_at"] is not None
            assert row["expires_at"] <= iso(now_dt() + timedelta(minutes=10))
        for value in (code, consent_nonce(r), token["access_token"], token["refresh_token"],
                      new["access_token"], new["refresh_token"], SECRET):
            assert value not in persisted


@pytest.mark.parametrize("changes", [
    {"code_challenge": ""}, {"code_challenge_method": ""}, {"code_challenge_method": "plain"},
    {"code_challenge": "short"}, {"code_challenge": "+" * 43},
])
async def test_missing_or_invalid_pkce_is_rejected(oauth_app, changes):
    async with connected(oauth_app) as c:
        r = await c.get("/oauth/authorize", params=authorization(**changes))
        assert r.status_code == 302
        assert query(r)["error"] == "invalid_request"
        assert query(r)["state"] == STATE


@pytest.mark.parametrize("verifier", ["x" * 43, "short", "x" * 129, "!" * 43])
async def test_wrong_verifier_is_rejected_without_burning_code(oauth_app, verifier):
    async with connected(oauth_app) as c:
        code = await issue_code(c)
        r = await exchange(c, code, verifier=verifier)
        assert r.status_code == 400 and r.json()["error"] == "invalid_grant"
        assert (await exchange(c, code)).status_code == 200


@pytest.mark.parametrize("uri", [
    "https://attacker.example/return", REDIRECT + "/", REDIRECT + "&extra=true", REDIRECT + "#fragment", "",
])
async def test_unregistered_redirect_never_redirects(oauth_app, uri):
    async with connected(oauth_app) as c:
        r = await c.get("/oauth/authorize", params=authorization(redirect_uri=uri))
        assert r.status_code == 400
        assert r.json()["error"] == "invalid_request"
        assert "location" not in r.headers


async def test_unknown_client_and_duplicate_parameters_never_redirect(oauth_app):
    async with connected(oauth_app) as c:
        for params in (authorization(client_id="other"),
                       list(authorization().items()) + [("redirect_uri", REDIRECT)]):
            r = await c.get("/oauth/authorize", params=params)
            assert r.status_code == 400 and "location" not in r.headers


async def test_replayed_and_expired_codes_and_redirect_binding(oauth_app):
    async with connected(oauth_app) as c:
        code = await issue_code(c)
        r = await exchange(c, code, redirect_uri=REDIRECT + "&unexpected=true")
        assert r.status_code == 400 and r.json()["error"] == "invalid_grant"
        assert (await exchange(c, code)).status_code == 200
        r = await exchange(c, code)
        assert r.status_code == 400 and r.json()["error"] == "invalid_grant"
        with oauth_app.state.db.transaction() as db:
            token_rows = db.execute("SELECT COUNT(*) AS count FROM dot_oauth_tokens").fetchone()
            assert token_rows["count"] == 1
            family = db.execute("SELECT COUNT(*) AS count FROM dot_oauth_tokens WHERE revoked_at IS NOT NULL").fetchone()
            assert family["count"] == 1  # Correctly bound code replay revokes its pair.
        expired = await issue_code(c)
        with oauth_app.state.db.transaction() as db:
            db.execute("UPDATE dot_oauth_codes SET expires_at=? WHERE code_hash=?",
                       (iso(now_dt() - timedelta(seconds=1)), digest(expired)))
        r = await exchange(c, expired)
        assert r.status_code == 400 and r.json()["error"] == "invalid_grant"


async def test_code_replay_revokes_its_access_and_refreshed_token_family(oauth_app):
    async with connected(oauth_app) as c:
        code = await issue_code(c)
        issued = (await exchange(c, code)).json()
        rotated = (await refresh(c, issued["refresh_token"])).json()
        assert (await rpc(c, rotated["access_token"])).status_code == 200
        replay = await exchange(c, code)
        assert replay.status_code == 400 and replay.json()["error"] == "invalid_grant"
        for token in (issued["access_token"], rotated["access_token"]):
            assert (await rpc(c, token)).status_code == 401
        assert (await refresh(c, rotated["refresh_token"])).json()["error"] == "invalid_grant"


async def test_client_secret_basic_is_required_for_exchange_and_refresh(oauth_app):
    async with connected(oauth_app) as c:
        code = await issue_code(c)
        r = await exchange(c, code, secret="wrong-secret")
        assert r.status_code == 401 and r.json()["error"] == "invalid_client"
        assert r.headers["www-authenticate"].startswith("Basic ")
        assert "wrong-secret" not in r.text
        data = {"grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT, "code_verifier": VERIFIER}
        for headers in ({}, {"Authorization": "Basic malformed"}, {"Authorization": "Bearer " + SECRET}):
            r = await c.post("/oauth/token", data=data, headers=headers)
            assert r.status_code == 401 and r.json()["error"] == "invalid_client"
        r = await c.post("/oauth/token", data={**data, "client_id": CLIENT, "client_secret": SECRET})
        assert r.status_code == 401  # client_secret_post is deliberately not advertised.
        issued = (await exchange(c, code)).json()
        r = await c.post("/oauth/token", auth=httpx.BasicAuth(CLIENT, "wrong"), data={
            "grant_type": "refresh_token", "refresh_token": issued["refresh_token"],
        })
        assert r.status_code == 401
        assert (await refresh(c, issued["refresh_token"])).status_code == 200


async def test_denial_state_and_consent_csrf_session_expiry(oauth_app):
    async with connected(oauth_app) as c:
        await login(c)
        r = await c.get("/oauth/authorize", params=authorization())
        nonce = consent_nonce(r)
        for fields in ({"decision": "allow"}, {"consent_token": "forged", "decision": "allow"}):
            assert (await c.post("/oauth/authorize", data=fields)).status_code == 400
        r = await c.post("/oauth/authorize", headers={"Origin": "https://attacker.example"},
                         data={"consent_token": nonce, "decision": "allow"})
        assert r.status_code == 403
        saved_cookies = c.cookies
        c.cookies = httpx.Cookies()
        assert (await c.post("/oauth/authorize", data={"consent_token": nonce, "decision": "allow"})).status_code == 403
        c.cookies = saved_cookies
        denied = await c.post("/oauth/authorize", data={"consent_token": nonce, "decision": "deny"})
        assert denied.status_code == 302
        assert query(denied)["error"] == "access_denied" and query(denied)["state"] == STATE
        assert "code" not in query(denied)
        assert (await c.post("/oauth/authorize", data={"consent_token": nonce, "decision": "allow"})).status_code == 400
        with oauth_app.state.db.transaction() as db:
            assert db.execute("SELECT COUNT(*) FROM dot_oauth_codes").fetchone()[0] == 0
        nonce = consent_nonce(await c.get("/oauth/authorize", params=authorization()))
        with oauth_app.state.db.transaction() as db:
            db.execute("UPDATE dot_oauth_requests SET expires_at=?", (iso(now_dt() - timedelta(seconds=1)),))
        assert (await c.post("/oauth/authorize", data={"consent_token": nonce, "decision": "allow"})).status_code == 400


@pytest.mark.parametrize("state", [None, ""])
async def test_omitted_and_empty_state_preserved(oauth_app, state):
    async with connected(oauth_app) as c:
        await login(c)
        params = authorization(state=state)
        if state is None:
            del params["state"]
        nonce = consent_nonce(await c.get("/oauth/authorize", params=params))
        r = await c.post("/oauth/authorize", data={"consent_token": nonce, "decision": "deny"})
        if state is None:
            assert "state" not in query(r)
        else:
            assert query(r)["state"] == ""


async def test_grant_resource_scope_and_error_contracts(oauth_app):
    async with connected(oauth_app) as c:
        for changes, error in (({"response_type": "token"}, "unsupported_response_type"),
                               ({"scope": "admin"}, "invalid_scope"),
                               ({"scope": "dot.create_task"}, "invalid_scope"),
                               ({"resource": BASE + "/mcp/agent"}, "invalid_target")):
            r = await c.get("/oauth/authorize", params=authorization(**changes))
            assert query(r)["error"] == error and query(r)["state"] == STATE
        code = await issue_code(c)
        assert (await exchange(c, code, resource=BASE + "/mcp/agent")).json()["error"] == "invalid_target"
        assert (await exchange(c, code, code_verifier="")).json()["error"] == "invalid_request"
        issued = (await exchange(c, code)).json()
        assert (await refresh(c, issued["refresh_token"], scope="admin")).json()["error"] == "invalid_scope"
        for fields, error in (({"grant_type": "password"}, "unsupported_grant_type"),
                              ({"grant_type": "refresh_token"}, "invalid_request")):
            r = await c.post("/oauth/token", auth=httpx.BasicAuth(CLIENT, SECRET), data=fields)
            assert r.status_code == 400 and r.json()["error"] == error
        for body, content_type in (("{}", "application/json"),
                                   ("grant_type=refresh_token&grant_type=authorization_code", "application/x-www-form-urlencoded"),
                                   ("x=" + "a" * 17000, "application/x-www-form-urlencoded")):
            r = await c.post("/oauth/token", content=body, headers={"Content-Type": content_type})
            assert r.status_code == 400 and r.json()["error"] == "invalid_request"


async def test_create_task_scope_requires_explicit_oauth_consent_and_survives_refresh(oauth_app):
    async with connected(oauth_app) as c:
        oauth_app.state.engine.grant_dot_project("agent-todo")
        task_args = {"title": "OAuth Dot task", "description": "This is a complete request.",
                     "repo": "agent-todo"}
        readonly = await tokens(c)
        readonly_tools = await rpc(c, readonly["access_token"], method="tools/list")
        readonly_tool_names = {tool["name"] for tool in readonly_tools.json()["result"]["tools"]}
        assert "create_task" in readonly_tool_names
        assert {"get_task_detail", "get_task_event", "search_tasks"} <= readonly_tool_names
        denied = await rpc(c, readonly["access_token"], method="tools/call",
                           params={"name": "create_task", "arguments": task_args})
        assert denied.status_code == 403
        assert denied.headers["www-authenticate"] == (
            'Bearer error="insufficient_scope", scope="dot.create_task"')
        assert denied.json()["error"]["message"].startswith("OAuth scope dot.create_task is required")
        assert oauth_app.state.db.list_tasks() == []

        expanded = await tokens(c, scope="dot.create_task dot.read")
        assert expanded["scope"] == "dot.read dot.create_task"
        expanded_tools = await rpc(c, expanded["access_token"], method="tools/list")
        assert "create_task" in {tool["name"] for tool in expanded_tools.json()["result"]["tools"]}
        result = await rpc(c, expanded["access_token"], method="tools/call",
                           params={"name": "create_task", "arguments": task_args})
        assert result.json()["result"]["structuredContent"]["created_by"] == "dot"
        assert result.json()["result"]["structuredContent"]["status"] == "queued"
        with oauth_app.state.db.transaction() as db:
            grant = db.execute("SELECT scope FROM dot_oauth_requests ORDER BY created_at DESC LIMIT 1").fetchone()
            assert grant["scope"] == "dot.read dot.create_task"

        rotated = await refresh(c, expanded["refresh_token"])
        assert rotated.json()["scope"] == "dot.read dot.create_task"
        narrowed = await refresh(c, rotated.json()["refresh_token"], scope="dot.read")
        assert narrowed.json()["scope"] == "dot.read"
        narrowed_create = await rpc(c, narrowed.json()["access_token"], method="tools/call",
                                    params={"name": "create_task", "arguments": {
                                        **task_args, "title": "Narrowed token task"}})
        assert narrowed_create.status_code == 403
        assert narrowed_create.headers["www-authenticate"] == (
            'Bearer error="insufficient_scope", scope="dot.create_task"')
        assert "dot.create_task is required" in narrowed_create.json()["error"]["message"]


async def test_task_creation_consent_explains_publish_permission_in_chinese(oauth_app):
    async with connected(oauth_app) as c:
        await login(c)
        response = await c.get("/oauth/authorize", params=authorization(scope="dot.read dot.create_task"))
        assert response.status_code == 200
        assert "发布任务" in response.text
        assert "在已授权的 agent-todo 与 rss-pipeline 项目中创建任务" in response.text
        assert "无工作区写入或管理员权限" in response.text


async def test_access_expiry_revocation_refresh_expiry_and_type_separation(oauth_app):
    async with connected(oauth_app) as c:
        issued = await tokens(c)
        assert (await rpc(c, issued["refresh_token"])).status_code == 401
        assert (await refresh(c, issued["access_token"])).json()["error"] == "invalid_grant"
        assert (await rpc(c, issued["access_token"])).status_code == 200
        with oauth_app.state.db.transaction() as db:
            db.execute("UPDATE dot_oauth_tokens SET expires_at=?", (iso(now_dt() - timedelta(seconds=1)),))
        assert (await rpc(c, issued["access_token"])).status_code == 401
        # Access expiry alone permits a still-valid refresh grant.
        issued = (await refresh(c, issued["refresh_token"])).json()
        assert (await rpc(c, issued["access_token"])).status_code == 200
        DotOAuthStore(oauth_app.state.db, oauth_app.state.settings).revoke(issued["access_token"])
        assert (await rpc(c, issued["access_token"])).status_code == 401
        assert (await refresh(c, issued["refresh_token"])).json()["error"] == "invalid_grant"
        issued = await tokens(c)
        with oauth_app.state.db.transaction() as db:
            db.execute("UPDATE dot_oauth_tokens SET refresh_expires_at=?", (iso(now_dt() - timedelta(seconds=1)),))
        assert (await refresh(c, issued["refresh_token"])).json()["error"] == "invalid_grant"


async def test_same_principal_project_isolation_and_legacy_static_path(oauth_app):
    engine = oauth_app.state.engine
    public = engine.create_task(TaskCreate(title="public advice", repo="public"))
    private = engine.create_task(TaskCreate(title="private advice", repo="private"))
    async with connected(oauth_app) as c:
        issued = await tokens(c)
        access = issued["access_token"]
        for bearer in ("dot-static", access):
            assert (await rpc(c, bearer)).status_code == 200
            r = await rpc(c, bearer, method="tools/call", params={"name": "get_task_detail", "arguments": {"task_id": public["id"]}})
            assert r.json()["error"]["message"] == "not_found"
        engine.grant_dot_project("public")
        for bearer in ("dot-static", access):
            r = await rpc(c, bearer, method="tools/call", params={"name": "get_task_detail", "arguments": {"task_id": public["id"]}})
            assert r.json()["result"]["structuredContent"]["task"]["id"] == public["id"]
            r = await rpc(c, bearer, method="tools/call", params={"name": "get_task_detail", "arguments": {"task_id": private["id"]}})
            assert r.json()["error"]["message"] == "not_found"
        engine.grant_dot_project("public", False)
        r = await rpc(c, access, method="tools/call", params={"name": "get_task_detail", "arguments": {"task_id": public["id"]}})
        assert r.json()["error"]["message"] == "not_found"
        for path in ("/mcp/muse", "/mcp/agent"):
            assert (await rpc(c, access, path=path)).status_code == 401
        for path in ("/api/ui/overview", "/api/auth/me"):
            c.cookies.clear()
            assert (await c.get(path, headers={"Authorization": "Bearer " + access})).status_code == 401
        assert (await c.post("/api/workers/heartbeat", headers={"Authorization": "Bearer " + access}, json={})).status_code == 401
        for bearer in ("adm", "muse-tok", "agent-tok", "work-tok", SECRET):
            assert (await rpc(c, bearer)).status_code == 401


async def test_grants_survive_restart_and_configuration_binding(oauth_app, oauth_settings):
    async with connected(oauth_app) as c:
        code = await issue_code(c)
    restarted = create_app(oauth_settings)
    try:
        async with connected(restarted) as c:
            issued = (await exchange(c, code)).json()
            assert (await rpc(c, issued["access_token"])).status_code == 200
            for changes in ({"dot_principal_id": "another-principal", "dot_worker_id": "another-dot"},
                            {"hub_public_url": "https://other.example"}, {"dot_oauth_client_id": "another-client"},
                            {"dot_oauth_client_id": "", "dot_oauth_client_secret": "", "dot_oauth_redirect_uris": ""}):
                changed = create_app(Settings(**{**oauth_settings.model_dump(), **changes}, _env_file=None))
                try:
                    async with connected(changed) as other:
                        assert (await rpc(other, issued["access_token"])).status_code == 401
                        assert (await rpc(other, "dot-static")).status_code == 200
                finally:
                    changed.state.db.close()
            assert (await refresh(c, issued["refresh_token"])).status_code == 200
    finally:
        restarted.state.db.close()


async def test_code_and_refresh_consumption_are_atomic_across_connections(oauth_app, oauth_settings):
    async with connected(oauth_app) as c:
        code = await issue_code(c)
        db2 = Database(oauth_settings.db_path)
        try:
            stores = [DotOAuthStore(db, oauth_settings) for db in (oauth_app.state.db, db2)]
            exchanged = await asyncio.gather(*(asyncio.to_thread(s.exchange, code, REDIRECT, VERIFIER) for s in stores))
            assert sum(result is not None for result in exchanged) == 1
            issued = next(result for result in exchanged if result is not None)
            # The second valid redemption signals replay and retires its family.
            assert not stores[0].valid_access(issued["access_token"])
            code = await issue_code(c)
            issued = stores[0].exchange(code, REDIRECT, VERIFIER)
            assert issued is not None
            rotated = await asyncio.gather(*(asyncio.to_thread(s.refresh, issued["refresh_token"]) for s in stores))
            assert sum(result is not None for result in rotated) == 1
            pair = next(result for result in rotated if result is not None)
            assert not stores[0].valid_access(pair["access_token"])
        finally:
            db2.close()


def test_existing_database_adds_oauth_tables_without_changing_dot_data(oauth_app, oauth_settings):
    engine = oauth_app.state.engine
    task = engine.create_task(TaskCreate(title="existing task", repo="existing"))
    engine.grant_dot_project("existing")
    # A synthetic pre-OAuth DB: all prior Hub/Dot records, none of the new tables.
    with oauth_app.state.db.transaction() as db:
        for table in ("dot_oauth_requests", "dot_oauth_codes", "dot_oauth_tokens"):
            db.execute("DROP TABLE " + table)
    migrated = Database(oauth_settings.db_path)
    try:
        assert migrated.get_task(task["id"]) == task
        with migrated.transaction() as db:
            assert db.execute("SELECT project_key FROM dot_project_grants WHERE enabled=1").fetchone()[0] == "existing"
            for table in ("dot_oauth_requests", "dot_oauth_codes", "dot_oauth_tokens"):
                assert db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0] == 0
    finally:
        migrated.close()


async def test_form_encoded_basic_credentials(oauth_settings):
    # RFC 6749 basic credentials must work even with reserved characters.
    client, secret = "dot + client:测试", "secret + : / 测试"
    app = create_app(Settings(**{**oauth_settings.model_dump(), "dot_oauth_client_id": client,
                                "dot_oauth_client_secret": secret}, _env_file=None))
    try:
        async with connected(app) as c:
            code = await issue_code(c, client_id=client)
            credentials = base64.b64encode((quote_plus(client) + ":" + quote_plus(secret)).encode()).decode()
            r = await c.post("/oauth/token", headers={"Authorization": "Basic " + credentials}, data={
                "grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT, "code_verifier": VERIFIER,
            })
            assert r.status_code == 200, r.text
    finally:
        app.state.db.close()


@pytest.mark.parametrize("field", ["dot_oauth_client_id", "dot_oauth_client_secret", "dot_oauth_redirect_uris"])
def test_partial_oauth_config_names_missing_variable(oauth_settings, field):
    with pytest.raises(ValidationError, match=field.upper()) as exc:
        Settings(**{**oauth_settings.model_dump(), field: ""}, _env_file=None)
    assert SECRET not in str(exc.value)


@pytest.mark.parametrize("uris", ["https://example.com/#fragment", "http://example.com/", "relative", REDIRECT + ",",
                                 REDIRECT + "," + REDIRECT, "https://user:pass@example.com/", "https://*.example.com/callback"])
def test_invalid_redirect_config_rejected(oauth_settings, uris):
    with pytest.raises(ValidationError, match="DOT_OAUTH_REDIRECT_URIS"):
        Settings(**{**oauth_settings.model_dump(), "dot_oauth_redirect_uris": uris}, _env_file=None)


def test_oauth_env_parsing_public_origin_and_independent_secret(oauth_settings, monkeypatch):
    monkeypatch.setenv("DOT_OAUTH_CLIENT_ID", CLIENT)
    monkeypatch.setenv("DOT_OAUTH_CLIENT_SECRET", SECRET)
    monkeypatch.setenv("DOT_OAUTH_REDIRECT_URIS", REDIRECT + ", https://client.example/other")
    args = {key: value for key, value in oauth_settings.model_dump().items() if not key.startswith("dot_oauth_")}
    s = Settings(**args, _env_file=None)
    assert s.dot_oauth_enabled
    assert s.parsed_dot_oauth_redirect_uris() == [REDIRECT, "https://client.example/other"]
    for secret in ("adm", "muse-tok", "agent-tok", "work-tok", "dot-static"):
        with pytest.raises(ValidationError, match="independent credential"):
            Settings(**{**oauth_settings.model_dump(), "dot_oauth_client_secret": secret}, _env_file=None)
    for base in ("/relative", "https://hub.example/#", "https://hub.example/?query=yes", 'https://hub.example/"'):
        with pytest.raises(ValidationError, match="HUB_PUBLIC_URL"):
            Settings(**{**oauth_settings.model_dump(), "hub_public_url": base}, _env_file=None)


async def test_oauth_routes_disabled_for_static_only_or_dot_off(settings):
    for changes in ({}, {"dot_enabled": True, "dot_mcp_token": "dot-static"}):
        app = create_app(Settings(**{**settings.model_dump(), **changes}, _env_file=None))
        try:
            async with connected(app) as c:
                for path in ("/.well-known/oauth-authorization-server", "/.well-known/oauth-protected-resource",
                             "/oauth/authorize", "/oauth/login"):
                    assert (await c.get(path)).status_code == 404
                assert (await c.post("/oauth/token", data={})).status_code == 404
                if changes:
                    assert (await rpc(c, "dot-static")).status_code == 200
        finally:
            app.state.db.close()
