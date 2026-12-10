# Dot OAuth for a ChatGPT custom connector

Dot accepts the existing independent `DOT_MCP_TOKEN` or an opaque OAuth access
token at `/mcp/dot`. Both authenticate the same configured `dot_principal_id`
and retain the existing project grants and readonly adviser tools. Project
access is denied until an administrator grants it. OAuth adds no tool or
repository write permission; local event delivery remains local.

## Configuration and ChatGPT setup

Wally generates the deployment client ID and secret and writes the production
environment. This change does not generate credentials or update production
`.env`. Configure these variables together:

```dotenv
DOT_ENABLED=true
DOT_MCP_TOKEN=<independent-static-token>
DOT_OAUTH_CLIENT_ID=<deployment-client-id>
DOT_OAUTH_CLIENT_SECRET=<independent-deployment-client-secret>
DOT_OAUTH_REDIRECT_URIS=https://chatgpt.com/connector/oauth/TG5TrB8nFcIF
HUB_PUBLIC_URL=https://your-hub.example
COOKIE_SECURE=true
```

The callback above is **an example from the initial connector setup**, not a
default. Copy the callback shown by the actual ChatGPT custom client. Multiple
callbacks are comma-separated. Each authorization request and code exchange
must use an exact registered URI, including its path, query and trailing slash.
Wildcards, fragments and credentials in URLs are rejected. HTTPS is required;
HTTP loopback URLs are allowed for isolated local testing.

In ChatGPT, choose OAuth for the connector URL
`https://your-hub.example/mcp/dot` and enter the configured client ID and secret.
The advertised token authentication method is `client_secret_basic` (HTTP
Basic with form-encoded ID and secret, RFC 6749 §2.3.1). The server does not
advertise or accept `client_secret_post`, public clients or dynamic client
registration (DCR). All three `DOT_OAUTH_*` values must be present when any is
configured and Dot is enabled; startup errors name the missing variables.
Leaving all three empty preserves the static Bearer setup. `DOT_ENABLED=false`
disables both Dot and its OAuth routes.

Expose these routes through the same HTTPS proxy as the Hub, preserving request
bodies, `Authorization`, cookies, redirects and `WWW-Authenticate`:

- `GET /.well-known/oauth-authorization-server`
- `GET /.well-known/oauth-protected-resource` (also available at
  `/.well-known/oauth-protected-resource/mcp/dot`)
- `GET /oauth/authorize`, `GET /oauth/login`, `POST /oauth/authorize`
- `POST /oauth/token`, `POST /mcp/dot`
- Existing `/api/auth/login` and `/static/` assets used by the login page

Discovery uses `HUB_PUBLIC_URL`, never an untrusted `Host` or forwarded header.
It must match the public Hub URL. Unauthenticated MCP requests return 401 with
a `resource_metadata` challenge when OAuth is configured.

## Authorization and credential lifecycle

Authorization code requests require `response_type=code`, the registered
`client_id` and `redirect_uri`, and a PKCE `code_challenge` with method `S256`.
The sole scope is `dot.read` (also the default). MCP's `resource` parameter is
supported at authorization and token exchange; when supplied it must exactly
equal the public `/mcp/dot` URL. All grants are bound to that resource even
when the parameter is omitted.

The administrator logs in through the existing Hub login API and session
cookie, then explicitly allows or denies the request on a minimal consent
page. Signing in does not grant access by itself. The one-use consent form is
bound to that session and expires after 10 minutes; the page prevents framing
and cross-origin referrers. A denied request returns `error=access_denied` to
the registered callback. `state`, including an empty value, is returned
unchanged. Invalid client IDs and unregistered callbacks fail locally without
redirecting the browser to an untrusted URL.

Authorization codes expire after 10 minutes and can be exchanged once. Access
tokens last one hour. Refresh tokens last 30 days and rotate on every use:
the previous refresh **and access token** are retired atomically. The new pair
receives fresh TTLs. Reuse of a spent authorization code or rotated refresh
token also revokes every access/refresh descendant from that grant, following
OAuth's replay-detection guidance. A wrong client secret or PKCE verifier
cannot exchange a code. Token responses use `Cache-Control: no-store` and
`Pragma: no-cache`.

SQLite stores SHA-256 hashes of consent nonces, session bindings, authorization
codes, access tokens and refresh tokens; it never stores these credentials in
plaintext. Every OAuth MCP request checks the database for expiry, revocation,
client, principal and resource bindings. Records survive Hub restarts. The
`dot_oauth_tokens.revoked_at` field revokes a pair immediately, including its
refresh grant (`DotOAuthStore.revoke()` is the internal maintenance primitive;
there is no new public revocation/admin API). Existing project revocation
continues to take effect on each tool call. Disabling OAuth invalidates its
credentials while leaving the configured static Bearer path available.

## Scripted verification

Run the isolated ASGI end-to-end test using temporary SQLite storage and
synthetic credentials; it performs discovery, actual Hub session login,
consent, S256 code exchange, MCP `initialize`, and refresh rotation:

```bash
uv sync --extra dev
uv run pytest -v tests/test_dot_oauth.py
uv run pytest -v tests/test_dot.py
uv run pytest -v
```

The optional browser smoke test runs a temporary Hub and a callback on two
different loopback origins. It checks the actual login script, allow/deny form
redirects, CSP/referrer behavior, token exchange and mobile/desktop overflow:

```bash
uv run --with playwright python tests/browser_dot_oauth.py --output-dir /tmp/dot-oauth-check
```

Install Chromium with `uv run --with playwright playwright install chromium`
if needed. Keep browser logs and screenshots outside the repository.

The tests also cover missing/invalid PKCE, wrong verifier, unregistered or
changed callbacks, unknown client, wrong secret, expired/replayed codes,
consent CSRF/session checks, denial, access expiry/revocation, refresh expiry
and replay, restart persistence, credential isolation and legacy static
Bearer access. They exercise concurrent code exchanges and refreshes over
separate SQLite connections to verify that each grant is consumed only once.

These tests use an in-process Hub and do not claim a live ChatGPT connection
or production deployment. After deployment, Wally verifies public discovery
and completes the actual ChatGPT login and consent flow with the registered
callback.

Protocol references: [OAuth 2.0 (RFC 6749)](https://www.rfc-editor.org/rfc/rfc6749),
[PKCE (RFC 7636)](https://www.rfc-editor.org/rfc/rfc7636),
[authorization server metadata (RFC 8414)](https://www.rfc-editor.org/rfc/rfc8414),
[protected resource metadata (RFC 9728)](https://www.rfc-editor.org/rfc/rfc9728),
and [MCP authorization](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization).

## Assigning readonly advice

Muse can use `create_task(title="Review the architecture", repo="agent-todo",
workflow_type="adviser")`. This preset has one `advice` stage, defaults to Dot,
keeps `readonly` permission and requires an `approved` or `changes_requested`
verdict. `executor="dot"` is optional. The dashboard also offers **只读咨询（Dot）**.
Use this preset for independent advice without a development stage. Existing
`dev_review` tasks can instead route their readonly review with
`stage_overrides={"review": {"executor": "dot"}}`. Setting `executor="dot"` on
`simple` is rejected because its first stage writes to the workspace.

An administrator must explicitly grant each project through the existing
protected API, for example `PUT /api/ui/dot/projects/agent-todo` and
`PUT /api/ui/dot/projects/rss-pipeline`, with `Authorization: Bearer <admin-token>`
and body `{"enabled":true}`. Grants are persisted in `dot_project_grants` for
`DOT_PRINCIPAL_ID` (default `dot`). `_none` is a separate grant for tasks with no
repo. OAuth consent does not grant projects. Setting `enabled` to false revokes
the project's subscriptions and prevents task reads, dispatch and fetch. These
DB grants apply immediately; they require no environment change or restart.

Dot calls `list_assigned_tasks` to renew local `task.assigned` and `task.resumed`
subscriptions for its currently granted projects and prepare an eligible
dispatch. ChatGPT does not need the experimental `events/subscribe` extension.
This control-plane operation has `readOnlyHint=false`; it does not claim work
or grant access. `DOT_SUBSCRIPTION_SECONDS` defaults to 3600. Each poll renews the
expiry, including after a long disconnected period; clients using the explicit
Events extension can still subscribe/unsubscribe themselves. A subsequent poll
is an explicit renewal. Changing the configured TTL requires a Hub restart.
Only local delivery is supported; this does not add a webhook or proactive
ChatGPT wake-up mechanism.

`list_assigned_tasks` returns task and dispatch IDs. Dot passes both to
`fetch_assigned_task`, then submits its own report and verdict with
`submit_stage_result` using the returned `dispatch_id` as `attempt_id`. Fetch
changes `queued` to `running`; an `approved` verdict changes it to `in_review`
for human acceptance. A `changes_requested` verdict on the standalone advice
stage blocks it for a human retry/reassignment decision. Project grant, active subscription, dependency, capability
and readonly stage checks still apply. Dispatch is serialized to one active
Dot assignment. Do not pin worker capabilities such as `server-ops` or `macos`
on a Dot task; Dot's capabilities are `dot`, `adviser`, `readonly`.

Authenticated requests to `/mcp/dot` record `last_seen_at` and the latest
`MCP/OAuth` or `MCP/Bearer` access method on the Dot node. The dashboard shows
**最近活跃** or **未连接** and excludes MCP nodes from worker online/version
comparison counts. This does not populate `last_heartbeat_at` or invent a
worker version. The existing API `online`/`liveness_until` fields retain their
subscription-readiness meaning for push nodes; they are not daemon heartbeats.
The schema additions and new preset take effect on the next ordinary Hub
update/restart; existing task plans remain frozen.
