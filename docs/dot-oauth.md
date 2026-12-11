# Dot OAuth for a ChatGPT custom connector

Dot accepts the existing independent `DOT_MCP_TOKEN` or an opaque OAuth access
token at `/mcp/dot`. Both authenticate the same configured `dot_principal_id`
and retain the existing project grants. Dot can create tasks only in granted
`agent-todo` and `rss-pipeline` projects. This does not grant workspace writes:
TaskEngine still rejects routing Dot to a writable stage. MCP Events callbacks
carry task references only.

`create_task` requires a nonblank title and description and accepts either
`repo` or `project_key`, an optional configured `workflow_type` (default
`simple`), priority `P1` or `P2` (default `P2`), and optional executor or
stage overrides. `P0` is rejected. Created tasks record `created_by=dot` and
the `created` event actor as `dot`; the dashboard task detail shows the source.
Repeated requests with the same project, trimmed title and description, and
the same workflow, priority, executor and stage overrides return the existing
task ID and current status. This normalized request hash is stored in the Hub
database so deduplication survives restarts.

## Configuration and ChatGPT setup

Wally generates the deployment client ID and secret and writes the production
environment. This change does not generate credentials or update production
`.env`. Configure these variables together:

```dotenv
DOT_ENABLED=true
DOT_MCP_TOKEN=<independent-static-token>
DOT_WEBHOOK_ENCRYPTION_KEY=<optional-stable-encryption-key-at-least-32-characters>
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

`DOT_WEBHOOK_ENCRYPTION_KEY` is optional. When set, keep it stable across Hub
restarts and use at least 32 characters. If omitted, the Hub derives the
encryption key from `DOT_MCP_TOKEN`. SQLite stores MCP Events callback URLs and
signing secrets as AES-GCM ciphertext. The setting is independent of the
ChatGPT-provided `whsec_` signing secret.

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
`dot.read` is the default OAuth scope. To create tasks, the client must request
both `dot.read dot.create_task`; the administrator consent page lists the
requested scope and its task-creation capability. Existing read-only grants do
not gain creation rights. Refresh keeps the granted scopes, or may narrow them.
MCP's `resource` parameter is supported at authorization and token exchange;
when supplied it must exactly equal the public `/mcp/dot` URL. All grants are
bound to that resource even when the parameter is omitted.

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

## MCP Events webhooks

The endpoint advertises `task.assigned`, `task.resumed` and
`task.review_ready` with `delivery: ["webhook"]`. ChatGPT supplies the callback
URL and `whsec_` signing secret in `events/subscribe`. The Hub requires HTTPS,
validates that every resolved destination address is public at connection time,
pins the connection to a validated address, preserves hostname TLS verification
and refuses redirects. The Hub signs a fresh verification challenge and
requires a matching 2xx JSON response before activating a callback. Successful
verification is cached by principal and callback URL for five minutes.

Event requests use Standard Webhooks headers. The signature covers
`webhook-id.webhook-timestamp.` followed by the exact JSON body bytes. Each
event contains only its name and task, dispatch or review-entry references.
Dot must call `list_assigned_tasks` and `fetch_assigned_task` to read the
authorized task. The outbox preserves `eventId` across retries, backs off from
five seconds up to one hour, and stops after six attempts. HTTP 410 and 413,
other permanent 4xx responses, callback verification failures and non-public
destinations are not retried. Delivery status and categorized failure reasons
are stored in the outbox and task event history. Delivery errors do not change
the task status.

The MCP Events unsubscribe form includes the event name, project arguments and
callback URL. The older subscription-ID form remains accepted for compatibility.

## Scripted verification

Run the isolated ASGI end-to-end test using temporary SQLite storage and
synthetic credentials; it performs discovery, actual Hub session login,
consent, S256 code exchange, MCP `initialize`, and refresh rotation:

```bash
uv sync --extra dev
uv run pytest -v tests/test_dot_oauth.py
uv run pytest -v tests/test_dot.py
uv run pytest -v tests/test_dot.py -k webhook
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
