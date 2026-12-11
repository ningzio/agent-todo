"""Small OAuth pages using the dashboard's existing form and type styles."""
from html import escape
import secrets
from urllib.parse import urlsplit

from fastapi.responses import HTMLResponse

CACHE_HEADERS = {"Cache-Control": "no-store", "Pragma": "no-cache"}

THEME_SCRIPT = """
let savedTheme;
try { savedTheme = localStorage.getItem('agenthub-theme'); } catch {}
document.documentElement.dataset.theme = ['light', 'dark'].includes(savedTheme)
  ? savedTheme : matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
"""

LOGIN_SCRIPT = """
const form = document.querySelector('form');
const token = document.getElementById('token');
const error = document.getElementById('login-error');
token.addEventListener('input', () => {
  token.removeAttribute('aria-invalid');
  error.hidden = true;
  error.textContent = '';
});
form.addEventListener('submit', async event => {
  event.preventDefault();
  const button = form.querySelector('button');
  const submittedToken = token.value;
  button.disabled = true;
  button.textContent = '正在登录…';
  error.hidden = true;
  token.removeAttribute('aria-invalid');
  try {
    const response = await fetch('/api/auth/login', {
      method: 'POST', credentials: 'same-origin',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({token: submittedToken})
    });
    if (response.ok) { window.location.replace(form.dataset.returnUrl); return; }
    if (token.value !== submittedToken) return;
    if (response.status === 401) token.setAttribute('aria-invalid', 'true');
    error.textContent = response.status === 401
      ? '管理令牌无效，请重新输入。' : '登录服务暂时不可用，请稍后重试。';
    error.hidden = false;
    token.focus();
  } catch {
    if (token.value === submittedToken) {
      error.textContent = '网络连接失败，请检查连接后重试。';
      error.hidden = false;
    }
  } finally {
    button.disabled = false;
    button.textContent = '登录并继续';
  }
});
"""


def page(title: str, body: str, *, script: str = "", callback_origin: str = "") -> HTMLResponse:
    nonce = secrets.token_urlsafe(24)
    headers = {
        # no-referrer turns a browser form POST's Origin into "null". Keep
        # same-origin form submissions verifiable while hiding cross-origin referrers.
        **CACHE_HEADERS, "Referrer-Policy": "same-origin", "X-Frame-Options": "DENY",
        "Content-Security-Policy": (
            f"default-src 'none'; style-src 'self' 'nonce-{nonce}'; font-src 'self'; "
            f"script-src 'nonce-{nonce}'; connect-src 'self'; "
            # Chromium also applies form-action to the POST's redirect chain.
            # Allow the registered callback origin so the OAuth 302 can finish.
            f"form-action 'self' {callback_origin}; base-uri 'none'; frame-ancestors 'none'"
        ),
    }
    return HTMLResponse(f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>{escape(title)} · AgentHub</title>
<script nonce="{nonce}">{THEME_SCRIPT}</script>
<link rel="stylesheet" href="/static/dashboard.css">
<style nonce="{nonce}">
.oauth-details {{ margin: 0 0 var(--space-6); font-size: var(--text-sm); }}
.oauth-details dt {{ color: var(--muted); margin-top: var(--space-4); }}
.oauth-details dd {{ margin: 4px 0 0; overflow-wrap: anywhere; }}
</style></head><body><main class="login-page">
<div class="brand"><span class="brand-name">AgentHub</span></div>
<section class="login-panel" aria-labelledby="oauth-title">
<h1 id="oauth-title">{escape(title)}</h1>{body}</section>
<p class="login-note">Dot adviser · 访问授权</p></main>
<script nonce="{nonce}">{script}</script></body></html>""", headers=headers)


def login_page(return_url: str) -> HTMLResponse:
    return page("登录以授权 Dot", f"""
<p>使用 Hub 管理员会话继续。登录后可查看权限并决定是否同意。</p>
<form data-return-url="{escape(return_url, quote=True)}">
<label class="field" for="token">管理令牌
<input id="token" type="password" autocomplete="current-password" required
 autofocus aria-describedby="login-error"></label>
<p id="login-error" class="form-error" role="alert" hidden></p>
<button class="btn btn-primary" type="submit">登录并继续</button>
</form><noscript><p>请启用 JavaScript 后登录。</p></noscript>""", script=LOGIN_SCRIPT)


def consent_page(client_id: str, redirect_uri: str, scope: str, nonce: str) -> HTMLResponse:
    callback = urlsplit(redirect_uri)
    requested_scopes = scope.split()
    permissions = ["读取已授权项目；认领咨询任务、报告进度并提交结论。"]
    if "dot.create_task" in requested_scopes:
        permissions.append("发布任务：可在已授权的 agent-todo 与 rss-pipeline 项目中创建任务。")
    return page("允许 Dot 访问？", f"""
<p>申请方为 Dot adviser。</p>
<dl class="oauth-details">
<dt>申请方标识</dt><dd>{escape(client_id)}</dd>
<dt>权限</dt><dd>{escape(" ".join(permissions))}</dd>
<dt>限制</dt><dd>无工作区写入或管理员权限。</dd>
<dt>Scope</dt><dd>{escape(scope)}</dd>
<dt>回调地址</dt><dd>{escape(redirect_uri)}</dd>
</dl>
<form method="post" action="/oauth/authorize">
<input type="hidden" name="consent_token" value="{escape(nonce, quote=True)}">
<button class="btn" type="submit" name="decision" value="deny">拒绝</button>
<button class="btn btn-primary" type="submit" name="decision" value="allow">同意访问</button>
</form>""", callback_origin=f"{callback.scheme}://{callback.netloc}")
