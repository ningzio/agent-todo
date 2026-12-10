"""Real-browser OAuth smoke test against two isolated loopback origins.

uv run --with playwright python tests/browser_dot_oauth.py --output-dir <scratch>
The callback must use a different origin to catch CSP and referrer regressions.
"""
from __future__ import annotations

import argparse
import base64
import json
import socket
import tempfile
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

import uvicorn
from playwright.sync_api import expect, sync_playwright

from server.config import Settings
from server.main import create_app

VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
CLIENT, SECRET = "browser-dot-client", "synthetic-browser-client-secret"
BASIC = "Basic " + base64.b64encode(f"{CLIENT}:{SECRET}".encode()).decode()


class Callback(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"<!doctype html><title>Test callback</title><p>Callback received.</p>"
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        # Do not log authorization codes in callback query strings.
        pass


class ReadyServer(uvicorn.Server):
    async def startup(self, sockets=None):
        await super().startup(sockets)
        self.ready.set()


@contextmanager
def local_hub():
    callback = ThreadingHTTPServer(("127.0.0.1", 0), Callback)
    callback_thread = threading.Thread(target=callback.serve_forever, daemon=True)
    callback_thread.start()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    base = f"http://127.0.0.1:{listener.getsockname()[1]}"
    redirect = f"http://127.0.0.1:{callback.server_port}/callback"
    with tempfile.TemporaryDirectory(prefix="dot-oauth-browser-") as temp:
        settings = Settings(
            db_path=str(Path(temp) / "hub.db"), attachment_root=str(Path(temp) / "attachments"),
            admin_token="synthetic-browser-admin", muse_mcp_token="synthetic-browser-muse",
            agent_mcp_token="synthetic-browser-agent", worker_token="synthetic-browser-worker",
            dot_enabled=True, dot_mcp_token="synthetic-browser-static", dot_oauth_client_id=CLIENT,
            dot_oauth_client_secret=SECRET, dot_oauth_redirect_uris=redirect, hub_public_url=base,
            cookie_secure=False, run_background_loop=False, _env_file=None,
        )
        app = create_app(settings)
        server = ReadyServer(uvicorn.Config(app, log_level="error", access_log=False))
        server.ready = threading.Event()
        hub_thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        hub_thread.start()
        try:
            assert server.ready.wait(10) and server.started, "Test Hub did not start"
            yield base, redirect
        finally:
            server.should_exit = True
            hub_thread.join(timeout=10)
            callback.shutdown()
            callback.server_close()
            callback_thread.join(timeout=10)
            listener.close()
            app.state.db.close()


def main(output: Path):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with local_hub() as (base, redirect), sync_playwright() as p:
        browser = p.chromium.launch()
        try:
            for width in (1440, 390):
                context = browser.new_context(viewport={"width": width, "height": 900})
                page = context.new_page()
                page.set_default_timeout(10000)
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.on("console", lambda message: errors.append(message.text)
                        if message.type == "error" and "Content Security Policy" in message.text else None)
                auth_url = base + "/oauth/authorize?" + urlencode({
                    "client_id": CLIENT, "redirect_uri": redirect, "response_type": "code",
                    "code_challenge": CHALLENGE, "code_challenge_method": "S256", "state": "browser-state",
                    "resource": base + "/mcp/dot", "scope": "dot.read",
                })
                metadata = context.request.get(base + "/.well-known/oauth-authorization-server")
                assert metadata.status == 200
                assert metadata.json()["issuer"] == base
                page.goto(auth_url)
                expect(page.get_by_role("heading", name="登录以授权 Dot")).to_be_visible()
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                page.screenshot(path=str(output / f"oauth-login-{width}.png"), full_page=True)
                page.get_by_label("管理令牌").fill("wrong-token")
                page.get_by_role("button", name="登录并继续").click()
                expect(page.get_by_role("alert")).to_have_text("管理令牌无效，请重新输入。")
                page.get_by_label("管理令牌").fill("synthetic-browser-admin")
                page.get_by_role("button", name="登录并继续").click()
                expect(page.get_by_role("heading", name="允许 Dot 只读访问？")).to_be_visible()
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                page.screenshot(path=str(output / f"oauth-consent-{width}.png"), full_page=True)
                page.get_by_role("button", name="同意只读访问").click()
                page.wait_for_url(redirect + "?**")
                response = parse_qs(urlsplit(page.url).query)
                assert response["state"] == ["browser-state"] and "code" in response
                exchanged = context.request.post(base + "/oauth/token", headers={"Authorization": BASIC}, form={
                    "grant_type": "authorization_code", "code": response["code"][0],
                    "redirect_uri": redirect, "code_verifier": VERIFIER, "resource": base + "/mcp/dot",
                })
                assert exchanged.status == 200, exchanged.text()
                pair = exchanged.json()
                initialized = context.request.post(base + "/mcp/dot", headers={
                    "Authorization": "Bearer " + pair["access_token"],
                }, data={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
                assert initialized.status == 200 and "result" in initialized.json()
                rotated = context.request.post(base + "/oauth/token", headers={"Authorization": BASIC}, form={
                    "grant_type": "refresh_token", "refresh_token": pair["refresh_token"],
                })
                assert rotated.status == 200
                assert rotated.json()["refresh_token"] != pair["refresh_token"]
                page.goto(auth_url)
                page.get_by_role("button", name="拒绝").click()
                page.wait_for_url(redirect + "?**")
                denied = parse_qs(urlsplit(page.url).query)
                assert denied["error"] == ["access_denied"] and denied["state"] == ["browser-state"]
                assert not errors, errors
                results.append({"width": width, "discovery": 200, "login_error": True, "consent": True,
                                "code_exchange": exchanged.status, "initialize": initialized.status,
                                "refresh": rotated.status, "denial": "access_denied", "cross_origin_callback": True,
                                "horizontal_overflow": False, "page_errors": errors})
                context.close()
        finally:
            browser.close()
    (output / "browser-results.json").write_text(json.dumps(results, ensure_ascii=False, indent=2))
    print(json.dumps(results, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, required=True)
    main(parser.parse_args().output_dir)
