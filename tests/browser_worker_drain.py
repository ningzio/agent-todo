"""Verify worker draining status and timeout notice in the dashboard.

Run with ``uv run --with playwright python tests/browser_worker_drain.py
--output-dir <scratch>/browser-worker-drain``. Uses synthetic worker/API data.
"""
from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

from browser_dashboard import HUB_VERSION, DashboardFixture, login, navigate
from playwright.sync_api import expect, sync_playwright


class DrainFixture(DashboardFixture):
    def __init__(self):
        super().__init__()
        self.workers[0].update(draining=True, drain_timed_out=True, status="draining")

    def route(self, route):
        parsed = urlparse(route.request.url)
        if parsed.path == "/api/ui/overview" and self.authenticated:
            now = datetime.now(UTC)
            for worker in self.workers:
                if worker["online"]:
                    worker["last_heartbeat_at"] = (now - timedelta(seconds=3)).isoformat()
            return route.fulfill(json={
                "event_cursor": 0,
                "tasks": self.tasks,
                "workers": self.workers,
                "hub_version": HUB_VERSION,
            })
        if parsed.path == "/api/ui/events/stream" and self.authenticated:
            event = {
                "id": 1,
                "type": "worker.drain.timeout",
                "task_id": "_system",
                "payload": {"worker_id": "osaka-a1-01", "drain_timeout_sec": 3600},
            }
            return route.fulfill(
                status=200,
                content_type="text/event-stream",
                body=f": connected\n\nid: 1\ndata: {json.dumps(event)}\n\n",
            )
        return super().route(route)


def main(output: Path):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        for width in (1440, 390):
            fixture = DrainFixture()
            context = browser.new_context(
                viewport={"width": width, "height": 900}, device_scale_factor=1
            )
            page = context.new_page()
            page.set_default_timeout(12000)
            page_errors = []
            console_errors = []
            http_failures = []
            page.on(
                "pageerror",
                lambda error, errors=page_errors: errors.append(str(error)),
            )
            page.on(
                "response",
                lambda response, failures=http_failures: failures.append({
                    "status": response.status, "url": response.url,
                }) if response.status >= 400 else None,
            )
            page.on(
                "console",
                lambda message, errors=console_errors: errors.append(message.text)
                if message.type == "error" else None,
            )
            page.route("**/*", fixture.route)
            page.goto("http://dashboard.test/")
            login(page)
            navigate(page, "workers")

            row = page.locator('[data-worker-id="osaka-a1-01"]')
            expect(row.locator(".worker-state")).to_contain_text("排空超时")
            expect(page.locator(".worker-current")).to_contain_text("排空超时")
            expect(page.locator("#notice")).to_contain_text("排空超时")
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")

            screenshot = output / f"worker-drain-{width}.png"
            page.screenshot(path=str(screenshot), full_page=True)
            assert not page_errors, page_errors
            expected_failures = [
                failure for failure in http_failures
                if failure["status"] == 401 and "/api/ui/overview" in failure["url"]
            ]
            unexpected_console_errors = [
                error for error in console_errors
                if "status of 401 (Unauthorized)" not in error
            ]
            assert len(expected_failures) == len(http_failures), http_failures
            assert not unexpected_console_errors, {
                "console_errors": console_errors,
                "http_failures": http_failures,
            }
            results.append({
                "viewport_css_px": {"width": width, "height": 900},
                "device_scale_factor": 1,
                "browser": f"Chromium {browser.version}",
                "status_row": "排空超时",
                "timeout_notice": "排空超时",
                "horizontal_overflow": False,
                "page_errors": page_errors,
                "console_errors": console_errors,
                "expected_http_failures": expected_failures,
                "http_failures": http_failures,
                "screenshot": str(screenshot),
            })
            context.close()
        browser.close()
    (output / "browser-worker-drain.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    main(parser.parse_args().output_dir)
