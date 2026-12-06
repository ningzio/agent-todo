"""Optional browser regression checks with synthetic dashboard data.

uv run --with playwright python -m playwright install chromium
uv run --with playwright python tests/browser/dashboard_refresh.py --screenshots /tmp/agent-todo-T-9
Add --baseline to capture the unmodified dashboard without running new assertions.
"""

from __future__ import annotations

import argparse
import asyncio
import re
import threading
from datetime import datetime, timezone
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from playwright.async_api import async_playwright, expect


WEB = Path(__file__).resolve().parents[2] / "server" / "web"
TASK = {
    "id": "T-9", "title": "看板页加刷新按钮", "status": "running",
    "priority": "P1", "workflow_type": "simple", "stage": "execute",
    "current_stage": "execute", "stage_executor": "codex",
    "review_round": 0, "max_review_rounds": 3, "description": "手动刷新任务与 worker 状态。",
    "acceptance_criteria": "保留当前详情，并显示更新时间。", "repo": "agent-todo",
}


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


async def check(browser, url, width, screenshots, baseline):
    page = await browser.new_page(
        viewport={"width": width, "height": 1000}, locale="zh-CN", timezone_id="Asia/Shanghai"
    )
    await page.clock.install(time=datetime(2026, 12, 6, 4, 30, 0, tzinfo=timezone.utc))
    control = {"requests": 0, "version": 1, "error": None, "gate": None}
    errors, dialogs, navigations = [], [], []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("dialog", lambda dialog: (dialogs.append(dialog.message), asyncio.create_task(dialog.dismiss())))
    page.on("framenavigated", lambda frame: navigations.append(frame.url) if frame == page.main_frame else None)

    async def api(route):
        if route.request.url.endswith("/api/ui/overview"):
            control["requests"] += 1
            if control["gate"]:
                await control["gate"].wait()
            if control["error"] == "network":
                await route.abort("failed")
                return
            if control["error"] == "invalid":
                await route.fulfill(json={})
                return
            if control["error"]:
                await route.fulfill(status=control["error"], json={"detail": "服务暂不可用"})
                return
            version = control["version"]
            await route.fulfill(json={
                "workers": [{"id": "test-worker", "online": version == 1,
                             "capabilities": ["codex"], "running_count": 1 if version == 1 else 0,
                             "max_concurrency": 2}],
                "tasks": [dict(TASK, title=TASK["title"] if version == 1 else "任务与 worker 已更新"),
                          dict(TASK, id="T-6", title="Review notification flow", status="in_review"),
                          dict(TASK, id="T-5", title="Add worker integration tests", status="done")],
            })
        elif route.request.url.endswith("/api/ui/tasks/T-9"):
            await route.fulfill(json={"task": TASK, "proposals": [], "children": [], "events": []})
        elif route.request.url.endswith("/api/ui/outbox"):
            await route.fulfill(json={"outbox": []})
        else:
            await route.fulfill(json={"ok": True})

    await page.route("**/api/**", api)
    await page.goto(url)
    await expect(page.locator(".card")).to_have_count(3)
    await page.wait_for_function("getComputedStyle(document.body).backgroundColor === 'rgb(248, 250, 252)'")
    await page.screenshot(path=str(screenshots / f"{'before' if baseline else 'after'}-{width}.png"), full_page=True)
    if baseline:
        print(f"Captured baseline at {width}px")
        await page.close()
        return

    refresh = page.get_by_role("button", name="刷新", exact=True)
    stamp = page.locator("#last-updated")
    await expect(refresh).to_be_enabled()
    await expect(stamp).to_have_text(re.compile(r"最后更新 \d{2}:\d{2}:\d{2}"))
    initial_stamp = await stamp.inner_text()
    assert await page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Page overflows"
    assert await refresh.evaluate("el => el.scrollWidth === el.clientWidth"), "Refresh label overflows"
    assert await refresh.evaluate("el => getComputedStyle(el).whiteSpace === 'nowrap'")
    assert await stamp.evaluate("el => getComputedStyle(el).whiteSpace === 'nowrap'")

    # Hold a request so loading, duplicate clicks and a newly opened detail can be inspected.
    control.update(version=2, gate=asyncio.Event())
    await page.clock.fast_forward(1000)
    await refresh.click()
    await expect(page.get_by_role("button", name="刷新中", exact=True)).to_be_disabled()
    await expect(page.locator("#refresh")).to_have_attribute("aria-busy", "true")
    await expect(page.locator("#refresh svg")).to_have_class(re.compile("animate-spin"))
    assert await page.locator("#refresh").evaluate("el => el.scrollWidth === el.clientWidth")
    assert await page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    await page.screenshot(path=str(screenshots / f"loading-{width}.png"), full_page=True)
    await page.evaluate("void load(); void load();")
    await page.locator('.card[data-id="T-9"]').click()
    await expect(page.locator("#ov")).to_be_visible()
    await page.evaluate("window.savedModal = document.querySelector('#modal').firstElementChild")
    await page.screenshot(path=str(screenshots / f"loading-detail-{width}.png"), full_page=True)
    control["gate"].set()
    await expect(refresh).to_be_enabled()
    assert control["requests"] == 2, "Concurrent refreshes were not coalesced"
    assert await page.evaluate("savedModal === document.querySelector('#modal').firstElementChild")
    await expect(page.locator('.card[data-id="T-9"]')).to_contain_text("任务与 worker 已更新")
    await expect(page.locator("#workers")).to_contain_text("0/2")
    await expect(page.locator("#workers .bg-slate-400")).to_have_count(1)
    assert await stamp.inner_text() != initial_stamp
    await page.locator("#ov button").first.click()
    control["gate"] = None

    # Failed HTTP/network refreshes retain the last successful board and timestamp.
    successful_stamp = await stamp.inner_text()
    for error in ("invalid", 503, "network"):
        control["error"] = error
        await refresh.click()
        await expect(page.get_by_role("alert")).to_contain_text("刷新失败")
        await expect(refresh).to_be_enabled()
        await expect(stamp).to_have_text(successful_stamp)
        await expect(page.locator('.card[data-id="T-9"]')).to_contain_text("任务与 worker 已更新")
    await page.screenshot(path=str(screenshots / f"failure-{width}.png"), full_page=True)

    control["error"] = None
    await refresh.click()
    await expect(page.get_by_role("alert")).to_be_hidden()
    await expect(refresh).to_be_enabled()

    # Updating the board must also leave unsaved modal inputs and focus intact.
    control["gate"] = asyncio.Event()
    await refresh.click()
    await page.get_by_role("button", name="New task", exact=True).click()
    await page.locator("#c-title").fill("Keep my draft")
    await page.locator("#c-desc").fill("Unsaved text")
    control["gate"].set()
    await expect(refresh).to_be_enabled()
    await expect(page.locator("#c-title")).to_have_value("Keep my draft")
    await expect(page.locator("#c-desc")).to_have_value("Unsaved text")
    await expect(page.locator("#c-desc")).to_be_focused()
    control["gate"] = None
    count = control["requests"]
    await page.clock.fast_forward(15000)
    assert control["requests"] == count, "Polling should still pause while a modal is open"
    await page.evaluate("document.querySelector('#modal').innerHTML = ''")

    count = control["requests"]
    await page.clock.fast_forward(15000)
    await expect(refresh).to_be_enabled()
    await page.wait_for_function("!refreshPromise")
    assert control["requests"] == count + 1, "Automatic polling stopped working"
    assert len(navigations) == 1, "Refreshing navigated the whole page"
    assert not errors, errors
    assert not dialogs, dialogs

    # The initial failure remains retryable; an expired login still shows the sign-in page.
    control["error"] = "network"
    await page.reload()
    await expect(page.get_by_role("alert")).to_contain_text("刷新失败")
    await expect(stamp).to_have_text("最后更新 —")
    control["error"] = None
    await refresh.click()
    await expect(page.locator(".card")).to_have_count(3)
    control["error"] = 401
    await refresh.click()
    await expect(page.get_by_role("button", name="Sign in", exact=True)).to_be_visible()
    control["error"] = None
    await page.get_by_placeholder("Admin token", exact=True).fill("browser-test-token")
    await page.get_by_role("button", name="Sign in", exact=True).click()
    await expect(page.locator(".card")).to_have_count(3)
    await expect(refresh).to_be_enabled()
    assert not errors, errors
    assert not dialogs, dialogs
    print(f"PASS {width}px: refresh, busy/coalescing, detail/draft, timestamp, errors, retry, polling, auth, layout")
    await page.close()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--screenshots", type=Path, required=True)
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    args.screenshots.mkdir(parents=True, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietHandler, directory=str(WEB)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            for width in (1440, 390):
                await check(browser, f"http://127.0.0.1:{server.server_port}/", width, args.screenshots, args.baseline)
            await browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


if __name__ == "__main__":
    asyncio.run(main())
