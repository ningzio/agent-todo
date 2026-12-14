"""Event pagination against a real, isolated Hub and temporary SQLite database.

Run: uv run --with playwright python tests/browser_event_pagination.py --output-dir <scratch>
Uses synthetic tasks only. Normal pagination is driven by scrolling, never a button.
"""
from __future__ import annotations

import argparse
import base64
import json
import re
import socket
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlparse

import httpx
import uvicorn
from playwright.sync_api import expect, sync_playwright

from server.config import Settings
from server.main import create_app
from shared.models import AttachmentUpload, TaskCreate

from browser_task_detail import event_ids


def show_timeline(page):
    page.locator("#detail-event-list").scroll_into_view_if_needed()


@contextmanager
def local_hub():
    with TemporaryDirectory(prefix="agent-todo-event-pages-") as directory:
        app = create_app(Settings(
            db_path=str(Path(directory) / "hub.db"), attachment_root=str(Path(directory) / "files"),
            admin_token="pagination-fixture", muse_mcp_token="fixture-muse",
            agent_mcp_token="fixture-agent", worker_token="fixture-worker",
            email_provider="console", run_background_loop=False, _env_file=None,
        ))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            server = uvicorn.Server(uvicorn.Config(app, log_level="error", ws="none"))
            thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
            thread.start()
            url = f"http://127.0.0.1:{sock.getsockname()[1]}"
            try:
                with httpx.Client(base_url=url, timeout=1) as client:
                    for _ in range(100):
                        if server.started and client.get("/health").is_success:
                            break
                        time.sleep(.05)
                    else:
                        raise AssertionError("Local Hub did not start")
                yield app, url
            finally:
                server.should_exit = True
                thread.join(timeout=10)
                assert not thread.is_alive(), "Local Hub did not shut down"
                app.state.db.close()


def seed(app, width):
    engine, db = app.state.engine, app.state.db
    task = engine.create_task(TaskCreate(
        title=f"事件完整历史 · {width}px 合成验证", description="向下滚动自动读取更早的进展。",
        acceptance_criteria="真实总数、连续分页、阅读位置稳定。", repo="agent-todo",
    ))
    other = engine.create_task(TaskCreate(title=f"另一任务 · {width}px", draft=True, repo="agent-todo"))
    assert engine.claim(f"browser-{width}", ["codex"])["id"] == task["id"]
    for i in range(26):
        engine.upload_attachment(task["id"], AttachmentUpload(
            filename=f"合成附件-{i + 1}.txt", content_base64=base64.b64encode(b"fixture").decode(),
            media_type="text/plain",
        ))
    engine.submit_stage_result(task["id"], "用于分页验证的合成结果。")
    for i in range(212 - db.count_events(task["id"])):
        db.add_event(task["id"], "codex", "progress", f"合成进展 {i + 1}\n\n事件内容完整保留。")
        if i % 17 == 0:
            db.add_event(other["id"], "system", "progress", "无关任务的交错记录")
    return task["id"], other["id"]


def stored_ids(app, task_id):
    return [e["id"] for e in reversed(app.state.db.list_events(task_id, 10000))]


def bottom(page):
    show_timeline(page)
    page.locator("#detail-event-list").evaluate("e => e.scrollTo({top: e.scrollHeight, behavior: 'instant'})")


def reading_anchor(page):
    return page.evaluate("""() => {
        const edge = document.querySelector('#detail-event-list').getBoundingClientRect().top;
        const row = [...document.querySelectorAll('#detail-event-list .timeline > li')].find(e => e.getBoundingClientRect().bottom > edge);
        return {key: row.dataset.eventKey, y: row.getBoundingClientRect().top};
    }""")


def assert_anchor(page, anchor):
    row = page.locator(f'#detail-event-list .timeline > li[data-event-key="{anchor["key"]}"]')
    assert abs(row.bounding_box()["y"] - anchor["y"]) < 1


def release(route):
    route.fulfill(response=route.fetch())


def wait_for_route(page, pending):
    # The request event can precede Playwright's route callback, especially on mobile.
    for _ in range(100):
        if pending:
            return
        page.wait_for_timeout(10)
    raise AssertionError("Expected a pending event page")


def check_events(page, app, url, output, width):
    task_id, other_id = seed(app, width)
    expected = stored_ids(app, task_id)
    errors, requests = [], []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("request", lambda req: requests.append(req.url) if f"/api/ui/tasks/{task_id}" in req.url else None)
    page.goto(url)
    page.locator("#tok").fill("pagination-fixture")
    page.locator("#go").click()
    expect(page.locator(".workspace")).to_be_visible()
    page.evaluate("id => showDetail(id)", task_id)
    expect(page.locator("#detail-events")).to_contain_text("共 212 条")
    expect(page.locator("#detail-attachments .tab-count")).to_have_text("26")
    expect(page.locator(".attachment-list > li")).to_have_count(6)
    expect(page.locator("#detail-attachments .tab-count")).to_have_text("26")
    page.locator("#detail-tab-activity").click()
    show_timeline(page)
    assert event_ids(page) == expected[:100]
    expect(page.locator("#events-more")).to_have_count(0)
    show_timeline(page)
    page.screenshot(path=str(output / f"events-first-{width}.png"))

    pattern = re.compile(rf"/api/ui/tasks/{re.escape(task_id)}\?.*events_before_id=")
    pending = []
    page.route(pattern, lambda route: pending.append(route))
    with page.expect_request(pattern):
        bottom(page)
    expect(page.locator("#detail-event-list")).to_have_attribute("aria-busy", "true")
    expect(page.locator("#events-status")).to_have_text("正在加载更早事件…")
    wait_for_route(page, pending)
    assert len(pending) == 1 and event_ids(page) == expected[:100]
    page.screenshot(path=str(output / f"events-loading-{width}.png"))

    # Receive a live head while an older page is in flight. Keep its independent
    # cursor and visible row; neither the refresh nor append may jump the reader.
    anchor = reading_anchor(page)
    live_id = app.state.db.add_event(task_id, "codex", "progress", "分页期间新到的进展")
    page.wait_for_function("id => live.cursor >= id && !live.refreshing && !live.refreshTimer && !live.pendingDetail", arg=live_id)
    expect(page.locator("#detail-events")).to_contain_text("共 213 条")
    expect(page.locator("#events-new")).to_contain_text("有 1 条新事件")
    assert event_ids(page) == expected[:100]
    assert_anchor(page, anchor)
    for _ in range(3):
        page.locator("#detail-event-list").evaluate("e => e.scrollTop -= 10")
        bottom(page)
    assert len(pending) == 1
    page.evaluate("window.retainedEventRow = document.querySelector('#detail-event-list .timeline > li')")
    anchor = reading_anchor(page)
    release(pending.pop())
    expect(page.locator("#detail-event-list .timeline > li")).to_have_count(200)
    assert event_ids(page) == expected[:200]
    assert page.evaluate("window.retainedEventRow === document.querySelector('#detail-event-list .timeline > li')")
    assert_anchor(page, anchor)

    # Scrolling the main reading column keeps the sidebar pages and position.
    page.locator("#detail-tab-stages").click()
    page.locator("#detail-result").scroll_into_view_if_needed()
    page.locator("#detail-tab-activity").click()
    show_timeline(page)
    assert event_ids(page) == expected[:200]
    with page.expect_request(pattern):
        bottom(page)
    wait_for_route(page, pending)
    release(pending.pop())
    expect(page.locator("#detail-event-list .timeline > li")).to_have_count(212)
    assert event_ids(page) == expected
    expect(page.locator("#events-status")).to_contain_text("已到最早记录")
    for _ in range(3):
        bottom(page)
        page.wait_for_timeout(30)
    assert not pending  # Exhaustion stops all further older-page requests.
    old_queries = [q for request in requests
                   if (q := parse_qs(urlparse(request).query)).get("events_before_id")]
    assert [int(q["events_before_id"][0]) for q in old_queries] == [expected[99], expected[199]]
    page.unroute(pattern)
    show_timeline(page)
    page.locator("#events-new").click()
    assert event_ids(page) == stored_ids(app, task_id)

    # More than a full page arriving between polls must not leave a hidden gap.
    bottom(page)
    anchor = reading_anchor(page)
    for i in range(120):
        live_id = app.state.db.add_event(task_id, "codex", "progress", f"批量新进展 {i + 1}")
    page.wait_for_function("id => live.cursor >= id && !live.refreshing && !live.refreshTimer && !live.pendingDetail", arg=live_id)
    expect(page.locator("#detail-events")).to_contain_text("共 333 条")
    expect(page.locator("#events-new")).to_contain_text("有 120 条新事件")
    assert_anchor(page, anchor)
    show_timeline(page)
    page.locator("#events-new").click()
    ids = event_ids(page)
    assert ids == stored_ids(app, task_id) and len(ids) == len(set(ids)) == 333
    bottom(page)
    page.screenshot(path=str(output / f"events-end-{width}.png"))

    # Reopen, fail a page, then retry. Error handling keeps the first page and
    # never loops requests or exposes a normal "load more" control.
    page.locator("#dialog-close").click()
    page.evaluate("id => showDetail(id)", task_id)
    page.locator("#detail-tab-activity").click()
    show_timeline(page)
    attempts = []

    def fail_once(route):
        attempts.append(route.request.url)
        if len(attempts) == 1:
            route.fulfill(status=503, json={"detail": "synthetic outage"})
        else:
            route.continue_()

    page.route(pattern, fail_once)
    bottom(page)
    expect(page.locator("#events-status")).to_contain_text("加载更早事件失败")
    assert len(event_ids(page)) == 100
    page.wait_for_timeout(200)
    assert len(attempts) == 1
    page.screenshot(path=str(output / f"events-error-{width}.png"))
    page.locator("#events-retry").click()
    expect(page.locator("#detail-event-list .timeline > li")).to_have_count(200)
    assert len(attempts) == 2
    page.unroute(pattern)

    # A late page belonging to a closed/switched task must not enter another task.
    page.route(pattern, lambda route: pending.append(route))
    with page.expect_request(pattern):
        bottom(page)
    wait_for_route(page, pending)
    page.evaluate("id => showDetail(id)", other_id)
    release(pending.pop())
    page.locator("#detail-tab-activity").click()
    show_timeline(page)
    assert event_ids(page) == stored_ids(app, other_id)
    page.unroute(pattern)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert not errors, errors
    return dict(width=width, checks="passed", initial_total=212, page_sizes=[100, 200, 212],
                complete_total_after_updates=333, ids_unique_and_complete=True, order="id DESC",
                older_page_cursors=[expected[99], expected[199]], live_update_anchor_error_px="<1",
                loading_error_retry_and_stale_response="passed", console_errors=errors,
                requests=[urlparse(request).path + ("?" + urlparse(request).query if urlparse(request).query else "")
                          for request in requests])


def run(output):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with local_hub() as (app, url), sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            for width in (1440, 390):
                context = browser.new_context(viewport=dict(width=width, height=1000 if width > 700 else 844),
                                              is_mobile=width <= 700, has_touch=width <= 700)
                try:
                    results.append(check_events(context.new_page(), app, url, output, width))
                    print(f"Event pagination at {width}px: passed", flush=True)
                finally:
                    context.close()
        finally:
            browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    run(parser.parse_args().output_dir)
