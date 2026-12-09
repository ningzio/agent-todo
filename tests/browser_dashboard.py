"""Repeatable dashboard visual/regression check, using synthetic API fixtures.

Run: uv run --with playwright python tests/browser_dashboard.py --output-dir <task-scratch>/dashboard
Install browser once: uv run --with playwright playwright install chromium
Use --baseline before changing the UI to capture the same fixtures without checks.
Screenshots deliberately contain no live task, worker, token, or server data.
"""
from __future__ import annotations

import argparse
import base64
import json
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
HUB_VERSION = {"sha": "abcdef123456", "package_version": "0.1.0"}
LONG = "a9f3e1c7" * 15
MARKDOWN = f"### 交付记录\n\n**已完成修复**，提交 `{LONG}`。\n\n- 检查移动端布局\n- 验证安全渲染\n\n[查看构建](https://example.com/build/{LONG})\n\n```python\nprint('{LONG}')\n```"
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a9AAAAABJRU5ErkJggg==")


def fixtures():
    rows = [
        ("T-8", "看板 UI 修复与重新设计", "in_review", MARKDOWN, "P0"),
        ("T-6", "确认执行环境与发布范围", "blocked", "需要确认 **生产环境** 的发布窗口，等待负责人答复。", "P1"),
        ("T-7", "适配执行器的会话恢复", "running", "正在检查 `local-dev` 的会话恢复与错误处理。", "P1"),
        ("T-5", "补充工作流集成测试", "queued", "", "P2"),
        ("T-4", "完善任务通知与结果归档", "done", MARKDOWN, "P1"),
        ("T-3", "统一任务状态转换", "done", "已完成 **状态机** 回归测试，所有检查通过。", "P1"),
        ("T-9", "提案：补充图片格式支持", "draft", "等待确认执行范围", "P2"),
        ("T-2", "审查执行中断", "failed", "可单独重试审查", "P1"),
        ("T-1", "旧版看板探索", "cancelled", "范围调整，已结束", "P2"),
    ]
    tasks = [dict(id=i, title=t, status=s, result_summary=m, priority=p, workflow_type="simple",
                  stage="execute", current_stage="execute", executor="codex", stage_executor="codex", worker_id="大板鲫",
                  repo="agent-todo", needs_human=s == "blocked", review_round=0, max_review_rounds=2,
                  description=MARKDOWN, acceptance_criteria="- **桌面与移动端** 无溢出\n- 支持 `markdown` 与列表",
                  artifacts={"branch_name": "agent/T-8", "pr_url": "https://example.com/pull/8"},
                  blocking_question="### 请确认\n\n本次发布是否使用 **预发布环境**？" if s == "blocked" else None)
             for i, t, s, m, p in rows]
    now = datetime.now(timezone.utc)
    workers = [dict(id=name, capabilities=caps, online=online, running_count=count, max_concurrency=2,
                    last_heartbeat_at=(now - timedelta(seconds=age)).isoformat())
               for name, caps, online, count, age in [
                   ("mac-local", ["codex", "local-dev"], True, 1, 8),
                   ("linux-build", ["codex"], True, 0, 42),
                   ("review-node", ["antigravity"], False, 0, 960),
               ]]
    workers[0].update(version=HUB_VERSION.copy(), version_mismatch=False)
    workers[1].update(version={"sha": "123456abcdef", "package_version": "0.1.0"}, version_mismatch=True)
    workers[2].update(version=None, version_mismatch=None)
    return tasks, workers


def detail_fixture(task):
    return {"task": task, "children": [{"id": "T-5", "title": "补充工作流集成测试", "status": "queued"}] if task["id"] == "T-8" else [],
        "proposals": [{"id": "T-9", "title": "提案：补充图片格式支持", "status": "draft"}] if task["id"] == "T-8" else [], "attachments": [
        dict(id="fixture-shot", name="验收截图.png", size_bytes=2048, media_type="image/png"),
        dict(id="fixture-log", name='<img src=x onerror="window.__attachmentXss=1">' + LONG + ".log",
             size_bytes=123, media_type="text/plain"),
    ], "events": [
        dict(actor="codex", event_type="stage_completed", content="**执行完成**，等待验收。",
             created_at="2026-12-06T10:30:00+00:00")] + task.get("retry_events", [])}


def task_card(page, task_id):
    """Reach a card using the shipped mobile status switch and terminal disclosure."""
    card = page.locator(f'.card[data-id="{task_id}"]')
    column = card.evaluate("e => e.closest('[data-column-section]')?.dataset.columnSection")
    if page.viewport_size["width"] <= 700 and column:
        page.locator(f'[data-column="{column}"]').click()
    if card.evaluate("e => e.closest('details') && !e.closest('details').open"):
        page.locator("#ended-tasks > summary").click()
    return card


def run_agenthub(output_dir=None, widths=(1440, 390)):
    """Exercise the AgentHub list, themes, detail, workers and status board."""
    output = output_dir or Path.home() / ".agent-todo" / "scratch" / "dashboard-checks"
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width in widths:
            context = browser.new_context(viewport={"width": width, "height": 960}, device_scale_factor=1)
            page = context.new_page()
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            tasks, workers = fixtures()
            logged_in = False

            def route_handler(route):
                nonlocal logged_in
                from urllib.parse import urlparse
                path = urlparse(route.request.url).path
                if path.startswith("/api/"):
                    if path == "/api/auth/login":
                        logged_in = route.request.post_data_json["token"] == "fixture-token"
                        return route.fulfill(status=200 if logged_in else 401, json={"ok": logged_in})
                    if path == "/api/auth/logout":
                        logged_in = False
                        return route.fulfill(json={"ok": True})
                    if not logged_in:
                        return route.fulfill(status=401, json={"detail": "unauthorized"})
                    if path == "/api/ui/overview":
                        return route.fulfill(json={"tasks": tasks, "workers": workers, "hub_version": HUB_VERSION})
                    if path == "/api/ui/outbox":
                        return route.fulfill(json={"outbox": []})
                    task_id = path.split("/")[4]
                    task = next(task for task in tasks if task["id"] == task_id)
                    if path == "/api/ui/tasks":
                        return route.fulfill(json={"id": "T-10"})
                    if route.request.method == "POST":
                        return route.fulfill(json=task)
                    return route.fulfill(json=detail_fixture(task))
                if path == "/":
                    return route.fulfill(path=str(ROOT / "server/web/index.html"), content_type="text/html")
                if path.startswith("/static/"):
                    target = ROOT / "server/web" / path.removeprefix("/static/")
                    content_type = {".js": "text/javascript", ".css": "text/css", ".woff2": "font/woff2"}.get(target.suffix, "text/plain")
                    return route.fulfill(path=str(target), content_type=content_type)
                return route.abort()

            page.route("**/*", route_handler)
            page.goto("http://dashboard.test/")
            page.locator("#tok").fill("fixture-token")
            page.locator("#go").click()
            expect(page.locator(".brand-name").first).to_have_text("AgentHub")
            expect(page.locator(".task-row")).to_have_count(9)
            expect(page.locator(".task-table thead th")).to_have_count(9)
            page.evaluate("document.fonts.ready")
            page.screenshot(path=str(output / f"agenthub-list-light-{width}.png"), full_page=True)

            if width == 390:
                assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
                assert page.locator(".task-table-wrap").evaluate("e => e.scrollWidth > e.clientWidth")

            page.locator("[data-theme-toggle]").click()
            expect(page.locator(".agent-shell")).to_have_attribute("data-theme", "dark")
            assert page.evaluate("getComputedStyle(document.querySelector('.agent-shell')).backgroundColor === 'rgb(21, 23, 28)'")
            page.screenshot(path=str(output / f"agenthub-list-dark-{width}.png"), full_page=True)
            page.locator("[data-theme-toggle]").click()

            page.locator("#board-search").fill("T-8")
            expect(page.locator(".task-row")).to_have_count(1)
            page.locator("#board-search").fill("")
            page.locator("#executor-filter").select_option("codex")
            expect(page.locator(".task-row")).to_have_count(9)
            page.locator("#worker-filter").select_option("大板鲫")
            expect(page.locator(".task-row")).to_have_count(9)
            page.locator("#sidebar-reset").click()
            page.locator("#board-view").click()
            assert not errors, errors
            assert page.evaluate("state.view") == "board"
            expect(page.locator(".column")).to_have_count(8)
            expect(page.locator(".card")).to_have_count(9)
            expect(page.locator('.column[data-column-section="blocked"] .card[data-id="T-6"]')).to_be_visible()
            page.screenshot(path=str(output / f"agenthub-board-{width}.png"), full_page=True)
            if width == 390:
                assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
                assert page.locator(".kanban-scroll").evaluate("e => e.scrollWidth > e.clientWidth")

            page.locator("[data-view=workers]").click()
            expect(page.locator(".worker-row")).to_have_count(3)
            expect(page.locator(".version-alignment")).to_contain_text("Hub")
            expect(page.locator('[data-worker-id="linux-build"] .version-upgrade')).to_have_text("待升级")
            expect(page.locator(".worker-summary")).to_contain_text("1 个节点待升级")
            page.locator('[data-worker-id="linux-build"]').click()
            expect(page.locator(".worker-current")).to_contain_text("linux-build")
            page.screenshot(path=str(output / f"agenthub-workers-{width}.png"), full_page=True)

            page.locator("[data-view=list]").click()
            task = page.locator('.task-row[data-id="T-8"]')
            task.click()
            expect(page.get_by_role("dialog")).to_be_visible()
            expect(page.locator(".stage-chain")).to_be_visible()
            expect(page.locator("#detail-result")).to_contain_text("阶段结果")
            expect(page.locator("#dialog-title")).to_contain_text("看板 UI 修复")
            page.screenshot(path=str(output / f"agenthub-detail-{width}.png"))
            expect(page.locator(".timeline")).to_contain_text("执行完成")
            page.keyboard.press("Escape")
            expect(task).to_be_focused()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            assert not errors, errors
            results.append({"width": width, "checks": ["task list", "light/dark theme", "filters", "8-status kanban", "worker versions", "task detail", "responsive width"], "console_errors": errors})
            context.close()
        browser.close()
    (output / "agenthub-checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"screenshots": str(output), "checks": results}, ensure_ascii=False, indent=2))
    return results


def open_menu(page):
    menu = page.locator("#menu")
    if menu.is_visible() and menu.get_attribute("aria-expanded") == "false":
        menu.click()


def check_board_flow(page, width, tasks):
    """All eight statuses, filtered discovery, input focus, and responsive flow."""
    expect(page.locator(".column")).to_have_count(4)
    expect(page.locator(".blocked-zone .card")).to_have_count(1)
    assert page.locator('.column .card[data-status="blocked"]').count() == 0
    expect(page.locator('.draft-group .card[data-status="draft"]')).to_have_count(1)
    assert page.locator("#ended-tasks").get_attribute("open") is None
    expect(page.locator('#ended-tasks .card[data-status="failed"]')).to_have_count(1)
    expect(page.locator('#ended-tasks .card[data-status="cancelled"]')).to_have_count(1)
    if width <= 700:
        expect(page.locator('[data-column="in_review"]')).to_have_attribute("aria-pressed", "true")
        expect(page.locator(".column:visible")).to_have_count(1)
    for status in ("draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled"):
        page.locator("#status-filter").select_option(status)
        cards = page.locator(".card:visible")
        expect(cards.first).to_be_visible()
        assert set(cards.evaluate_all("els => els.map(e => e.dataset.status)")) == {status}
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.locator("#status-filter").select_option("all")
    # The terminal disclosure, selected column, and input value survive overview polls.
    page.locator("#board-search").fill("大板鲫")
    page.locator("#board-search").evaluate("e => e.setSelectionRange(1, 2)")
    page.evaluate("load()")
    expect(page.locator("#board-search")).to_be_focused()
    assert page.locator("#board-search").evaluate("e => [e.selectionStart, e.selectionEnd]") == [1, 2]
    expect(page.locator("#board-search")).to_have_value("大板鲫")
    assert page.locator("#ended-tasks").get_attribute("open") is not None
    page.locator("#board-search").fill("T-8")
    expect(page.locator(".card")).to_have_count(1)
    expect(page.locator(".card")).to_be_visible()
    expect(page.locator(".card")).to_contain_text("看板 UI")
    page.locator("#board-search").fill("T-2")
    expect(page.locator('.card[data-status="failed"]')).to_be_visible()
    page.locator("#board-search").fill("missing-task")
    expect(page.locator(".empty-state")).to_contain_text("没有匹配的任务")
    page.locator("#clear-filters").click()
    page.locator('[data-filter="attention"]').click()
    assert set(page.locator(".card").evaluate_all("els => els.map(e => e.dataset.status)")) == {"blocked", "in_review"}
    page.locator('[data-filter="running"]').click()
    expect(page.locator(".card:visible")).to_have_count(1)
    page.locator('[data-filter="all"]').click()
    if width <= 700:
        for column in ("queued", "running", "in_review", "done"):
            page.locator(f'[data-column="{column}"]').click()
            expect(page.locator(".blocked-zone")).to_be_visible()
            expect(page.locator(".column:visible")).to_have_count(1)
    page.locator("#ended-tasks > summary").click()
    if width <= 700:
        page.locator('[data-column="in_review"]').click()
    expect(page.locator('.card[data-id="T-8"] .engine')).to_contain_text("codex")
    expect(page.locator('.card[data-id="T-8"] .card-worker')).to_contain_text("大板鲫")
    expect(page.locator('.card[data-id="T-8"] .priority')).to_contain_text("P0")
    assert page.locator('.card[data-id="T-8"] .card-progress').inner_text()


def run(baseline=False, baseline_css=None, output_dir=None, widths=(1440, 390)):
    if not baseline:
        return run_agenthub(output_dir, widths)
    output = output_dir or Path.home() / ".agent-todo" / "scratch" / "dashboard-checks"
    output.mkdir(parents=True, exist_ok=True)
    prefix = "before" if baseline else "after"
    baseline_html = None
    if baseline:
        if not baseline_css:
            raise ValueError("Baseline requires --baseline-css: compile original utilities with Tailwind 3.4.17 first.")
        source = subprocess.check_output(["git", "show", "ac92ef1:server/web/index.html"], cwd=ROOT, text=True)
        baseline_html = source.replace('<script src="https://cdn.tailwindcss.com"></script>',
            f"<style>{Path(baseline_css).read_text()}</style>")
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width in widths:
            context = browser.new_context(viewport={"width": width, "height": 960}, device_scale_factor=1)
            page = context.new_page()
            errors, requests = [], []
            page.on("pageerror", lambda e: errors.append(str(e)))
            tasks, workers = fixtures()
            logged_in = False

            def route_handler(route):
                nonlocal logged_in
                from urllib.parse import urlparse
                path = urlparse(route.request.url).path
                if path.startswith("/api/"):
                    requests.append((path, route.request.post_data_json))
                    if path == "/api/auth/login":
                        logged_in = route.request.post_data_json["token"] == "fixture-token"
                        return route.fulfill(status=200 if logged_in else 401, json={"ok": logged_in})
                    if path == "/api/auth/logout":
                        logged_in = False
                        return route.fulfill(json={"ok": True})
                    if not logged_in:
                        return route.fulfill(status=401, json={"detail": "unauthorized"})
                    if path == "/api/ui/overview":
                        return route.fulfill(json={"tasks": tasks, "workers": workers, "hub_version": HUB_VERSION})
                    if path == "/api/ui/outbox":
                        return route.fulfill(json={"outbox": [dict(subject="任务 T-8 等待验收", status="sent",
                            recipient="muse@example.com", created_at="2026-12-06T10:30:00+00:00", error=None)]})
                    if path == "/api/ui/tasks":
                        return route.fulfill(json={"id": "T-9"})
                    if "/attachments/" in path:
                        return route.fulfill(body=PNG, content_type="image/png",
                            headers={"Content-Disposition": "inline" if route.request.url.endswith("preview=1") else 'attachment; filename="fixture.png"'})
                    task = next(t for t in tasks if t["id"] == path.split("/")[4])
                    if route.request.method == "POST":
                        action = path.rsplit("/", 1)[1]
                        task["status"] = {"complete": "done", "cancel": "cancelled", "rework": "queued",
                                          "approve": "queued", "clarify": "queued", "retry-review": "queued"}[action]
                        if action == "retry-review":
                            task["retry_events"] = [dict(actor="admin", event_type="stage_retried",
                                content="review stage requeued; dev result and review_round=0 preserved",
                                created_at="2026-12-06T10:35:00+00:00")]
                        return route.fulfill(json=task)
                    return route.fulfill(json=detail_fixture(task))
                if path == "/":
                    if baseline:
                        return route.fulfill(body=baseline_html, content_type="text/html")
                    return route.fulfill(path=str(ROOT / "server/web/index.html"), content_type="text/html")
                if path.startswith("/static/"):
                    target = ROOT / "server/web" / path.removeprefix("/static/")
                    content_type = {".js": "text/javascript", ".css": "text/css", ".woff2": "font/woff2"}.get(target.suffix, "text/plain")
                    return route.fulfill(path=str(target), content_type=content_type)
                return route.abort()

            page.route("**/*", route_handler)
            page.goto("http://dashboard.test/")
            assert not errors, errors
            page.locator("#tok").wait_for()
            page.screenshot(path=str(output / f"{prefix}-login-{width}.png"), full_page=True)
            page.locator("#tok").fill("fixture-token")
            page.locator("#go").click()
            page.locator('.card[data-id="T-8"]').wait_for()
            page.evaluate("document.fonts.ready")
            read_recovery = check_read_recovery(page, width, output) if not baseline else None
            check_board_flow(page, width, tasks)
            if not baseline:
                check_worker_versions(page, width, output)
            page.screenshot(path=str(output / f"{prefix}-board-{width}.png"), full_page=True)
            before_metrics = page.evaluate("""() => ({viewport: innerWidth, document: document.documentElement.scrollWidth,
                maxCardHeight: Math.max(...[...document.querySelectorAll('.card')].map(e => e.offsetHeight)),
                cardsOverflow: [...document.querySelectorAll('.card')].some(e => e.scrollWidth > e.clientWidth + 1)})""")
            task_card(page, "T-8").click()
            page.locator("#ov").wait_for()
            page.screenshot(path=str(output / f"{prefix}-detail-{width}.png"))
            if not baseline:
                page.locator(".drawer-body").evaluate("e => e.scrollTop = e.scrollHeight")
                page.screenshot(path=str(output / f"{prefix}-detail-result-{width}.png"))
                page.locator("#tab-attachments").click()
                page.screenshot(path=str(output / f"{prefix}-attachments-{width}.png"))
                page.locator(".drawer-body").evaluate("e => e.scrollTop = 0")
                page.locator("#tab-result").click()
                page.locator(".drawer-body").evaluate("e => e.scrollTop = 0")
                metrics = check_dashboard(page, width, requests, tasks, output)
                metrics["read_recovery"] = read_recovery
                metrics["detail_refresh"] = check_detail_refresh(page, width, requests, tasks, output)
                metrics["large_detail"] = check_large_detail(page, tasks, width, output)
            else:
                before_metrics["close"] = page.locator("#ov button").first.bounding_box()
                results.append({"width": width, "metrics": before_metrics})
                page.evaluate("document.querySelector('#modal').innerHTML = ''")
            page.locator("#new").click()
            page.locator("#c-title").wait_for()
            if not baseline:
                # Keep this screenshot independent of previous action feedback.
                page.locator("#notice").evaluate("e => e.hidden = true")
            page.screenshot(path=str(output / f"{prefix}-create-{width}.png"))
            if not baseline:
                check_forms(page, requests)
                results.append({"width": width, "checks": "passed", "metrics": metrics, "console_errors": errors})
                assert not errors, errors
            context.close()
        browser.close()
    (output / f"{prefix}-checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"screenshots": str(output), "checks": results}, ensure_ascii=False, indent=2))


def check_worker_versions(page, width, output):
    """Version comparison is supplied by the Hub; unknown reports stay unflagged."""
    expect(page.locator("#notice")).not_to_be_visible(timeout=7000)
    expect(page.locator(".hub-version")).to_have_text("Hub abcdef123456 · v0.1.0")
    group = page.locator("#worker-group")
    if group.is_visible():
        expect(group).to_contain_text("待升级 1")
        group.click()
    else:
        expect(page.locator('[data-worker="linux-build"]')).to_contain_text("待升级")
        page.locator('[data-worker="linux-build"]').click()
        page.evaluate("state.workerPanel = true; renderWorkerPanel()")
    panel = page.locator("#worker-popover")
    expect(panel).to_be_visible()
    expect(panel.locator(".worker-hub-version")).to_contain_text("abcdef123456 · v0.1.0")
    details = panel.locator(".worker-detail")
    expect(details).to_have_count(3)
    expect(details.nth(0)).to_contain_text("abcdef123456 · v0.1.0")
    expect(details.nth(0).locator(".version-upgrade")).to_have_count(0)
    expect(details.nth(1)).to_contain_text("123456abcdef · v0.1.0")
    expect(details.nth(1).locator(".version-upgrade")).to_have_text("待升级")
    expect(details.nth(2)).to_contain_text("未知（旧版本）")
    expect(details.nth(2).locator(".version-upgrade")).to_have_count(0)
    assert panel.evaluate("e => e.scrollWidth <= e.clientWidth + 1")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.screenshot(path=str(output / f"after-worker-versions-{width}.png"))
    page.keyboard.press("Escape")
    expect(panel).not_to_be_visible()
    # An older Hub omits the new fields; rendering remains usable and unflagged.
    saved = page.evaluate("""() => ({workers: state.workers, hub: state.hubVersion})""")
    page.evaluate("""() => {
        state.hubVersion = null;
        state.workers = state.workers.map(({version, version_mismatch, ...worker}) => worker);
        renderBoard(); state.workerPanel = true; renderWorkerPanel();
    }""")
    expect(page.locator(".hub-version")).to_have_text("Hub 未知")
    expect(page.locator("#worker-popover .worker-version-detail")).to_have_text(["未知（旧版本）"] * 3)
    expect(page.locator(".version-upgrade")).to_have_count(0)
    page.evaluate("""saved => {
        state.workers = saved.workers; state.hubVersion = saved.hub;
        state.workerPanel = null; renderBoard();
    }""", saved)


def check_read_recovery(page, width, output):
    """Transient read failures and abandoned requests must not strand or replace UI."""
    overview = "**/api/ui/overview"
    page.route(overview, lambda route: route.fulfill(status=503))
    page.reload()
    expect(page.locator("#load-error-title")).to_have_text("任务空间加载失败")
    expect(page.locator("#startup-retry")).to_be_focused()
    page.screenshot(path=str(output / f"after-initial-load-error-{width}.png"))
    page.locator("#startup-retry").click()
    expect(page.locator("#startup-retry")).to_be_enabled()
    expect(page.locator("#startup-retry")).to_be_focused()
    page.unroute(overview)
    page.locator("#startup-retry").click()
    expect(page.locator("#board-search")).to_be_visible()
    # A failed background refresh preserves the board and the user's search.
    page.locator("#board-search").fill("T-7")
    page.route(overview, lambda route: route.fulfill(status=503))
    page.evaluate("guard(load)()")
    expect(page.locator("#board-search")).to_have_value("T-7")
    expect(page.locator("#startup-retry")).to_have_count(0)
    page.unroute(overview)
    page.locator("#board-search").fill("")

    outbox = "**/api/ui/outbox"
    messages = {"outbox": [dict(subject="[AgentTodo][IN_REVIEW][T-8] " + LONG,
        status=status, recipient="muse@example.com", created_at="2026-12-06T10:30:00+00:00")
        for status in ("sent", "failed", "pending", "suppressed")]}
    pending = []
    page.route(outbox, lambda route: pending.append(route))
    open_menu(page)
    page.locator("#ob").click()
    expect(page.locator("#outbox-loading")).to_be_visible()
    expect(page.locator(".drawer-body")).to_have_attribute("aria-busy", "true")
    page.keyboard.press("Escape")
    page.locator("#new").click()
    page.locator("#c-title").fill("保留尚未提交的任务标题")
    pending.pop().fulfill(json=messages)
    page.wait_for_timeout(150)
    expect(page.locator("#c-title")).to_have_value("保留尚未提交的任务标题")
    expect(page.locator("#c-title")).to_be_focused()
    page.screenshot(path=str(output / f"after-abandoned-outbox-{width}.png"))
    page.keyboard.press("Escape")
    # A previous outbox response must not overwrite a newer outbox either.
    open_menu(page)
    page.locator("#ob").click()
    expect(page.locator("#outbox-loading")).to_be_visible()
    page.keyboard.press("Escape")
    open_menu(page)
    page.locator("#ob").click()
    expect(page.locator("#outbox-loading")).to_be_visible()
    pending.pop().fulfill(json=messages)
    expect(page.locator(".outbox-item")).to_have_count(4)
    pending.pop().fulfill(json={"outbox": []})
    page.wait_for_timeout(150)
    expect(page.locator(".outbox-item")).to_have_count(4)
    expect(page.locator("#dialog-close")).to_be_focused()
    assert page.locator(".outbox-item .status").evaluate_all("""els => els.every(e =>
        e.getBoundingClientRect().height <= parseFloat(getComputedStyle(e).lineHeight) + 1)""")
    assert page.locator(".drawer-body").evaluate("e => e.scrollWidth <= e.clientWidth + 1")
    page.screenshot(path=str(output / f"after-outbox-status-{width}.png"))
    page.keyboard.press("Escape")
    page.unroute(outbox)
    page.route(outbox, lambda route: route.fulfill(status=503))
    open_menu(page)
    page.locator("#ob").click()
    expect(page.locator("#outbox-retry")).to_be_visible()
    expect(page.locator(".drawer-body")).not_to_have_attribute("aria-busy", "true")
    page.unroute(outbox)
    page.locator("#outbox-retry").click()
    expect(page.locator(".outbox-item")).to_have_count(1)
    page.keyboard.press("Escape")
    # Session expiry during startup recovery must still lead to the login form.
    page.route(overview, lambda route: route.fulfill(status=503))
    page.reload()
    expect(page.locator("#startup-retry")).to_be_visible()
    page.unroute(overview)
    page.route(overview, lambda route: route.fulfill(status=401))
    page.locator("#startup-retry").click()
    expect(page.locator("#tok")).to_be_visible()
    expect(page.locator("#startup-retry")).to_have_count(0)
    page.unroute(overview)
    page.locator("#tok").fill("fixture-token")
    page.locator("#go").click()
    expect(page.locator('.card[data-id="T-8"]')).to_be_attached()
    return {"initial_retry": "passed", "background_error_preserves_board": "passed",
            "abandoned_outbox_preserves_form": "passed", "latest_outbox_wins": "passed",
            "outbox_retry": "passed", "status_labels_single_line": "passed", "expired_session_login": "passed"}


def check_dashboard(page, width, requests, tasks, output):
    drawer = page.get_by_role("dialog")
    expect(drawer.get_by_role("heading", name="描述", exact=True)).to_be_visible()
    for selector in ("h3", "strong", "code", "pre", "ul li", 'a[href^="https://example.com/build/"]'):
        assert drawer.locator(f".markdown {selector}").count() > 0, selector
    text = drawer.inner_text()
    assert "###" not in text and "**" not in text and "`" not in text
    expect(drawer.get_by_role("button", name="确认完成")).to_be_visible()
    expect(drawer.get_by_role("button", name="打回重做")).to_be_visible()
    expect(drawer.get_by_role("button", name="仅重试审查")).to_have_count(0)
    page.locator("#tab-attachments").click()
    expect(drawer.locator(".attachment-list li")).to_have_count(2)
    expect(drawer.locator(".attachment-list")).to_contain_text("2048 字节 · image/png")
    expect(drawer.locator(".attachment-list a").first).to_have_attribute("href", "/api/ui/tasks/T-8/attachments/fixture-shot")
    expect(drawer.locator(".attachment-list img")).to_have_count(1)
    expect(drawer.locator(".attachment-list img")).to_have_attribute("loading", "lazy")
    expect(drawer.locator(".attachment-list img")).to_have_attribute("src", "/api/ui/tasks/T-8/attachments/fixture-shot?preview=1")
    assert drawer.locator(".attachment-list [onerror]").count() == 0
    assert page.evaluate("window.__attachmentXss === undefined")
    expect(drawer.locator(".attachment-save")).to_have_attribute("download", "")
    preview = page.locator("#preview-fixture-shot")
    preview.click()
    lightbox = page.locator("#lightbox")
    expect(lightbox).to_be_visible()
    expect(page.locator("#preview-close")).to_be_focused()
    # Cached dimensions can be ready before onload reveals/enables the viewer.
    expect(page.locator("#preview-image")).to_be_visible()
    expect(page.locator("#preview-zoom-in")).to_be_enabled()
    assert page.locator(".drawer").evaluate("e => e.inert")
    lightbox.locator("a[download]").focus()
    page.keyboard.press("Shift+Tab")
    expect(page.locator("#preview-zoom-in")).to_be_focused()
    page.keyboard.press("Tab")
    expect(lightbox.locator("a[download]")).to_be_focused()
    page.locator("#preview-close").focus()
    # Refreshing the background task never replaces the preview or steals focus.
    page.evaluate("showDetail('T-8')")
    expect(lightbox).to_be_visible()
    expect(page.locator("#preview-close")).to_be_focused()
    page.keyboard.press("Escape")
    expect(lightbox).to_have_count(0)
    expect(preview).to_be_focused()
    expect(drawer).to_be_visible()
    preview.click()
    page.locator(".lightbox-stage").click(position={"x": 2, "y": 2})
    expect(lightbox).to_have_count(0)
    expect(preview).to_be_focused()
    close = page.get_by_role("button", name="关闭面板")
    close_box = close.bounding_box()
    assert close_box["width"] >= 32 and close_box["height"] >= 32
    metrics = page.evaluate("""() => ({viewport: innerWidth,
        document: document.documentElement.scrollWidth,
        drawer: document.querySelector('.drawer').clientWidth,
        drawerScroll: document.querySelector('.drawer').scrollWidth,
        markdownOverflow: [...document.querySelectorAll('.drawer .markdown')].some(e => e.scrollWidth > e.clientWidth + 1),
        close: {width: document.querySelector('#dialog-close').offsetWidth, height: document.querySelector('#dialog-close').offsetHeight}
    })""")
    assert metrics["viewport"] == width
    assert metrics["document"] <= width
    assert metrics["drawerScroll"] <= metrics["drawer"] + 1
    assert not metrics["markdownOverflow"]
    # Bare URLs, code blocks, and inline code must also fit in the preview.
    long_url = "https://example.com/" + "long-segment" * 60
    page.evaluate("""url => {
        const host = document.createElement('div'); host.id = 'long-url-probe';
        host.className = 'markdown'; host.innerHTML = md(url + '\\n\\n`' + url + '`\\n\\n```text\\n' + url + '\\n```');
        document.querySelector('.drawer-body').append(host);
        document.querySelector('.card-summary').innerHTML = md(url);
    }""", long_url)
    assert page.locator('#long-url-probe a').count() == 1
    assert page.evaluate("""() => [...document.querySelectorAll('#long-url-probe, #long-url-probe pre, .card-summary')]
        .every(e => e.scrollWidth <= e.clientWidth + 1)""")
    # A background refresh must not destroy an open dialog.
    page.evaluate("load()")
    expect(drawer).to_be_visible()
    close.focus()
    page.keyboard.press("Shift+Tab")
    assert drawer.evaluate("e => e.contains(document.activeElement)")
    page.keyboard.press("Tab")
    expect(close).to_be_focused()

    # Raw HTML is displayed literally; unsafe URLs cannot become navigable links.
    payload = ('<img src=x onerror="window.__xss=1"><script>window.__xss=2</script>\n\n'
               '[坏链接](javascript:alert%281%29) [编码](jav&#x61;script:alert%281%29) '
               '[数据](data:text/html,evil) [好链接](https://example.com)\n\n'
               '![图片](https://example.com/tracker.png)\n\n'
               '<svg onload="window.__xss=3"></svg>')
    page.evaluate("""payload => {
        const host = document.createElement('div'); host.id = 'security-probe';
        host.innerHTML = md(payload); document.querySelector('.drawer-body').append(host);
    }""", payload)
    probe = page.locator("#security-probe")
    assert probe.locator("img, script, svg, iframe, style, [onerror], [onload]").count() == 0
    assert probe.locator("a").count() == 1
    assert page.evaluate("window.__xss === undefined")
    assert page.evaluate("""() => ['javascript:alert(1)', 'jav&#97;script:alert(1)', 'java\\nscript:alert(1)',
        'data:text/html,evil', 'vbscript:evil', 'file:///etc/passwd'].every(u => safeUrl(u) === null)""")
    assert page.evaluate("safeUrl('https://example.com') === 'https://example.com/'")
    page.keyboard.press("Escape")
    expect(drawer).not_to_be_visible()
    expect(page.locator('.card[data-id="T-8"]')).to_be_focused()
    page.evaluate("load()")
    expect(page.locator('.card[data-id="T-8"]')).to_be_focused()
    # Card previews must remain bounded even when the first block contains a long hash.
    board_metrics = page.evaluate("""() => ({
        document: document.documentElement.scrollWidth,
        cardsOverflow: [...document.querySelectorAll('.card')].some(e => e.scrollWidth > e.clientWidth + 1),
        summaryHeights: [...document.querySelectorAll('.card-summary')].map(e => e.getBoundingClientRect().height),
        summaryClamps: [...document.querySelectorAll('.card-summary')].map(e => getComputedStyle(e).webkitLineClamp),
        actionRows: [...document.querySelectorAll('.actions button')].map(e => e.getBoundingClientRect().top + scrollY),
        workersWrapWords: [...document.querySelectorAll('.worker > span, .worker b, .worker time')].some(e => getComputedStyle(e).whiteSpace !== 'nowrap')
    })""")
    assert board_metrics["document"] <= width
    assert not board_metrics["cardsOverflow"]
    assert max(board_metrics["summaryHeights"]) <= 110
    assert set(board_metrics["summaryClamps"]) == {"2"}
    assert len(set(board_metrics["actionRows"])) == 1
    assert not board_metrics["workersWrapWords"]
    expect(page.locator('[data-heartbeat]').first).to_contain_text("心跳")
    assert page.evaluate("relativeTime(null)") == "时间未知"
    expect(page.locator(".column")).to_have_count(4)
    expect(page.locator('.draft-group .card[data-status="draft"]')).to_have_count(1)
    task_card(page, "T-8").click()
    page.locator("#tab-related").click()
    page.locator('[data-open="T-5"]').click()
    expect(page.locator(".drawer-kicker")).to_have_text("T-5")
    page.keyboard.press("Escape")
    task_card(page, "T-8").click()
    page.locator("#tab-related").click()
    page.locator('[data-open="T-9"]').click()
    page.get_by_role("button", name="批准执行").click()
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    assert ("/api/ui/tasks/T-9/approve", {}) in requests
    page.keyboard.press("Escape")
    # Keyboard activation and feedback use the same existing API paths/payloads.
    task_card(page, "T-8").focus()
    page.keyboard.press("Enter")
    page.get_by_role("button", name="打回重做").click()
    page.locator("#feedback-text").fill("补充回归测试")
    page.get_by_role("button", name="提交反馈").click()
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    expect(page.locator("#notice")).to_have_text("任务已更新。")
    assert ("/api/ui/tasks/T-8/rework", {"feedback": "补充回归测试"}) in requests
    page.keyboard.press("Escape")
    expect(page.locator('.card[data-id="T-8"]')).to_be_focused()
    task_card(page, "T-6").click()
    page.get_by_role("button", name="答复问题").click()
    expect(page.locator(".question strong")).to_have_text("预发布环境")
    expect(page.locator("#clarification-answer")).to_be_focused()
    page.locator("#clarification-answer").fill("使用预发布环境")
    page.get_by_role("button", name="提交答复").click()
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    expect(page.locator("#notice")).to_have_text("任务已更新。")
    assert ("/api/ui/tasks/T-6/clarify", {"answer": "使用预发布环境"}) in requests
    page.keyboard.press("Escape")
    open_menu(page)
    page.locator("#ob").click()
    expect(page.get_by_role("heading", name="发件箱", exact=True)).to_be_visible()
    expect(page.locator(".outbox-item")).to_contain_text("已发送")
    page.keyboard.press("Escape")
    # Exercise the remaining existing actions without changing the API contract.
    tasks[0]["status"] = "in_review"
    tasks[3]["status"] = "draft"
    page.evaluate("load()")
    task_card(page, "T-8").click()
    page.get_by_role("button", name="确认完成").click()
    expect(page.locator(".detail-status .status")).to_have_text("已完成")
    assert ("/api/ui/tasks/T-8/complete", {"note": ""}) in requests
    page.keyboard.press("Escape")
    task_card(page, "T-5").click()
    page.get_by_role("button", name="批准执行").click()
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    assert ("/api/ui/tasks/T-5/approve", {}) in requests
    page.get_by_role("button", name="取消任务", exact=True).click()
    page.locator("#feedback-text").fill("范围调整")
    page.get_by_role("button", name="确认取消").click()
    expect(page.locator(".detail-status .status")).to_have_text("已取消")
    assert ("/api/ui/tasks/T-5/cancel", {"reason": "范围调整"}) in requests
    page.keyboard.press("Escape")
    # Only an eligible failed review offers a separate retry. It is the primary
    # action, sends no rework feedback and displays its audit event afterwards.
    tasks[0].update(status="failed", workflow_type="dev_review", current_stage="review", stage="review",
                    stage_executor="antigravity", session_refs={"dev": {"branch_name": "agent/T-8"}})
    page.evaluate("load()")
    task_card(page, "T-8").click()
    retry = page.get_by_role("button", name="仅重试审查", exact=True)
    expect(retry).to_be_visible()
    expect(retry).to_have_class("btn btn-primary")
    expect(page.get_by_role("button", name="重新执行", exact=True)).to_have_class("btn ")
    assert page.evaluate("document.querySelector('.drawer').scrollWidth <= document.querySelector('.drawer').clientWidth")
    page.screenshot(path=str(output / f"after-retry-review-{width}.png"))
    retry.focus()
    page.keyboard.press("Enter")
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    page.locator("#tab-events").click()
    expect(page.locator(".timeline")).to_contain_text("单独重试阶段")
    assert tasks[0]["current_stage"] == "review"
    assert ("/api/ui/tasks/T-8/retry-review", {}) in requests
    expect(page.get_by_role("button", name="仅重试审查", exact=True)).to_have_count(0)
    page.keyboard.press("Escape")
    # The completely empty board still provides a usable starting point.
    page.evaluate("state.tasks = []; state.workers = []; renderBoard()")
    expect(page.locator(".worker-panel")).to_contain_text("暂无执行节点")
    expect(page.locator("#board-content > .empty-state")).to_contain_text("暂无任务")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.evaluate("load()")
    return {**metrics, **board_metrics}


def check_detail_refresh(page, width, requests, tasks, output):
    """Exercise real fetch/render/focus behavior with synthetic data and a browser clock."""
    task = next(t for t in tasks if t["id"] == "T-7")
    pattern = "**/api/ui/tasks/T-7"
    drawer = page.get_by_role("dialog")
    body = page.locator(".drawer-body")
    refresh = page.locator("#a-refresh")
    close = page.locator("#dialog-close")
    card = page.locator('.card[data-id="T-7"]')
    count = lambda: sum(path == "/api/ui/tasks/T-7" for path, _ in requests)
    page.clock.install()
    page.clock.pause_at(datetime.now(timezone.utc) + timedelta(seconds=1))
    task_card(page, "T-7").click()
    expect(refresh).to_be_visible()
    expect(close).to_be_focused()
    refresh.focus()
    body.evaluate("e => e.scrollTop = 180")

    def expect_position(focus, scroll=180):
        expect(focus).to_be_focused()
        assert body.evaluate("e => e.scrollTop") == scroll

    def tick(message, milliseconds=5000):
        task["last_progress_message"] = message
        task["last_progress_at"] = datetime.now(timezone.utc).isoformat()
        with page.expect_response(pattern):
            page.clock.run_for(milliseconds)
        expect(page.locator(".detail-footer-context")).to_contain_text(message)

    # The five-second schedule really fetches and renders new data on each tick.
    initial = count()
    page.clock.run_for(4999)
    assert count() == initial
    for index in range(3):
        tick(f"自动刷新 {index + 1}", 1 if index == 0 else 5000)
        expect_position(refresh)
    assert count() == initial + 3
    page.screenshot(path=str(output / f"after-detail-refresh-{width}.png"))

    # Keyboard activation of manual refresh keeps context and restarts the timer.
    task["last_progress_message"] = "手动刷新"
    with page.expect_response(pattern):
        page.keyboard.press("Enter")
    expect(page.locator(".detail-footer-context")).to_contain_text("手动刷新")
    expect_position(refresh)
    tick("手动刷新后的自动刷新")
    expect_position(refresh)

    # Links without IDs are also valid focus targets, including downloads.
    for selector in ('.markdown a[href^="https://example.com/build/"]',
                     '.artifacts a', '.attachment-list a'):
        page.locator("#tab-attachments" if selector == ".attachment-list a" else "#tab-result").click()
        link = drawer.locator(selector).first
        link.focus()
        body.evaluate("e => e.scrollTop = 340")
        tick(f"保留链接焦点 {selector}")
        expect_position(link, 340)
    close.focus()
    body.evaluate("e => e.scrollTop = 180")
    tick("保留关闭按钮焦点")
    expect_position(close)

    pending = []

    def hold(route):
        # Snapshot the response now so an older request can carry older data.
        pending.append((route, json.dumps(detail_fixture(task))))

    def begin_request(name):
        before = len(pending)
        with page.expect_request(pattern):
            page.evaluate(f"void (window.{name} = showDetail('T-7'))")
        deadline = time.monotonic() + 5
        while len(pending) == before and time.monotonic() < deadline:
            page.wait_for_timeout(10)
        assert len(pending) == before + 1

    def finish_request(name, index=0):
        route, response = pending.pop(index)
        route.fulfill(body=response, content_type="application/json")
        # Await the actual showDetail promise, including its render/expiry guard.
        page.evaluate(f"window.{name}")

    page.route(pattern, hold)
    refresh.focus()
    body.evaluate("e => e.scrollTop = 180")
    begin_request("slowDetail")
    link = drawer.locator('.attachment-list a').first
    link.focus()
    body.evaluate("e => e.scrollTop = 420")
    finish_request("slowDetail")
    expect_position(link, 420)

    # A newer request wins even if an older response arrives last.
    task["last_progress_message"] = "过期进度"
    begin_request("olderDetail")
    task["last_progress_message"] = "最新进度"
    begin_request("newerDetail")
    finish_request("newerDetail", 1)
    finish_request("olderDetail")
    expect(page.locator(".detail-footer-context")).to_contain_text("最新进度")
    expect_position(link, 420)

    # A late response cannot replace a feedback form or its current input.
    begin_request("formDetail")
    page.locator("#a-cancel").click()
    page.locator("#feedback-text").fill("保留尚未提交的原因")
    finish_request("formDetail")
    expect(page.locator("#feedback-text")).to_have_value("保留尚未提交的原因")
    expect(page.locator("#feedback-text")).to_be_focused()
    page.clock.run_for(15000)
    expect(page.locator("#feedback-text")).to_have_value("保留尚未提交的原因")
    page.unroute(pattern, hold)
    page.locator("#feedback-back").click()
    expect(refresh).to_be_visible()
    expect_position(close, 0)

    # Closing or navigating to another task invalidates a pending response.
    page.route(pattern, hold)
    begin_request("closedDetail")
    page.keyboard.press("Escape")
    finish_request("closedDetail")
    expect(drawer).not_to_be_visible()
    expect(card).to_be_focused()
    page.unroute(pattern, hold)
    task_card(page, "T-7").click()
    expect(refresh).to_be_visible()
    page.route(pattern, hold)
    begin_request("previousTaskDetail")
    page.evaluate("showDetail('T-8')")
    finish_request("previousTaskDetail")
    expect(page.locator(".drawer-kicker")).to_have_text("T-8")
    expect_position(close, 0)
    page.keyboard.press("Escape")
    expect(card).to_be_focused()
    page.unroute(pattern, hold)

    # Actions follow the latest status; a removed focused action has a safe fallback.
    task_card(page, "T-7").click()
    expect(refresh).to_be_visible()
    refresh.focus()
    body.evaluate("e => e.scrollTop = 180")
    task["status"] = "in_review"
    tick("等待验收")
    expect(page.locator(".detail-status .status")).to_have_text("待验收")
    expect(refresh).to_have_count(0)
    expect_position(close)
    expect(page.locator("#a-done")).to_be_visible()
    expect(page.locator("#a-rework")).to_be_visible()
    stopped = count()
    page.clock.run_for(15000)
    assert count() == stopped
    page.keyboard.press("Shift+Tab")
    assert drawer.evaluate("e => e.contains(document.activeElement)")
    page.keyboard.press("Tab")
    expect(close).to_be_focused()
    page.locator("#a-done").click()
    expect(page.locator(".detail-status .status")).to_have_text("已完成")
    assert ("/api/ui/tasks/T-7/complete", {"note": ""}) in requests
    page.keyboard.press("Escape")
    expect(card).to_be_focused()

    # A 401 from an automatic refresh closes the drawer and stops further polling.
    task["status"] = "running"
    page.evaluate("load()")
    task_card(page, "T-7").click()
    expect(refresh).to_be_visible()
    page.route(pattern, lambda route: route.fulfill(status=401, json={"detail": "unauthorized"}))
    with page.expect_response(pattern):
        page.clock.run_for(5000)
    expect(page.locator("#tok")).to_be_visible()
    expect(page.locator("#login-error")).to_have_text("登录已过期，请重新输入管理令牌。")
    expect(drawer).not_to_be_visible()
    assert not page.evaluate("state.authenticated")
    assert page.evaluate("detailTimer === null")
    page.clock.run_for(15000)
    expect(page.locator("#tok")).to_be_visible()
    page.unroute(pattern)
    page.locator("#tok").fill("fixture-token")
    page.locator("#go").click()
    expect(card).to_be_visible()
    return {"automatic_refreshes": 3, "scroll_top": 180, "checks": "passed"}


def check_large_detail(page, tasks, width, output):
    """26 files / 100 events: lazy tabs, retained pagination and nested-dialog focus."""
    task = next(t for t in tasks if t["id"] == "T-7")
    task["status"] = "running"
    data = detail_fixture(dict(task, description=MARKDOWN * 12, result_summary=MARKDOWN * 12))
    image_name = '<svg onload="window.__attachmentXss=2">截图.png'
    data["attachments"] = [dict(id=f"large-{i}", name=image_name if i == 0 else f"截图 {i}.png" if i < 22 else f"日志 {i}.txt",
        media_type="image/png" if i < 22 else "text/plain", size_bytes=100) for i in range(26)]
    data["events"] = [dict(actor="codex", event_type="progress", content=f"事件 {i}：" + MARKDOWN,
        created_at="2026-12-06T10:30:00+00:00") for i in range(100)]
    pattern = "**/api/ui/tasks/T-7"
    page.route(pattern, lambda route: route.fulfill(json=data))
    task_card(page, "T-7").click()
    expect(page.locator("#detail-description .markdown strong").first).to_be_visible()
    expect(page.locator("#detail-result .markdown")).to_have_count(1)
    expect(page.locator(".attachment-list")).to_have_count(0)
    assert page.locator(".timeline > li").count() == 0
    page.locator("#tab-attachments").click()
    expect(page.locator("#detail-attachments h3")).to_have_text("附件（26）")
    expect(page.locator(".attachment-list > li")).to_have_count(6)
    offset = page.locator("#detail-attachments h3").evaluate("e => e.getBoundingClientRect().top")
    assert offset < page.viewport_size["height"]
    page.locator("#attachments-more").click()
    expect(page.locator(".attachment-list > li")).to_have_count(12)
    page.locator("#tab-result").click()
    expect(page.locator("#detail-result .markdown strong").first).to_be_attached()
    page.locator("#tab-events").click()
    expect(page.locator(".timeline > li")).to_have_count(100)
    expect(page.locator("#events-more")).to_have_count(0)
    expect(page.locator("#tab-events .tab-count")).to_have_text("100")
    page.locator("#tab-events").focus()
    page.locator(".drawer-body").evaluate("e => e.scrollTop = 340")
    page.evaluate("showDetail('T-7')")
    expect(page.locator("#tab-events")).to_be_focused()
    assert page.locator(".drawer-body").evaluate("e => e.scrollTop") == 340
    expect(page.locator(".timeline > li")).to_have_count(100)
    page.locator("#tab-attachments").click()
    expect(page.locator(".attachment-list > li")).to_have_count(12)
    preview = page.locator("#preview-large-0")
    preview.click()
    page.wait_for_function("document.querySelector('#preview-image').naturalWidth > 0")
    expect(page.locator("#lightbox-title")).to_have_text(image_name)
    assert page.locator("#lightbox [onload], #lightbox [onerror]").count() == 0
    assert page.evaluate("window.__attachmentXss === undefined")
    data["task"]["last_progress_message"] = "预览打开期间更新"
    with page.expect_response(pattern):
        page.clock.run_for(5000)
    expect(page.locator(".detail-footer-context")).to_contain_text("预览打开期间更新")
    expect(page.locator("#preview-close")).to_be_focused()
    page.screenshot(path=str(output / f"after-lightbox-{width}.png"))
    page.locator("#preview-close").click()
    expect(preview).to_be_focused()
    # Inactive tabs stay lazy and retain their loaded counts during polling.
    page.locator("#tab-result").click()
    page.evaluate("showDetail('T-7')")
    assert page.locator(".timeline > li").count() == 0
    page.locator("#tab-events").click()
    expect(page.locator(".timeline > li")).to_have_count(100)
    page.locator("#tab-attachments").click()
    while page.locator("#attachments-more").is_visible():
        page.locator("#attachments-more").click()
    expect(page.locator(".attachment-list > li")).to_have_count(26)
    expect(page.locator(".attachment-list img")).to_have_count(22)
    expect(page.locator(".attachment-link[download]")).to_have_count(4)
    data["attachments"][0]["id"] = "large-error"
    image_pattern = "**/api/ui/tasks/T-7/attachments/large-error?preview=1"
    page.route(image_pattern, lambda route: route.fulfill(status=500))
    page.evaluate("showDetail('T-7')")
    page.locator("#preview-large-error").scroll_into_view_if_needed()
    expect(page.locator("#preview-large-error .thumbnail-error")).to_be_visible()
    page.locator("#preview-large-error").click()
    expect(page.locator("#preview-status")).to_have_text("图片暂时无法预览，请下载查看。")
    page.screenshot(path=str(output / f"after-preview-error-{width}.png"))
    page.keyboard.press("Escape")
    expect(page.locator("#preview-large-error")).to_be_focused()
    page.unroute(image_pattern)
    page.keyboard.press("Escape")
    page.unroute(pattern)

    # Slow initial requests show a closeable shell, and late responses stay closed.
    pending = []
    page.route(pattern, lambda route: pending.append(route))
    task_card(page, "T-7").click()
    expect(page.locator(".detail-loading")).to_be_visible()
    expect(page.locator("#dialog-close")).to_be_focused()
    page.keyboard.press("Escape")
    for route in pending:
        route.fulfill(json=data)
    expect(page.locator("#ov")).to_have_count(0)
    page.unroute(pattern)
    page.route(pattern, lambda route: route.fulfill(status=500))
    task_card(page, "T-7").click()
    expect(page.locator("#detail-retry")).to_be_visible()
    page.unroute(pattern)
    page.locator("#detail-retry").click()
    expect(page.locator(".detail-status")).to_be_visible()
    page.keyboard.press("Escape")
    return {"attachments": 26, "images": 22, "events_first_page": 100, "attachment_viewport_y": offset, "checks": "passed"}


def check_forms(page, requests):
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    expect(page.get_by_role("heading", name="新建任务", exact=True)).to_be_visible()
    page.locator("#c-title").fill("验证中文任务表单")
    page.locator("#c-desc").fill("**描述**")
    page.locator("#c-ac").fill("- 通过测试")
    page.locator("#c-wf").select_option("dev_review")
    page.locator("#c-pr").select_option("P0")
    page.locator("#c-repo").fill("agent-todo")
    page.locator("#c-caps").fill("codex, local-dev, ")
    page.locator("#c-go").click()
    expect(page.get_by_role("dialog")).not_to_be_visible()
    assert ("/api/ui/tasks", {"title": "验证中文任务表单", "description": "**描述**", "acceptance_criteria": "- 通过测试",
            "workflow_type": "dev_review", "priority": "P0", "repo": "agent-todo", "required_capabilities": ["codex", "local-dev"]}) in requests
    open_menu(page)
    page.locator("#out").click()
    expect(page.locator("#tok")).to_be_visible()
    page.locator("#tok").fill("invalid")
    page.locator("#go").click()
    expect(page.locator("#login-error")).to_have_text("管理令牌无效，请重新输入。")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--baseline-css", type=Path)
    parser.add_argument("--output-dir", type=Path, help="Screenshots/checks outside git (use the task scratch directory)")
    parser.add_argument("--widths", type=int, nargs="+", default=[1440, 390], help="Viewport widths to check")
    args = parser.parse_args()
    run(args.baseline, args.baseline_css, args.output_dir, args.widths)
