"""Dashboard integration and visual checks with synthetic API responses only.

uv run --with playwright python tests/browser_dashboard.py --output-dir <scratch>/browser
uv run --with playwright playwright install chromium  # first run only
Use --baseline to capture origin/main without changing the working tree.
"""
from __future__ import annotations

import argparse
import base64
import json
import subprocess
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
HUB_VERSION = {"sha": "6666cac", "package_version": "0.1.0"}
LONG = "a9f3e1c7" * 35
MARKDOWN = "**界面实现已完成。**\n\n- 明暗主题与状态筛选已验证\n- 保留现有工作流与审批接口\n- 下一步：人工验收\n\n[查看构建](https://example.com/build/8)"
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a9AAAAABJRU5ErkJggg==")


class DashboardFixture:
    def __init__(self, source_ref=None):
        self.source_ref = source_ref
        self.authenticated = False
        self.requests = []
        self.fail_once = None
        self.pending = None
        self.held_routes = []
        now = datetime.now(timezone.utc)
        rows = [
            ("T-10", "AgentHub 任务空间：设计评审", "in_review", "design_first", "codex", "osaka-a1-01"),
            ("T-8", "任务列表与看板实现", "in_review", "dev_review", "codex", "osaka-a1-01"),
            ("T-6", "确认执行环境与发布范围", "blocked", "simple", "codex", "osaka-a1-01"),
            ("T-7", "适配执行器的会话恢复", "running", "dev_review", "codex", "osaka-a1-01"),
            ("T-12", "独立检查：主题与键盘导航", "running", "simple", "cue", "cue-sandbox-default"),
            ("T-5", "补充工作流集成测试", "queued", "dev_review", "codex", None),
            ("T-11", "研究：执行节点的能力边界", "queued", "research", "antigravity", None),
            ("T-9", "提案：补充图片格式支持", "draft", "simple", "codex", None),
            ("T-4", "完善任务通知与结果归档", "done", "simple", "codex", "mac-local"),
            ("T-2", "审查执行中断", "failed", "dev_review", "antigravity", "mac-local"),
            ("T-1", "旧版看板探索", "cancelled", "simple", None, None),
            ("T-3", "统一任务状态转换", "done", "dev_review", "codex", "osaka-a1-01"),
            ("T-13", "Hub 与 Worker 运行版本追踪", "done", "dev_review", "codex", "osaka-a1-01"),
            ("T-14", "文档排版与可读性检查", "done", "research", "antigravity", "mac-local"),
        ]
        self.tasks = []
        for index, (tid, title, status, workflow, executor, worker) in enumerate(rows):
            stage = "design_review" if tid == "T-10" else "review" if tid in {"T-8", "T-2"} else "research" if workflow == "research" else "dev" if workflow == "dev_review" else "execute"
            self.tasks.append(dict(id=tid, title=title, status=status, workflow_type=workflow, priority="P0" if tid == "T-6" else "P2" if status in {"draft", "queued", "cancelled"} else "P1",
                executor=executor, stage_executor=executor, worker_id=worker, stage=stage, current_stage=stage,
                repo="agent-todo", needs_human=status == "blocked", review_round=0, max_review_rounds=2, include_review=False,
                description="为 AgentHub 实现紧凑的任务工作空间。保留现有任务流程，支持桌面与移动端访问。",
                acceptance_criteria="- 明暗主题清晰可读\n- 任务、节点与版本信息可见\n- 审批与澄清使用现有接口",
                result_summary=MARKDOWN if status in {"done", "in_review"} else "",
                last_progress_message={"in_review": "结果已就绪，等待审批与验收", "running": "已复现问题，正在验证修复", "blocked": "等待确认执行环境与范围", "done": "回归通过，已提交结果", "failed": "执行中断，可单独重试审查"}.get(status, ""),
                updated_at=(now - timedelta(minutes=index * 7)).isoformat(),
                finished_at=(now - timedelta(minutes=index * 7)).isoformat() if status in {"done", "failed", "cancelled"} else None,
                started_at=(now - timedelta(minutes=12)).isoformat() if status == "running" else None,
                last_progress_at=(now - timedelta(seconds=30)).isoformat() if status == "running" else None,
                artifacts={"branch_name": "agent/fixture", "commit_sha": "6666cac", "pr_url": "https://example.com/pull/8"},
                blocking_question="本次检查是否使用 **预发布环境**？" if status == "blocked" else None))
        generated_statuses = (
            ["draft"] * 2 + ["queued"] * 3 + ["running"] * 4 + ["blocked"]
            + ["in_review"] * 6 + ["done"] * 2 + ["failed"]
            + ["done"] * 199 + ["failed"] * 26 + ["cancelled"] * 56
        )
        for index, status in enumerate(generated_statuses):
            task_id = f"T-{index + 15}"
            recent_terminal = index in {30, 31, 32}
            finished_at = None
            if status in {"done", "failed", "cancelled"}:
                finished_at = (now - timedelta(hours=2 if recent_terminal else 40 * 24)).isoformat()
            updated_at = (now - timedelta(hours=2)).isoformat()
            if task_id == "T-314":
                updated_at = (now - timedelta(minutes=2)).isoformat()
            self.tasks.append(dict(id=task_id, title=f"归档需求 {task_id}", status=status,
                workflow_type="simple", priority="P2", executor="codex", stage_executor="codex",
                worker_id=None, stage="execute", current_stage="execute", repo="agent-todo",
                needs_human=status == "blocked", review_round=0, max_review_rounds=2,
                include_review=False, description="生成的 314 项列表规模验收数据。",
                acceptance_criteria="验证状态计数、历史搜索与分批加载。", result_summary="",
                last_progress_message="", updated_at=updated_at, finished_at=finished_at,
                started_at=None, last_progress_at=None, artifacts={}, blocking_question=None))
        self.tasks.extend([
            dict(id="M-1", title="漫读运行任务", status="running", workflow_type="simple", priority="P1",
                executor="codex", stage_executor="codex", worker_id="osaka-a1-01", stage="execute",
                current_stage="execute", repo="rss-pipeline", updated_at=now.isoformat(), finished_at=None,
                started_at=now.isoformat(), needs_human=False, review_round=0, result_summary=""),
            dict(id="M-2", title="漫读排队任务", status="queued", workflow_type="simple", priority="P1",
                executor="codex", stage_executor="codex", worker_id="mandou-worker", stage="execute",
                current_stage="execute", repo="rss-pipeline", updated_at=now.isoformat(), finished_at=None,
                needs_human=False, review_round=0, result_summary=""),
            dict(id="X-1", title="测试空间任务", status="running", workflow_type="simple", priority="P1",
                executor="codex", stage_executor="codex", worker_id="testbox-worker", stage="execute",
                current_stage="execute", repo="testbox", updated_at=now.isoformat(), finished_at=None,
                started_at=now.isoformat(), needs_human=False, review_round=0, result_summary=""),
        ])
        self.workers = [
            dict(id=name, capabilities=caps, online=online, running_count=count, max_concurrency=capacity,
                last_heartbeat_at=(now - timedelta(seconds=age)).isoformat(), version=version, version_mismatch=mismatch)
            for name, caps, online, count, capacity, age, version, mismatch in [
                ("osaka-a1-01", ["codex", "antigravity", "server-ops"], True, 1, 3, 3, HUB_VERSION.copy(), False),
                ("mac-local", ["codex", "antigravity", "local-dev"], True, 0, 2, 6, HUB_VERSION.copy(), False),
                ("cue-sandbox-default", ["cue", "sandbox"], True, 1, 1, 12, {"sha": "ac6247e", "package_version": "0.1.0"}, True),
            ]]
        for name in ("mandou-worker", "testbox-worker"):
            self.workers.append(dict(id=name, name=name, capabilities=["codex"], online=True,
                running_count=0, max_concurrency=2, last_heartbeat_at=now.isoformat(), version=HUB_VERSION.copy(),
                version_mismatch=False, executor_concurrency={"codex": 2}, running_by_executor={"codex": 0}))
        self.workers[0].update(executor_concurrency={"codex": 5}, running_by_executor={"codex": 1})
        self.workers[1].update(executor_concurrency={"codex": 2, "antigravity": 1}, running_by_executor={"codex": 0, "antigravity": 0})
        self.workers[2].update(executor_concurrency={"cue": 1}, running_by_executor={"cue": 1})
        self.events = {t["id"]: [dict(id=i, actor="executor:fixture", event_type="progress", content=f"验证进度 {i}：检查任务工作流与界面。", created_at=(now - timedelta(seconds=(231-i)*45)).isoformat())
            for i in range(1, 231 if t["id"] == "T-7" else 17)] for t in self.tasks}
        for tid in ["T-10", "T-8", "T-6"]:
            self.events[tid][-1].update(event_type="stage_completed", content="**阶段完成**，等待审批或验收。")
            self.events[tid][1].update(event_type="clarification_requested", content="本轮是否调整仓库和内部包名？")
            self.events[tid][2].update(event_type="clarification_answered", content="只调整产品品牌，仓库和内部包名保持原样。")
        self.attachments = {t["id"]: [
            dict(id="fixture-shot", name="界面检查.png", size_bytes=2048, media_type="image/png"),
            dict(id="fixture-log", name="browser-checks.log", size_bytes=1224, media_type="text/plain"),
        ] for t in self.tasks}
        self.attachments["T-10"] = [dict(id="fixture-design", name="AgentHub-design.html", size_bytes=351375, media_type="text/html")]

    def task(self, tid):
        return next(t for t in self.tasks if t["id"] == tid)

    def detail(self, tid, query):
        events = self.events[tid]
        cursor = int(query.get("events_before_id", ["999999"])[0])
        candidates = [e for e in events if e["id"] < cursor]
        selected = candidates[-100:]
        more = len(candidates) > len(selected)
        return dict(task=self.task(tid), events=selected, events_total=len(events), has_more=more,
            next_cursor=selected[0]["id"] if more else None, attachments=self.attachments[tid],
            children=[dict(id="T-5", title="补充工作流集成测试", status="queued")] if tid == "T-8" else [], proposals=[])

    def route(self, route):
        parsed = urlparse(route.request.url)
        path, query = parsed.path, parse_qs(parsed.query)
        if path.startswith("/api/"):
            body = route.request.post_data_json
            self.requests.append((path, body, query))
            if self.fail_once and self.fail_once(route.request):
                self.fail_once = None
                return route.fulfill(status=503, json={"detail": "fixture unavailable"})
            if self.pending and self.pending(route.request):
                self.held_routes.append(route)
                return
            if path == "/api/auth/login":
                self.authenticated = body["token"] == "fixture-token"
                return route.fulfill(status=200 if self.authenticated else 401, json={"ok": self.authenticated})
            if path == "/api/auth/logout":
                self.authenticated = False
                return route.fulfill(json={"ok": True})
            if not self.authenticated:
                return route.fulfill(status=401, json={"detail": "unauthorized"})
            if path == "/api/ui/overview":
                for worker in self.workers:
                    if worker["online"]:
                        worker["last_heartbeat_at"] = (datetime.now(timezone.utc) - timedelta(seconds=3)).isoformat()
                spaces = [dict(id="agenthub", name="AgentHub", mark="A", source="agent-todo"),
                    dict(id="mandou", name="漫读", mark="漫", source="rss-pipeline"),
                    dict(id="testbox", name="测试", mark="测", source="testbox"),
                    dict(id="inbox", name="未归类", mark="未", source="其他 repo")]
                space_id = query.get("space_id", ["agenthub"])[0]
                by_repo = {"agent-todo": "agenthub", "rss-pipeline": "mandou", "testbox": "testbox"}
                tasks = [task for task in self.tasks if by_repo.get(task.get("repo"), "inbox") == space_id]
                member_ids = {task.get("worker_id") for task in tasks if task.get("worker_id")}
                workers = []
                for worker in self.workers:
                    if worker["id"] not in member_ids:
                        continue
                    running_by_executor = Counter(
                        task.get("executor") or "auto" for task in tasks
                        if task.get("status") == "running" and task.get("worker_id") == worker["id"]
                    )
                    workers.append({**worker,
                        "running_count": sum(running_by_executor.values()),
                        "running_by_executor": dict(running_by_executor)})
                return route.fulfill(json={"tasks": tasks, "total": len(tasks), "by_status": dict(Counter(t["status"] for t in tasks)),
                    "workers": workers, "hub_version": HUB_VERSION, "spaces": spaces, "space_id": space_id})
            if path == "/api/ui/outbox":
                return route.fulfill(json={"outbox": [dict(subject="任务 T-8 等待验收", status="sent", recipient="fixture@example.com", created_at="2026-12-09T05:00:00Z")]})
            if path == "/api/ui/tasks":
                return route.fulfill(json={"id": "T-15"})
            if "/attachments/" in path:
                return route.fulfill(body=PNG, content_type="image/png", headers={"Content-Disposition": "inline"})
            tid = path.split("/")[4]
            task = self.task(tid)
            space_id = query.get("space_id", ["agenthub"])[0]
            by_repo = {"agent-todo": "agenthub", "rss-pipeline": "mandou", "testbox": "testbox"}
            task_space = by_repo.get(task.get("repo"), "inbox")
            if space_id != task_space:
                return route.fulfill(status=404, json={"detail": "task not found in this space"})
            if route.request.method == "POST":
                action = path.rsplit("/", 1)[1]
                task["status"] = {"complete": "done", "cancel": "cancelled", "rework": "queued", "approve": "queued", "clarify": "queued", "retry-review": "queued", "approve-design": "queued", "design-rework": "queued"}[action]
                task["finished_at"] = datetime.now(timezone.utc).isoformat() if task["status"] in {"done", "failed", "cancelled"} else None
                if action in {"approve-design", "design-rework"}:
                    task["stage"] = task["current_stage"] = "develop" if action == "approve-design" else "design"
                return route.fulfill(json=task)
            return route.fulfill(json=self.detail(tid, query))
        if path == "/" or path.startswith("/static/"):
            name = "index.html" if path == "/" else path.removeprefix("/static/")
            target = ROOT / "server/web" / name
            content_type = {".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".woff2": "font/woff2"}.get(target.suffix, "text/plain")
            if self.source_ref:
                data = subprocess.check_output(["git", "show", f"{self.source_ref}:server/web/{name}"], cwd=ROOT)
                return route.fulfill(body=data, content_type=content_type)
            return route.fulfill(path=str(target), content_type=content_type)
        return route.abort()

    def posted(self, path, body):
        assert any(p == path and b == body for p, b, _ in self.requests), (path, body)


def login(page):
    page.locator("#tok").fill("fixture-token")
    page.locator("#go").click()
    expect(page.locator(".agent-shell")).to_be_visible()


def navigate(page, view):
    if view == "workers":
        if page.viewport_size["width"] <= 700 and not page.locator(".agent-shell").evaluate("e => e.classList.contains('mobile-nav-open')"):
            page.locator("#nav-toggle").click()
        page.locator("#workers-open").click()
        expect(page.locator(".agent-shell")).to_have_attribute("data-view", "workers")
        return
    if page.viewport_size["width"] <= 700 and view in {"overview", "tasks", "analytics", "list", "board"}:
        if not page.locator(".agent-shell").evaluate("e => e.classList.contains('mobile-nav-open')"):
            page.locator("#nav-toggle").click()
        expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
    destination = "tasks" if view in {"list", "board"} else view
    nav_item = page.locator(f'.primary-nav [data-view="{destination}"]')
    if page.viewport_size["width"] <= 700 and view in {"overview", "tasks", "analytics", "list", "board"}:
        expect(nav_item).to_be_visible()
    nav_item.click()
    if view == "list" and page.locator("#list-view").count():
        page.locator("#list-view").click()
    if view == "board" and page.locator("#board-view").count():
        page.locator("#board-view").click()
    expected = "tasks" if view in {"list", "board"} else view
    expect(page.locator(".agent-shell")).to_have_attribute("data-view", expected)


def toolbar_action(page, selector):
    if not page.locator(selector).is_visible():
        page.locator("#menu").click()
    page.locator(selector).click()


def theme(page, value):
    if page.locator("html").get_attribute("data-theme") != value:
        toolbar_action(page, "#theme-toggle")
    expect(page.locator("html")).to_have_attribute("data-theme", value)


def capture(page, output, name, width):
    page.evaluate("document.fonts.ready")
    page.mouse.move(0,0)
    page.screenshot(path=str(output / f"agenthub-{name}-{width}.png"), full_page=False)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), name


def open_task(page, tid):
    page.locator(f'.task-row[data-id="{tid}"]').press("Enter")
    expect(page.locator(".detail-status .drawer-kicker")).to_have_text(tid)


def choose_space(page, space_id):
    if page.viewport_size["width"] <= 700 and not page.locator(".agent-shell").evaluate("e => e.classList.contains('mobile-nav-open')"):
        page.locator("#nav-toggle").click()
    page.locator("#space-switcher").click()
    page.locator(f'[data-space="{space_id}"]').click()
    expect(page.locator("#space-switcher .workspace-name strong")).to_have_text(
        {"agenthub": "AgentHub", "mandou": "漫读", "testbox": "测试", "inbox": "未归类"}[space_id]
    )


def check_overview_and_spaces(page, fixture, width, output):
    expect(page.locator('.primary-nav [data-view]')).to_have_count(4)
    expect(page.locator(".sidebar-worker")).to_have_count(3)
    expect(page.locator(".overview-status-row")).to_have_count(8)
    expect(page.locator(".overview-distribution")).to_contain_text("314 个任务")
    capture(page, output, "overview", width)

    if width <= 700:
        page.locator("#nav-toggle").click()
        expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
    page.locator("#space-switcher").press("Enter")
    expect(page.locator(".space-menu")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator(".space-menu")).to_have_count(0)
    expect(page.locator("#space-switcher")).to_have_attribute("aria-expanded", "false")
    expect(page.locator("#space-switcher")).to_be_focused()
    expect(page.locator(".overview-distribution")).to_contain_text("314 个任务")

    choose_space(page, "mandou")
    expect(page.locator(".overview-task-row")).to_have_count(2)
    expect(page.locator(".sidebar-worker")).to_have_count(2)
    mandou_workers = page.locator(".sidebar-worker").evaluate_all("rows => rows.map(row => row.dataset.workerOpen).sort()")
    assert mandou_workers == ["mandou-worker", "osaka-a1-01"]
    assert "mac-local" not in " ".join(mandou_workers)
    page.reload()
    expect(page.locator("#space-switcher .workspace-name strong")).to_have_text("漫读")
    expect(page.locator(".overview-task-row")).to_have_count(2)

    choose_space(page, "testbox")
    expect(page.locator(".overview-task-row")).to_have_count(1)
    expect(page.locator(".sidebar-worker")).to_have_count(1)
    expect(page.locator(".sidebar-worker")).to_contain_text("testbox-worker")
    choose_space(page, "agenthub")
    expect(page.locator(".overview-distribution")).to_contain_text("314 个任务")
    expect(page.locator(".sidebar-worker")).to_have_count(3)


def check_sidebar_resize(page, output, width):
    if width <= 700:
        if not page.locator(".agent-shell").evaluate("e => e.classList.contains('mobile-nav-open')"):
            page.locator("#nav-toggle").click()
        assert page.locator(".agent-shell").evaluate("e => e.classList.contains('mobile-nav-open')")
        expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
        capture(page, output, "sidebar-mobile", width)
        return

    handle = page.locator("#sidebar-resizer")
    bounds = handle.bounding_box()
    page.mouse.move(bounds["x"] + 3, bounds["y"] + 300)
    page.mouse.down()
    page.mouse.move(96, bounds["y"] + 300, steps=8)
    page.mouse.up()
    expect(page.locator(".agent-shell")).to_have_attribute("data-collapsed", "true")
    expect(handle).to_have_attribute("aria-valuenow", "72")
    capture(page, output, "sidebar-narrow", width)
    page.reload()
    expect(page.locator(".agent-shell")).to_have_attribute("data-collapsed", "true")
    handle = page.locator("#sidebar-resizer")
    handle.focus()
    page.keyboard.press("End")
    expect(page.locator(".agent-shell")).to_have_attribute("data-collapsed", "false")
    bounds = handle.bounding_box()
    page.mouse.move(bounds["x"] + 3, bounds["y"] + 300)
    page.mouse.down()
    page.mouse.move(236, bounds["y"] + 300, steps=8)
    page.mouse.up()
    expect(page.locator(".agent-shell")).to_have_attribute("data-collapsed", "false")


def check_views(page, fixture, width, output):
    navigate(page, "list")
    expect(page.locator(".task-row")).to_have_count(12)
    expect(page.locator("#board-count")).to_contain_text("12 / 33 条匹配 · 共 314 条需求")
    expect(page.locator(".task-table thead th")).to_have_count(7)
    assert set(page.locator(".task-row").evaluate_all("rows => rows.map(r => r.dataset.status)")) == {"draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled"}
    assert "205" in page.locator("#status-chip-done").inner_text()
    assert "57" in page.locator("#status-chip-cancelled").inner_text()
    capture(page, output, "list-light", width)
    page.locator("#load-more-tasks").click()
    expect(page.locator(".task-row")).to_have_count(24)
    expect(page.locator("#board-count")).to_contain_text("24 / 33 条匹配 · 共 314 条需求")
    page.locator("#board-search").fill("T-314")
    expect(page.locator(".task-row")).to_have_count(1)
    expect(page.locator('.task-row[data-id="T-314"]')).to_be_visible()
    page.locator("#board-search").fill("")
    page.locator("#status-chip-blocked").click()
    expect(page.locator(".task-row")).to_have_count(2)
    page.locator("#status-chip-in_review").click()
    expect(page.locator(".task-row")).to_have_count(10)
    page.locator("#status-chip-all").click()
    page.locator("#terminal-range").select_option("all")
    expect(page.locator("#board-count")).to_contain_text("12 / 314 条匹配 · 共 314 条需求")
    page.locator("#terminal-range").select_option("48")
    theme(page, "dark")
    assert page.locator(".agent-shell").evaluate("e => getComputedStyle(e).backgroundColor") == "rgb(21, 23, 28)"
    capture(page, output, "list-dark", width)
    page.reload()
    expect(page.locator("html")).to_have_attribute("data-theme", "dark")
    navigate(page, "list")
    expect(page.locator(".task-row")).to_have_count(12)
    theme(page, "light")
    page.locator("#board-search").fill("任务列表与看板实现")
    expect(page.locator(".task-row")).to_have_count(1)
    page.locator("#board-search").fill("无匹配内容")
    expect(page.locator(".empty-title")).to_have_text("没有匹配的任务")
    page.locator("#clear-filters").click()
    page.locator("#board-view").click()
    expect(page.locator(".column")).to_have_count(8)
    if width > 700:
        assert page.locator(".column").evaluate_all("columns => columns.every(column => getComputedStyle(column).display !== 'none')")
        assert page.locator(".column").evaluate_all("columns => columns.every((column, index) => Math.abs(column.getBoundingClientRect().top - columns[0].getBoundingClientRect().top) < 2 && (!index || column.getBoundingClientRect().left > columns[index - 1].getBoundingClientRect().right))")
    else:
        expect(page.locator(".column.mobile-active")).to_have_count(1)
    expect(page.locator(".card")).to_have_count(33)
    expect(page.locator('.column[data-column-section="blocked"] .card')).to_have_count(2)
    capture(page, output, "board-light", width)
    page.reload()
    navigate(page, "tasks")
    expect(page.locator(".column")).to_have_count(8)
    expect(page.locator("#board-view")).to_have_attribute("aria-pressed", "true")
    if width <= 700:
        expect(page.locator(".mobile-columns [data-column]")).to_have_count(8)
        expect(page.locator(".mobile-columns [aria-pressed=true]")).to_have_count(1)
    page.locator("#list-view").click()
    expect(page.locator(".task-row")).to_have_count(12)
    if width <= 700:
        navigate(page, "board")
        page.locator('.mobile-columns [data-column="cancelled"]').click()
        page.locator('.card[data-id="T-1"]').click()
        expect(page.locator("#dialog-title")).to_have_text("旧版看板探索")
        page.keyboard.press("Escape")
    navigate(page, "workers")
    expect(page.locator(".worker-row")).to_have_count(3)
    expect(page.locator(".version-alignment")).to_contain_text("3 / 4")
    expect(page.locator('[data-worker-id="cue-sandbox-default"] .version-upgrade')).to_have_text("待升级")
    page.locator('.worker-row[data-worker-id="osaka-a1-01"]').press("Enter")
    expect(page.locator('.worker-row[data-worker-id="osaka-a1-01"]')).to_be_focused()
    expect(page.locator(".worker-current")).to_contain_text("适配执行器的会话恢复")
    expect(page.locator(".worker-current")).to_contain_text("codex 1/5")
    capture(page, output, "workers-dark", width)
    theme(page, "light")
    capture(page, output, "workers-light", width)
    page.locator("#upgrade-filter").check()
    expect(page.locator(".worker-row")).to_have_count(1)
    page.locator("#upgrade-filter").uncheck()
    fixture.workers[1].update(version=None, version_mismatch=None, online=False)
    page.locator("#worker-refresh").click()
    expect(page.locator('[data-worker-id="mac-local"]')).to_contain_text("未知（旧版本）")
    expect(page.locator('[data-worker-id="mac-local"] .version-upgrade')).to_have_count(0)
    expect(page.locator('[data-worker-id="mac-local"]')).to_contain_text("离线")
    fixture.workers[1].update(version=HUB_VERSION.copy(), version_mismatch=False, online=True)
    navigate(page, "list")
    open_task(page, "T-10")
    expect(page.locator("#detail-design")).to_contain_text("批准设计并开发")
    expect(page.locator(".detail-sidebar")).to_contain_text("AgentHub")
    page.locator('[data-detail-tab="stages"]').click()
    expect(page.locator(".stage-node")).to_have_count(4)
    capture(page, output, "detail-stages", width)
    page.locator('[data-detail-tab="attachments"]').click()
    expect(page.locator("#detail-attachments")).to_contain_text("AgentHub-design.html")
    page.locator('[data-detail-tab="related"]').click()
    expect(page.locator("#detail-clarifications")).to_contain_text("只调整产品品牌")
    page.locator('[data-detail-tab="activity"]').click()
    expect(page.locator("#detail-events")).to_contain_text("共 16 条")
    capture(page, output, "detail-light", width)
    page.keyboard.press("Escape")
    expect(page.locator('.task-row[data-id="T-10"]')).to_be_focused()
    theme(page, "dark")
    open_task(page, "T-10")
    capture(page, output, "detail-dark", width)
    page.keyboard.press("Escape")
    theme(page, "light")
    if width <= 700:
        assert page.locator(".task-table-wrap").evaluate("e => e.scrollWidth <= e.clientWidth")


def check_actions(page, fixture):
    navigate(page, "list")
    open_task(page, "T-10")
    page.locator("#a-design-rework").click()
    page.locator("#feedback-text").fill("补齐界面标注")
    page.locator("#feedback-go").click()
    fixture.posted("/api/ui/tasks/T-10/design-rework", {"feedback": "补齐界面标注"})
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    page.keyboard.press("Escape")
    fixture.task("T-10").update(status="in_review", current_stage="design_review", stage="design_review")
    toolbar_action(page, "#refresh")
    open_task(page, "T-10")
    page.locator("#a-approve-design").click()
    fixture.posted("/api/ui/tasks/T-10/approve-design", {})
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    page.keyboard.press("Escape")
    open_task(page, "T-6")
    page.locator("#a-clarify").click()
    expect(page.locator("#clarification-answer")).to_be_focused()
    page.locator("#clarification-answer").fill("使用预发布环境")
    page.locator('[data-detail-tab="activity"]').click()
    page.locator("#events-refresh").click()
    expect(page.locator("#clarification-answer")).to_have_value("使用预发布环境")
    page.locator('[data-detail-tab="related"]').click()
    page.locator("#clarification-submit").click()
    expect(page.locator(".detail-status .status")).to_have_text("排队中")
    fixture.posted("/api/ui/tasks/T-6/clarify", {"answer": "使用预发布环境"})
    page.keyboard.press("Escape")
    for tid, button, path in [("T-9", "approve", "approve"), ("T-8", "done", "complete"), ("T-2", "retry-review", "retry-review")]:
        open_task(page, tid)
        page.locator(f"#a-{button}").click()
        fixture.posted(f"/api/ui/tasks/{tid}/{path}", {"note": ""} if path == "complete" else {})
        expect(page.locator(".detail-status .status")).to_have_text("已完成" if path == "complete" else "排队中")
        page.keyboard.press("Escape")
    open_task(page, "T-5")
    page.locator("#a-cancel").click()
    page.locator("#feedback-text").fill("范围调整")
    page.locator("#feedback-go").click()
    fixture.posted("/api/ui/tasks/T-5/cancel", {"reason": "范围调整"})
    expect(page.locator(".detail-status .status")).to_have_text("已取消")
    page.keyboard.press("Escape")


def check_events_and_refresh(page, fixture):
    open_task(page, "T-7")
    page.locator('[data-detail-tab="activity"]').click()
    expect(page.locator(".timeline > li")).to_have_count(100)
    expect(page.locator("#detail-events")).to_contain_text("共 230 条")
    host = page.locator("#detail-event-list")
    fixture.fail_once = lambda request: "events_before_id=" in request.url
    host.evaluate("e => e.scrollTop = e.scrollHeight")
    expect(page.locator("#events-retry")).to_be_visible()
    page.locator("#events-retry").click()
    expect(page.locator(".timeline > li")).to_have_count(200)
    host.evaluate("e => e.scrollTop = e.scrollHeight")
    expect(page.locator(".timeline > li")).to_have_count(230)
    expect(page.locator("#events-status")).to_contain_text("230 / 230")
    assert len(set(page.locator(".timeline > li").evaluate_all("rows => rows.map(r => r.dataset.eventKey)"))) == 230
    anchor = page.locator(".timeline > li").nth(205)
    anchor.scroll_into_view_if_needed()
    position = anchor.bounding_box()["y"]
    new_event = dict(fixture.events["T-7"][-1], id=231, content="新进度：增量更新")
    fixture.events["T-7"].append(new_event)
    page.locator("#events-refresh").click()
    expect(page.locator("#events-new")).to_contain_text("1 条新事件")
    assert abs(anchor.bounding_box()["y"] - position) <= 2
    page.locator("#events-new").click()
    expect(page.locator(".timeline > li")).to_have_count(231)
    expect(page.locator(".timeline > li").first).to_contain_text("增量更新")
    assert host.evaluate("e => e.scrollTop") == 0
    # Install and pause the clock before opening a fresh detail, so its timer
    # starts after the initial API response rather than racing an in-flight refresh.
    page.keyboard.press("Escape")
    page.clock.install()
    page.clock.pause_at(datetime.now(timezone.utc) + timedelta(seconds=1))
    open_task(page, "T-7")
    page.locator('[data-detail-tab="activity"]').click()
    page.locator("#events-refresh").focus()
    for index in range(2):
        message = f"自动刷新已到达 {index + 1}"
        fixture.task("T-7")["last_progress_message"] = message
        with page.expect_response(lambda response: urlparse(response.url).path == "/api/ui/tasks/T-7"):
            page.clock.run_for(5000)
        expect(page.locator(".detail-footer-context")).to_contain_text(message)
        expect(page.locator("#events-refresh")).to_be_focused()
    page.keyboard.press("Escape")
    # Late responses never reopen a closed detail page.
    fixture.pending = lambda request: urlparse(request.url).path == "/api/ui/tasks/T-7"
    page.locator('.task-row[data-id="T-7"]').press("Enter")
    expect(page.locator(".detail-loading")).to_be_visible()
    page.keyboard.press("Escape")
    fixture.pending = None
    for route in fixture.held_routes:
        route.fulfill(json=fixture.detail("T-7", {}))
    fixture.held_routes.clear()
    expect(page.locator("#ov")).to_have_count(0)


def check_attachments_and_safety(page, fixture, width, output):
    fixture.task("T-8")["description"] = f"**完整描述**\n\n`{LONG}`\n\n<script>window.__markdownXss=1</script>\n\n[危险链接](javascript:alert(1))"
    fixture.attachments["T-8"] = [dict(id=f"image-{i}", name=f"检查截图-{i}.png", size_bytes=2048, media_type="image/png") for i in range(20)] + [dict(id="xss", name='<img src=x onerror="window.__attachmentXss=1">.log', size_bytes=123, media_type="text/plain")]
    open_task(page, "T-8")
    page.locator('[data-detail-tab="attachments"]').click()
    expect(page.locator(".attachment-list > li")).to_have_count(6)
    page.locator("#attachments-more").click()
    expect(page.locator(".attachment-list > li")).to_have_count(12)
    page.locator("#attachments-more").click()
    page.locator("#attachments-more").click()
    expect(page.locator(".attachment-list > li")).to_have_count(21)
    page.locator("#preview-image-0").click()
    expect(page.locator("#lightbox")).to_be_visible()
    expect(page.locator("#preview-image")).to_be_visible()
    page.keyboard.press("ArrowRight")
    expect(page.locator("#lightbox-title")).to_have_text("检查截图-1.png")
    page.locator("#preview-zoom-in").click()
    page.keyboard.press("Escape")
    expect(page.locator("#preview-image-0")).to_be_focused()
    assert page.locator('.drawer [onerror], .drawer [onload], .drawer script, .drawer a[href^="javascript:"]').count() == 0
    assert page.evaluate("window.__attachmentXss === undefined && window.__markdownXss === undefined")
    assert page.locator(".drawer").evaluate("e => e.scrollWidth <= e.clientWidth")
    page.keyboard.press("Escape")

    long_name = f"{LONG}.html"
    fixture.attachments["T-8"] = [
        dict(id="mixed-image", name="混合附件.png", size_bytes=2048, media_type="image/png",
             node_key="research", attempt_id="attempt-research-12345678"),
        dict(id="mixed-html", name=long_name, size_bytes=4096, media_type="text/html"),
    ]
    open_task(page, "T-8")
    page.locator('[data-detail-tab="attachments"]').click()
    expect(page.locator(".attachment-list > li")).to_have_count(2)
    expect(page.locator('[data-detail-tab="attachments"]')).to_contain_text("2")
    expect(page.locator(".attachment-list > li:first-child")).to_contain_text("节点证据 · research · attempt-")
    geometry = page.locator(".attachment-list").evaluate("""list => {
      const cards = [...list.children];
      const image = cards[0].querySelector("img").getBoundingClientRect();
      const icon = cards[1].querySelector(".attachment-type-icon").getBoundingClientRect();
      const name = cards[1].querySelector(".attachment-name");
      const head = name.querySelector('.filename-head'), tail = name.querySelector('.filename-tail');
      const nameStyle = getComputedStyle(head);
      return {
        columns: getComputedStyle(list).gridTemplateColumns.split(" ").length,
        widths: cards.map(card => card.getBoundingClientRect().width),
        heights: cards.map(card => card.getBoundingClientRect().height),
        image: { width: image.width, height: image.height },
        icon: { width: icon.width, height: icon.height },
        name: {
          title: name.title,
          overflow: head.scrollWidth > head.clientWidth,
          tail: tail.textContent,
          tailVisible: tail.scrollWidth <= tail.clientWidth,
          textOverflow: nameStyle.textOverflow,
          whiteSpace: nameStyle.whiteSpace,
        },
      };
    }""")
    assert geometry["columns"] == (1 if width <= 700 else 2), geometry
    assert max(geometry["widths"]) - min(geometry["widths"]) <= 2, geometry
    assert max(geometry["heights"]) - min(geometry["heights"]) <= 2, geometry
    assert geometry["image"] == geometry["icon"], geometry
    assert geometry["name"] == {
        "title": long_name,
        "overflow": True,
        "tail": long_name[-12:],
        "tailVisible": True,
        "textOverflow": "ellipsis",
        "whiteSpace": "nowrap",
    }, geometry
    expect(page.locator("#preview-mixed-html")).to_be_visible()
    expect(page.locator('.attachment-list > li:nth-child(2) .attachment-save[download]')).to_have_count(1)
    page.locator("#notice").evaluate("element => { element.hidden = true; }")
    page.screenshot(path=str(output / f"agenthub-detail-attachments-{width}.png"), full_page=False)
    page.locator("#preview-mixed-html").click()
    expect(page.locator("#preview-frame")).to_be_visible()
    preview_params = page.locator("#preview-frame").evaluate("frame => Object.fromEntries(new URL(frame.src).searchParams)")
    assert preview_params.get("space_id") == "agenthub", preview_params
    assert preview_params.get("preview") == "1", preview_params
    page.keyboard.press("Escape")


def check_forms_and_recovery(page, fixture):
    page.locator("#new").click()
    page.locator("#c-title").fill("验证中文任务表单")
    page.locator("#c-desc").fill("**描述**")
    page.locator("#c-ac").fill("- 通过测试")
    page.locator("#c-wf").select_option("design_first")
    expect(page.locator("#design-review-option")).to_be_visible()
    page.locator("#c-review").select_option("true")
    expect(page.locator("#c-repo")).to_have_text("agent-todo")
    expect(page.locator("input#c-repo")).to_have_count(0)
    page.locator("#c-caps").fill("codex, local-dev")
    page.locator("#c-go").click()
    expect(page.locator("#ov")).to_have_count(0)
    fixture.posted("/api/ui/tasks", dict(title="验证中文任务表单", description="**描述**", acceptance_criteria="- 通过测试", workflow_type="design_first", priority="P1", repo="agent-todo", required_capabilities=["codex", "local-dev"], include_review=True))
    created_request = next(request for request in fixture.requests if request[0] == "/api/ui/tasks")
    assert created_request[2]["space_id"] == ["agenthub"]
    navigate(page, "workers")
    expect(page.locator(".worker-row")).to_have_count(3)
    toolbar_action(page, "#ob")
    expect(page.locator(".outbox-item")).to_contain_text("已发送")
    page.keyboard.press("Escape")
    fixture.authenticated = False
    toolbar_action(page, "#refresh")
    expect(page.locator("#tok")).to_be_visible()
    expect(page.locator("#login-error")).to_contain_text("登录已过期")
    page.locator("#tok").fill("wrong")
    page.locator("#go").click()
    expect(page.locator("#login-error")).to_contain_text("管理令牌无效")
    login(page)
    navigate(page, "list")
    fixture.tasks.clear()
    fixture.workers.clear()
    toolbar_action(page, "#refresh")
    expect(page.locator(".empty-title")).to_have_text("暂无任务")
    navigate(page, "workers")
    expect(page.locator(".worker-row")).to_have_count(0)
    expect(page.locator(".worker-current")).to_contain_text("等待节点连接")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")


def run(output, widths, baseline=False):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width in widths:
            context = browser.new_context(viewport={"width": width, "height": 960}, device_scale_factor=1)
            page = context.new_page()
            page.set_default_timeout(12000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            fixture = DashboardFixture("origin/main" if baseline else None)
            page.route("**/*", fixture.route)
            page.goto("http://dashboard.test/")
            page.locator("#tok").fill("fixture-token")
            page.locator("#go").click()
            if baseline:
                page.locator("#board-content").wait_for()
                page.screenshot(path=str(output / f"baseline-{width}.png"), full_page=True)
            else:
                expect(page.locator(".brand-name")).to_have_text("AgentHub")
                check_overview_and_spaces(page, fixture, width, output)
                print(f"{width}: overview and space isolation passed", flush=True)
                check_views(page, fixture, width, output)
                print(f"{width}: views passed", flush=True)
                check_sidebar_resize(page, output, width)
                print(f"{width}: sidebar resize passed", flush=True)
                check_actions(page, fixture)
                print(f"{width}: actions passed", flush=True)
                check_events_and_refresh(page, fixture)
                print(f"{width}: events passed", flush=True)
                check_attachments_and_safety(page, fixture, width, output)
                print(f"{width}: attachments passed", flush=True)
                check_forms_and_recovery(page, fixture)
                assert not errors, errors
            results.append(dict(width=width, passed=True, console_errors=errors,
                checks=["space isolation and persistence", "314-task totals and 12-row batches", "eight status filters and history search", "overview/list/board navigation", "five detail tabs", "persistent sidebar resizing", "workers scoped by space", "design approval/rework", "clarification draft", "task actions", "230+ events/pagination/retry/anchor", "polling/late response", "attachments/preview/XSS", "create/auth/empty state"]))
            print(f"PASS {width}px: {len(results[-1]['checks'])} check groups", flush=True)
            context.close()
        browser.close()
    (output / "browser-checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--widths", type=lambda value: tuple(map(int, value.split(","))), default=(1440, 1024, 768, 390))
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    run(args.output_dir, args.widths, args.baseline)
