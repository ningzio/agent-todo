"""AgentHub view regression with synthetic data, no running Hub or credentials.

uv run --with playwright python tests/browser_agenthub.py --output-dir <scratch>
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import ROOT, PNG, detail_fixture, fixtures


VERSION = {"sha": "6666cac34aed", "package_version": "0.1.0"}
STATUSES = ["draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled"]


def rail_control(page, selector):
    target = page.locator(".board-rail").locator(selector).first
    if not target.is_visible():
        page.locator("#menu").click()
    return target


def hub_fixtures():
    tasks, _ = fixtures()
    rows = [
        ("T-159", "AgentHub UI 重设计：Plane 式高信息密度", "in_review", "design_first", "codex", "osaka-a1-01", "设计稿已就绪，等待设计审批"),
        ("T-153", "Continuity 主页 + 阅读页落地", "in_review", "dev_review", "codex", "mac-local", "审查通过，等待独立验收"),
        ("T-152", "Reader 发布窗口与验收范围确认", "blocked", "simple", "codex", "osaka-a1-01", "等待确认合并与部署窗口"),
        ("T-158", "独立验收：Continuity 主页 + 阅读页", "running", "simple", "cue", "cue-sandbox-default", "核验明暗主题与滚动行为"),
        ("T-156", "Worker 会话恢复与超时诊断", "running", "dev_review", "codex", "osaka-a1-01", "已复现超时，检查恢复路径"),
        ("T-155", "MCP 附件分块下载与哈希校验", "queued", "dev_review", "codex", None, "等待可用的 codex 节点"),
        ("T-148", "研究：GUI agent 的执行边界", "queued", "research", "antigravity", None, "等待 antigravity 节点"),
        ("T-147", "提案：任务分组与保存视图", "draft", "simple", "codex", None, "尚未批准执行"),
        ("T-157", "PoC：Mac Codex 打开 Reader 并截图", "done", "simple", "codex", "mac-local", "负面 PoC 已验收；GUI 链路不可用"),
        ("T-154", "Hub 与 Worker 运行版本追踪", "done", "dev_review", "codex", "osaka-a1-01", "已合并 · 6666cac"),
        ("T-151", "允许 Cue webhook 使用非回环地址", "done", "dev_review", "codex", "osaka-a1-01", "回归通过，已合并"),
        ("T-149", "Continuity 配色与滚动修订稿", "done", "simple", "codex", "osaka-a1-01", "已定版：铂灰 / 墨蓝"),
        ("T-138", "Reader 主页设计：旧方案探索", "failed", "simple", "codex", "osaka-a1-01", "执行中断，已转入后续任务"),
        ("T-143", "旧版任务聚合方案", "cancelled", "simple", "codex", None, "范围已调整，取消执行"),
    ]
    now = datetime.now(timezone.utc)
    base = tasks[0]
    tasks = []
    for i, (task_id, title, status, workflow, executor, worker, progress) in enumerate(rows):
        stage = "design_review" if task_id == "T-159" else "research" if workflow == "research" else "dev" if workflow == "dev_review" else "execute"
        task = dict(base, id=task_id, title=title, status=status, workflow_type=workflow,
                    stage=stage, current_stage=stage, stage_executor=executor, executor=executor,
                    worker_id=worker, priority="P0" if status == "blocked" else "P2" if status in ["draft", "queued"] else "P1",
                    last_progress_message=progress, last_progress_at=(now - timedelta(minutes=i * 3)).isoformat(),
                    updated_at=(now - timedelta(minutes=i * 3)).isoformat(),
                    include_review=False, blocking_question="请确认本次发布窗口。" if status == "blocked" else None)
        tasks.append(task)
    tasks[0].update(description="为 AgentHub 重设计任务总控界面。以 Plane 高信息密度组织任务，沿用 Linear / Vercel 式简洁现代气质。",
                    acceptance_criteria="明暗列表、任务详情、Workers、八状态看板；禁止渐变与玻璃拟态。",
                    result_summary="将任务扫描收拢到一张密集列表中，完整保留工作流、执行者、节点与最近进度。明暗主题使用同一组语义令牌，审批与澄清在详情内完成。")
    workers = [
        dict(id="osaka-a1-01", capabilities=["codex", "antigravity", "server-ops"], online=True, running_count=1,
             max_concurrency=3, last_heartbeat_at=(now - timedelta(seconds=3)).isoformat(), version=VERSION, version_mismatch=False),
        dict(id="mac-local", capabilities=["codex", "antigravity", "local-dev", "computer-use"], online=True, running_count=0,
             max_concurrency=2, last_heartbeat_at=(now - timedelta(seconds=6)).isoformat(), version=VERSION, version_mismatch=False),
        dict(id="cue-sandbox-default", capabilities=["cue", "sandbox"], online=True, running_count=1,
             max_concurrency=1, last_heartbeat_at=(now - timedelta(seconds=12)).isoformat(),
             version={"sha": "ac6247e12345", "package_version": "0.1.0"}, version_mismatch=True),
    ]
    return tasks, workers


def run(output: Path, phase: str):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        for width in [1440, 390]:
            context = browser.new_context(viewport={"width": width, "height": 900}, device_scale_factor=1)
            page = context.new_page()
            errors, calls = [], []
            page.on("pageerror", lambda err: errors.append(str(err)))
            tasks, workers = hub_fixtures()

            def route_handler(route):
                req = route.request
                path = urlparse(req.url).path
                if path == "/api/ui/overview":
                    return route.fulfill(json={"hub_version": VERSION, "tasks": tasks, "workers": workers})
                if path.startswith("/api/ui/tasks/"):
                    if "/attachments/" in path:
                        return route.fulfill(body=PNG, content_type="image/png")
                    task = next(t for t in tasks if t["id"] == path.split("/")[4])
                    if req.method == "POST":
                        calls.append((path, req.post_data_json))
                        return route.fulfill(json=task)
                    data = detail_fixture(task)
                    data["attachments"] = [dict(id="design", name="AgentHub-T159.html", media_type="text/html", size_bytes=351375)]
                    data["events_total"] = len(data["events"])
                    data["has_more"] = False
                    return route.fulfill(json=data)
                if path.startswith("/api/"):
                    return route.fulfill(json={"ok": True, "outbox": []})
                if path == "/":
                    return route.fulfill(path=str(ROOT / "server/web/index.html"), content_type="text/html")
                if path.startswith("/static/"):
                    target = ROOT / "server/web" / path.removeprefix("/static/")
                    content_type = {".js": "text/javascript", ".css": "text/css", ".woff2": "font/woff2"}.get(target.suffix, "text/plain")
                    return route.fulfill(path=str(target), content_type=content_type)
                return route.abort()

            page.route("**/*", route_handler)
            page.goto("http://agenthub.test/")
            expect(page.locator(".brand-name").first).to_have_text("AgentHub")
            expect(page.locator(".task-table")).to_be_visible()
            expect(page.locator(".task-row")).to_have_count(14)
            expect(page.locator(".task-table thead th")).to_have_count(9)
            assert not errors, errors
            if width == 1440:
                assert page.locator(".task-row").first.bounding_box()["height"] == 36
            page.evaluate("document.fonts.ready")
            page.screenshot(path=str(output / f"list-light-{width}.png"), full_page=True)
            rail_control(page, "#theme-toggle").click()
            expect(page.locator("html")).to_have_attribute("data-theme", "dark")
            page.screenshot(path=str(output / f"list-dark-{width}.png"), full_page=True)
            page.reload()
            expect(page.locator("html")).to_have_attribute("data-theme", "dark")
            expect(page.locator(".task-row")).to_have_count(14)
            rail_control(page, "#theme-toggle").click()
            if width <= 700:
                page.locator("#menu").click()
            page.locator("#board-search").fill("T-158")
            expect(page.locator(".task-row")).to_have_count(1)
            page.locator("#board-search").fill("no-match")
            expect(page.locator(".empty-state")).to_contain_text("没有匹配的任务")
            page.locator("#toolbar-clear").click()
            expect(page.locator(".task-row")).to_have_count(14)
            page.locator("#status-filter").select_option("running")
            expect(page.locator(".task-row")).to_have_count(2)
            page.evaluate("document.querySelector('[data-executor=cue]').click()")
            expect(page.locator(".task-row")).to_have_count(1)
            expect(page.locator(".task-row")).to_contain_text("T-158")
            page.evaluate("load()")
            expect(page.locator(".task-row")).to_have_count(1)
            page.locator("#toolbar-clear").click()
            if phase in ["workers", "detail", "all"]:
                rail_control(page, '[data-view="workers"]').click()
                expect(page.locator(".worker-row")).to_have_count(3)
                osaka = page.locator('.worker-row[data-worker-select="osaka-a1-01"]')
                expect(osaka).to_contain_text("6666cac")
                expect(osaka).to_contain_text("1 / 3")
                expect(osaka).to_contain_text("server-ops")
                expect(page.locator(".version-alignment")).to_contain_text("版本对齐")
                page.screenshot(path=str(output / f"workers-{width}.png"), full_page=True)
                page.locator("#upgrade-only").check()
                expect(page.locator(".worker-row")).to_have_count(1)
                expect(page.locator(".worker-row")).to_contain_text("cue-sandbox-default")
                page.evaluate("load()")
                expect(page.locator("#upgrade-only")).to_be_checked()
                workers[2].update(version=None, version_mismatch=None)
                page.evaluate("load()")
                expect(page.locator(".worker-row")).to_have_count(0)
                page.locator("#upgrade-only").uncheck()
                expect(page.locator('.worker-row[data-worker-select="cue-sandbox-default"]')).to_contain_text("未知")
                workers[2].update(version={"sha": "ac6247e12345", "package_version": "0.1.0"}, version_mismatch=True)
                rail_control(page, '[data-view="board"]').click()
                expect(page.locator(".column")).to_have_count(8)
                expect(page.locator(".column .card")).to_have_count(14)
                assert set(page.locator(".column").evaluate_all("els => els.map(e => e.dataset.columnSection)")) == set(STATUSES)
                page.screenshot(path=str(output / f"board-{width}.png"), full_page=True)
                rail_control(page, '[data-view="list"]').click()
            if phase in ["detail", "all"]:
                page.locator('.task-row[data-id="T-159"] .task-open').click()
                expect(page.locator(".task-detail")).to_be_visible()
                expect(page.locator("#ov")).to_have_attribute("data-layout", "task")
                expect(page.locator(".detail-status")).to_contain_text("P1")
                expect(page.locator(".detail-properties")).to_contain_text("任务属性")
                expect(page.locator(".detail-timeline")).to_contain_text("事件")
                expect(page.locator("#a-approve-design")).to_be_visible()
                expect(page.locator("#a-design-rework")).to_be_visible()
                page.screenshot(path=str(output / f"detail-{width}.png"), full_page=True)
                page.keyboard.press("Escape")
                expect(page.locator('.task-row[data-id="T-159"] .task-open')).to_be_focused()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), width
            assert not errors, errors
            results.append({"width": width, "phase": phase, "errors": errors, "status": "passed"})
            context.close()
        browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--phase", choices=["shell", "workers", "detail", "all"], default="all")
    args = parser.parse_args()
    run(args.output_dir, args.phase)
