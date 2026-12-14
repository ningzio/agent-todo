"""Space popup, Worker identity and unavailable analysis browser regressions.

uv run --with playwright python tests/browser_space_workers.py --output-dir <scratch>
Uses synthetic data; --baseline reads committed resources without checkout.
Add --real-hub to exercise native SSE against an isolated temporary Hub as well.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import DashboardFixture, login, navigate, theme


def open_menu(page, key=None):
    if page.viewport_size["width"] <= 700:
        if not page.locator(".agent-shell").evaluate("e => e.classList.contains('mobile-nav-open')"):
            page.locator("#nav-toggle").click()
        expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
    trigger = page.locator("#space-switcher")
    if key:
        trigger.press(key)
    else:
        trigger.click()
    expect(page.locator("#space-menu")).to_be_visible()
    expect(trigger).to_have_attribute("aria-controls", "space-menu")
    expect(trigger).to_have_attribute("aria-expanded", "true")
    expect(page.locator('[role="option"][aria-selected="true"]')).to_be_focused()
    expect(page.locator('#space-menu [tabindex="0"]')).to_have_count(1)


def menu_geometry(page):
    return page.locator('#space-menu [role="option"]').evaluate_all("""options => options.map(e => {
      const r = e.getBoundingClientRect();
      return {space: e.dataset.space, x:r.x, y:r.y, width:r.width, height:r.height,
        inside:r.x>=0 && r.y>=0 && r.right<=innerWidth && r.bottom<=innerHeight,
        hits:[r.x+2,r.x+r.width/2,r.right-2].map(x => e.contains(document.elementFromPoint(x,r.y+r.height/2)))};
    })""")


def check_menu(page, output, label):
    trigger = page.locator("#space-switcher")
    assert "AgentHub" in trigger.get_attribute("title")
    open_menu(page, "Enter")
    expect(trigger).to_have_accessible_name("切换空间，当前空间：AgentHub")
    geometry = menu_geometry(page)
    assert len(geometry) == 4 and all(row["inside"] and all(row["hits"]) for row in geometry), geometry
    page.screenshot(path=str(output / f"space-{label}.png"))
    for key, space in [("ArrowDown", "mandou"), ("End", "inbox"), ("ArrowUp", "testbox"),
                       ("Home", "agenthub"), ("ArrowUp", "inbox"), ("ArrowDown", "agenthub")]:
        page.keyboard.press(key)
        expect(page.locator(f'[data-space="{space}"]')).to_be_focused()
        expect(page.locator('#space-menu [tabindex="0"]')).to_have_count(1)
        # Moving focus alone must not select a different space.
        expect(page.locator('[data-space="agenthub"]')).to_have_attribute("aria-selected", "true")
    page.keyboard.press("Alt+ArrowDown")
    expect(page.locator('[data-space="agenthub"]')).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#space-menu")).to_have_count(0)
    expect(trigger).to_be_focused()
    expect(trigger).to_have_attribute("aria-expanded", "false")
    open_menu(page, "ArrowDown")
    page.keyboard.press("End")
    page.keyboard.press("Enter")
    expect(trigger.locator("strong")).to_have_text("未归类")
    expect(page.locator("#space-menu")).to_have_count(0)
    open_menu(page)
    page.keyboard.press("Home")
    page.keyboard.press("Enter")
    expect(trigger.locator("strong")).to_have_text("AgentHub")
    # Every option's formerly clipped right edge must perform a real selection.
    for space, name in [("mandou", "漫读"), ("testbox", "测试"), ("inbox", "未归类"), ("agenthub", "AgentHub")]:
        open_menu(page)
        option = page.locator(f'[data-space="{space}"]')
        box = option.bounding_box()
        page.mouse.click(box["x"] + box["width"] - 2, box["y"] + box["height"] / 2)
        expect(trigger.locator("strong")).to_have_text(name)
        expect(page.locator("#space-menu")).to_have_count(0)
    open_menu(page)
    if page.viewport_size["width"] > 700:
        page.keyboard.press("Tab")
        expect(page.locator("#space-menu")).to_have_count(0)
    else:
        page.locator("#nav-scrim").click(position={"x": 380, "y": 400})
        expect(page.locator("#space-menu")).to_have_count(0)
        expect(page.locator(".agent-shell")).not_to_have_class("agent-shell mobile-nav-open")
    return {"mode": label, "geometry": geometry, "keyboard": "PASS", "right_edge_selections": 4,
            "trigger_title": trigger.get_attribute("title")}


def check_workers(page, fixture, output, label, width):
    navigate(page, "workers")
    expect(page.locator(".worker-row")).to_have_count(3)
    expect(page.locator(".worker-table th")).to_have_count(6)
    expect(page.locator(".alignment-row")).to_have_count(4)
    assert page.locator(".alignment-row").evaluate_all("es=>es.every(e=>getComputedStyle(e).borderBottomWidth==='0px')")
    if width == 390:
        if not page.locator(".agent-shell").evaluate("e=>e.classList.contains('mobile-nav-open')"):
            page.locator("#nav-toggle").click()
        expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
    sidebar_alignment = page.evaluate("""() => {
      const heading=document.querySelector('.sidebar-workers > header h2').getBoundingClientRect();
      const summary=document.querySelector('.sidebar-worker-summary').getBoundingClientRect();
      return {heading_x:heading.x,summary_x:summary.x,delta:summary.x-heading.x};
    }""")
    assert abs(sidebar_alignment["delta"]) < .02, sidebar_alignment
    if width == 390:
        page.locator("#nav-scrim").click(position={"x": 380, "y": 400})
        expect(page.locator(".agent-shell")).not_to_have_class("agent-shell mobile-nav-open")
        page.wait_for_timeout(220)
    for row in page.locator(".worker-row").all():
        assert row.locator("td").nth(1).inner_text().strip()  # status and heartbeat
        assert row.locator("td").nth(4).inner_text().strip()  # capabilities retained
    wrap = page.locator(".worker-table-wrap")
    if width == 390:
        wrap.hover()
        page.mouse.wheel(650, 0)
        page.wait_for_function("document.querySelector('.worker-table-wrap').scrollLeft > 300")
    geometry = wrap.evaluate("""e => {
      const b=e.getBoundingClientRect();return {scrollLeft:e.scrollLeft,width:e.clientWidth,scrollWidth:e.scrollWidth,
        cells:[...e.querySelectorAll('.worker-identity')].map(cell=>{
          const r=cell.getBoundingClientRect();return {id:cell.querySelector('strong').textContent,x:r.x,width:r.width,
            ratio:r.width/e.clientWidth,background:getComputedStyle(cell).backgroundColor,
            hit:cell.contains(document.elementFromPoint(r.x+8,r.y+r.height/2))};})};
    }""")
    if width == 390:
        assert all(cell["ratio"] < .35 and cell["hit"] and abs(cell["x"] - 12) < 1 for cell in geometry["cells"]), geometry
        row = page.locator('.worker-row[data-worker-id="mac-local"]')
        row.locator(".worker-identity").click()
        expect(row).to_have_attribute("aria-pressed", "true")
        assert wrap.evaluate("e=>e.scrollLeft") > 300  # keep horizontal reading position after selection
    page.mouse.move(0, 0)
    page.screenshot(path=str(output / f"workers-{label}.png"), full_page=width==390)
    # A full ID and display name still remain readable with adversarial lengths.
    old = fixture.workers[0]["id"]
    long_id = "osaka-" + "x" * 120
    fixture.workers[0].update(id=long_id, name="执行节点" + "长名称" * 24)
    for task in fixture.tasks:
        if task.get("worker_id") == old:
            task["worker_id"] = long_id
    page.locator("#worker-refresh").click()
    expect(page.locator(f'.worker-row[data-worker-id="{long_id}"]')).to_have_count(1)
    expect(page.locator(f'.worker-row[data-worker-id="{long_id}"] strong')).to_have_text(long_id)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    # Capture the start of the tall cell; its full text and dimensions are measured.
    long_geometry = page.locator(f'.worker-row[data-worker-id="{long_id}"] .worker-identity').evaluate("e=>({text:e.innerText,width:e.clientWidth,height:e.clientHeight,scrollWidth:e.scrollWidth})")
    assert long_geometry["scrollWidth"] <= long_geometry["width"]
    page.screenshot(path=str(output / f"workers-long-{label}.png"), full_page=width==390)
    return {"geometry": geometry, "long_identity": long_geometry, "columns_retained": 6,
            "alignment_rows": 4, "sidebar_alignment": sidebar_alignment}


def check_analysis(page, fixture, output, label, width):
    navigate(page, "analytics")
    expect(page.locator(".analysis-placeholder h2")).to_have_text("分析暂不可用")
    expect(page.locator(".analysis-placeholder")).to_contain_text("当前工作台尚未提供分析视图")
    assert "分析内容另行定义" not in page.locator(".workspace").inner_text()
    page.screenshot(path=str(output / f"analysis-{label}.png"))
    dimensions = page.locator(".analysis-actions button").evaluate_all("es=>es.map(e=>({label:e.textContent,height:e.getBoundingClientRect().height}))")
    if width==390:
        assert all(item["height"] >= 44 for item in dimensions)
    page.get_by_role("button", name="返回总览", exact=True).click()
    expect(page.locator(".overview-page")).to_be_visible()
    navigate(page, "analytics")
    page.get_by_role("button", name="查看需求", exact=True).press("Enter")
    expect(page.locator(".tasks-page")).to_be_visible()
    assert not any(path == "/api/ui/stats" for path, _, _ in fixture.requests)
    return {"actions": dimensions, "both_destinations": "PASS", "stats_requests": 0}


def check_live_menu(browser, output):
    from browser_event_pagination import local_hub
    from shared.models import TaskCreate

    records = []
    with local_hub() as (app, url):
        for width in (1440, 390):
            for scheme in ("light", "dark"):
                context = browser.new_context(viewport=dict(width=width, height=900 if width==1440 else 844),
                                              is_mobile=width==390, has_touch=width==390)
                page = context.new_page()
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
                page.goto(url)
                theme(page, scheme)
                page.wait_for_function("live.connected")
                open_menu(page)
                page.keyboard.press("End")
                task = app.state.engine.create_task(TaskCreate(title="Synthetic live menu regression", repo="agent-todo", draft=True))
                event_id = app.state.db.last_event_id(task["id"])
                page.wait_for_function("id => live.cursor >= id", arg=event_id)
                expect(page.locator(".overview-distribution p")).to_have_text(f"{len(records) + 1} 个任务")
                expect(page.locator('[data-space="inbox"]')).to_be_focused()
                expect(page.locator('#space-menu [tabindex="0"]')).to_have_count(1)
                geometry = menu_geometry(page)
                assert all(row["inside"] and all(row["hits"]) for row in geometry)
                page.keyboard.press("Escape")
                expect(page.locator("#space-menu")).to_have_count(0)
                expect(page.locator("#space-switcher")).to_have_attribute("aria-expanded", "false")
                expect(page.locator("#space-switcher")).to_be_focused()
                assert not errors, errors
                records.append(dict(width=width, theme=scheme, native_sse="PASS", menu=geometry, pageerrors=errors))
                context.close()
    (output / "real-hub-measurements.json").write_text(json.dumps(records, ensure_ascii=False, indent=2))
    print("PASS native Hub/SSE menu focus and Escape, four matrix cells", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--baseline")
    parser.add_argument("--real-hub", action="store_true")
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    records = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width in (1440, 390):
            for scheme in ("light", "dark"):
                context = browser.new_context(viewport=dict(width=width, height=900 if width==1440 else 844),
                                              device_scale_factor=1, is_mobile=width==390, has_touch=width==390)
                fixture = DashboardFixture(args.baseline)
                fixture.workers[1].update(online=False, version=None, version_mismatch=None)
                fixture.workers[2].update(draining=True)
                page = context.new_page()
                errors, console_errors = [], []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.on("console", lambda message: console_errors.append(message.text) if message.type=="error" else None)
                page.route("**/*", fixture.route)
                page.goto("http://fixture/")
                login(page)
                theme(page, scheme)
                page.evaluate("document.fonts.ready")
                label = f"{width}-{scheme}"
                menus = [check_menu(page, args.output_dir, label + ("-expanded" if width==1440 else "-drawer"))]
                if width==1440:
                    page.locator("#sidebar-resizer").press("Home")
                    page.wait_for_timeout(220)
                    expect(page.locator(".app-sidebar")).to_have_css("width", "72px")
                    menus.append(check_menu(page, args.output_dir, label + "-collapsed"))
                    page.locator("#sidebar-resizer").hover()
                    page.mouse.down()
                    page.mouse.move(236, 400)
                    page.mouse.up()
                    page.wait_for_timeout(220)
                    expect(page.locator(".app-sidebar")).to_have_css("width", "236px")
                workers = check_workers(page, fixture, args.output_dir, label, width)
                analysis = check_analysis(page, fixture, args.output_dir, label, width)
                assert not errors, errors
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                records.append(dict(width=width, theme=scheme, dpr=1, browser=browser.version,
                                    menus=menus, workers=workers, analysis=analysis,
                                    pageerrors=errors, console_errors=console_errors))
                (args.output_dir / "measurements.json").write_text(json.dumps(records, ensure_ascii=False, indent=2))
                print(f"PASS {label}: menu geometry/keyboard/selection, frozen identity, retained information, analysis return", flush=True)
                context.close()
        if args.real_hub:
            check_live_menu(browser, args.output_dir)
        browser.close()


if __name__ == "__main__":
    main()
