"""Approved task-detail layout and interaction regression with synthetic API data.

Run: uv run --with playwright python tests/browser_task_detail.py --output-dir <scratch>
No live Hub, credentials, task data or external network resources are used.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import MARKDOWN, detail_fixture, fixtures
from browser_lightbox import install_fixtures


def scroll_top(page):
    return page.locator(".drawer-body").evaluate("e => e.scrollTop")


def anchor_top(page):
    return page.evaluate("""() => {
        const body = document.querySelector('.drawer-body');
        return document.querySelector('.detail-tabs-anchor').getBoundingClientRect().top
            - body.getBoundingClientRect().top + body.scrollTop;
    }""")


def select_tab(page, name):
    # ResizeObserver may reflow the two-column detail after a viewport change.
    # Wait for the browser's two layout frames before aiming a real pointer.
    page.evaluate("new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))")
    tab = page.locator(f"#tab-{name}")
    # Click the visible sticky control directly. Playwright's automatic
    # scrollIntoView can otherwise scroll a sticky button to its natural box.
    box = tab.bounding_box()
    body = page.locator(".drawer-body").bounding_box()
    if box["y"] < body["y"] or box["y"] + box["height"] > body["y"] + body["height"]:
        set_scroll(page, anchor_top(page))
    tab.evaluate("""e => {
        const nav = e.closest('[role=tablist]'), box = e.getBoundingClientRect(), clip = nav.getBoundingClientRect();
        if (box.left < clip.left) nav.scrollLeft -= clip.left - box.left;
        if (box.right > clip.right) nav.scrollLeft += box.right - clip.right;
    }""")
    page.evaluate("new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))")
    box = tab.bounding_box()
    x, y = box["x"] + box["width"] / 2, box["y"] + box["height"] / 2
    if page.evaluate("navigator.maxTouchPoints > 0"):
        page.touchscreen.tap(x, y)
    else:
        page.mouse.click(x, y)
    expect(page.locator(f"#tab-{name}")).to_have_attribute("aria-selected", "true")


def sticky(page):
    return page.evaluate("""() => Math.abs(document.querySelector('.detail-tabs-shell').getBoundingClientRect().top
        - document.querySelector('.drawer-body').getBoundingClientRect().top) < 1""")


def set_scroll(page, value):
    page.locator(".drawer-body").evaluate("(e, top) => e.scrollTop = top", value)


def event_ids(page):
    return page.locator("#detail-events .timeline > li").evaluate_all("els => els.map(e => Number(e.dataset.eventKey))")


def check_stages(page):
    """Validate display contracts against the workflow templates and gate semantics."""
    # Names match shared/workflows.py; include_review only affects design_first.
    paths = [
        ("simple", False, ["execute", "end"]),
        ("research", False, ["research", "end"]),
        ("dev_review", False, ["dev", "review", "end"]),
        ("design_first", False, ["design", "design_review", "develop", "end"]),
        ("design_first", True, ["design", "design_review", "develop", "review", "end"]),
    ]
    checks = 0
    for workflow, review, path in paths:
        for stage in path[:-1]:
            for status, label in [("running", "进行中"), ("queued", "排队中"), ("blocked", "待答复"), ("failed", "失败")]:
                actual = page.evaluate("""task => {
                    const host = document.createElement('div'); host.innerHTML = stageChain(task);
                    return {path: [...host.querySelectorAll('[data-stage]')].map(e => e.dataset.stage),
                        current: host.querySelector('[aria-current=step]').dataset.stage,
                        label: host.querySelector('[aria-current=step] .stage-state').textContent,
                        complete: host.querySelectorAll('.complete').length,
                        end: host.querySelector('[data-stage=end] .stage-state').textContent};
                }""", dict(workflow_type=workflow, include_review=review, current_stage=stage, status=status))
                assert actual == dict(path=path, current=stage, label=label, complete=path.index(stage), end="未结束"), actual
                checks += 1
        terminal = page.evaluate("""task => {
            const host = document.createElement('div'); host.innerHTML = stageChain(task);
            return [...host.querySelectorAll('.stage-state')].map(e => e.textContent);
        }""", dict(workflow_type=workflow, include_review=review, current_stage=path[-2], status="done"))
        assert terminal == ["已完成"] * len(path)
        checks += 1
    for status, stage, expected in [("draft", "design", "待批准"), ("in_review", "design_review", "待批准"),
                                    ("in_review", "review", "待验收"), ("cancelled", "develop", "已取消")]:
        task = dict(workflow_type="design_first", include_review=True, current_stage=stage, status=status)
        actual = page.evaluate("""task => {
            const host = document.createElement('div'); host.innerHTML = stageChain(task);
            return {labels: [...host.querySelectorAll('.stage-state')].map(e => e.textContent),
                current: host.querySelector('[aria-current=step]')?.dataset.stage};
        }""", task)
        assert expected in actual["labels"]
        if stage == "design_review":
            assert actual["current"] == "design_review" and actual["labels"][2] == "未开始"
        if stage == "review":
            assert actual["current"] == "end" and actual["labels"][:-1] == ["已完成"] * 4
        if status == "cancelled":
            assert actual["labels"][2:] == ["已取消", "未执行", "已取消"]
        checks += 1
    unknown = page.evaluate("stageChain({workflow_type:'unknown', current_stage:'<script>', status:'running'})")
    assert "阶段信息暂不可用" in unknown and "<script>" not in unknown and "stage-chain" not in unknown
    return checks + 1


def check_layout(page, width, expanded=False):
    """Check geometry and DOM order, including the common readable content column."""
    set_scroll(page, 0)
    layout = page.evaluate("""() => {
        const rect = s => {
            const el = document.querySelector(s), box = el.getBoundingClientRect(), css = getComputedStyle(el);
            return {left: box.left, right: box.right, top: box.top, bottom: box.bottom, width: box.width,
                contentLeft: box.left + parseFloat(css.paddingLeft),
                contentRight: box.right - parseFloat(css.paddingRight)};
        };
        const order = ['.drawer-header', '.detail-workflow', '.stage-chain', '#detail-description', '#detail-criteria',
            '.detail-tabs-shell', '.detail-panel:not([hidden])'];
        return {domOrder: order.every((s, i) => !i || !!(document.querySelector(order[i - 1])
                .compareDocumentPosition(document.querySelector(s)) & Node.DOCUMENT_POSITION_FOLLOWING)),
            drawer: rect('.drawer'), overlay: rect('#ov'), header: rect('.drawer-header'),
            body: rect('.drawer-body'), workflow: rect('.detail-workflow'), chain: rect('.stage-chain'),
            description: rect('#detail-description'), text: rect('#detail-description > .markdown'),
            criteria: rect('#detail-criteria .markdown'), tabs: rect('.detail-tabs-shell'), nav: rect('#detail-tabs'),
            panel: rect('.detail-panel:not([hidden])'), footer: rect('.detail-footer'),
            documentWidth: document.documentElement.scrollWidth, drawerScroll: document.querySelector('.drawer').scrollWidth};
    }""")
    assert layout['domOrder'], layout
    assert layout['header']['bottom'] == layout['body']['top']
    assert layout['workflow']['bottom'] <= layout['description']['top']
    assert layout['description']['bottom'] <= layout['tabs']['top'] < layout['panel']['top']
    assert layout['body']['bottom'] == layout['footer']['top']
    assert layout['footer']['bottom'] <= page.viewport_size['height'] + 1
    assert layout['documentWidth'] <= width and layout['drawerScroll'] <= layout['drawer']['width'] + 1
    # The approved full-width detail allocates a main reading column and a
    # metadata/event rail; expansion also covers the workspace navigation.
    assert min(width - 40, 500) <= layout['text']['width'] <= 1100
    for key in ('description', 'tabs', 'panel'):
        assert abs(layout[key]['contentLeft'] - layout['text']['left']) <= 6, (key, layout)
        assert abs(layout[key]['contentRight'] - layout['text']['right']) <= 10, (key, layout)
    assert abs(layout['criteria']['left'] - layout['text']['left']) <= 1
    assert abs(layout['criteria']['right'] - layout['text']['right']) <= 1
    assert abs(layout['nav']['left'] - layout['text']['left']) <= 1
    for selector in ('.detail-controls > .btn', '.detail-actions button:visible'):
        for button in page.locator(selector).all():
            box = button.bounding_box()
            assert box['x'] >= layout['drawer']['left'] and box['x'] + box['width'] <= width + 1
            if width <= 700:
                assert min(box['width'], box['height']) >= 44
    expected_left = 0 if width <= 700 or expanded else 184
    assert layout['drawer']['left'] == layout['overlay']['left'] == expected_left
    assert layout['drawer']['width'] == width - expected_left
    assert layout['drawer']['top'] == layout['overlay']['top'] == (0 if width <= 700 else 48)
    assert layout['footer']['bottom'] == page.viewport_size['height']
    if width > 700:
        expect(page.locator('.detail-side')).to_be_visible()
        assert page.locator('.detail-side').bounding_box()['x'] >= layout['text']['right']
    return layout


def check_expansion(page, data, output, width, normal_layout):
    button = page.locator('#detail-expand')
    drawer = page.locator('.drawer')
    expect(button).to_be_enabled()
    expect(button).to_have_attribute('aria-label', '展开详情')
    expect(button).to_have_attribute('title', '展开详情')
    expect(button).to_have_attribute('aria-pressed', 'false')
    assert button.evaluate('e => e.nextElementSibling.id') == 'dialog-close'
    enter_icon = button.inner_html()
    normal_box = drawer.bounding_box()
    page.evaluate("window.expandedPanel = document.querySelector('.drawer')")
    button.click()
    expect(drawer).to_have_class('drawer task-detail is-expanded')
    expect(button).to_have_attribute('aria-label', '收起详情')
    expect(button).to_have_attribute('title', '收起详情')
    expect(button).to_have_attribute('aria-pressed', 'true')
    assert button.inner_html() != enter_icon
    assert page.evaluate('document.fullscreenElement === null && window.fullscreenCalls === 0')
    expanded_layout = check_layout(page, width, expanded=True)
    if width > 1024:
        assert expanded_layout['text']['width'] > normal_layout['text']['width']
    page.screenshot(path=str(output / f'detail-expanded-{width}.png'))

    # Original root/body, sticky navigation and fixed footer survive expansion and refresh.
    expect(page.locator('[data-stage="develop"] .stage-state')).to_have_text('进行中')
    header_top = page.locator('.drawer-header').bounding_box()['y']
    select_tab(page, 'events')
    set_scroll(page, anchor_top(page) + 180)
    position = scroll_top(page)
    assert sticky(page) and position > 0
    assert page.locator('.drawer-header').bounding_box()['y'] == header_top
    assert drawer.evaluate('e => e.scrollTop') == 0
    page.screenshot(path=str(output / f'detail-expanded-sticky-{width}.png'))
    button.focus()
    page.evaluate("showDetail('T-8')")
    assert page.evaluate("document.querySelector('.drawer') === window.expandedPanel")
    expect(button).to_be_focused()
    expect(button).to_have_attribute('aria-pressed', 'true')
    expect(page.locator('#tab-events')).to_have_attribute('aria-selected', 'true')
    assert abs(scroll_top(page) - position) < 1 and sticky(page)

    # Force real text reflow, rather than testing with a description that fits both widths.
    description = data['task']['description']
    data['task']['description'] += '\n\n' + '长描述验证：持续追踪阶段进度，保留阅读位置，并查看完整验收标准。' * 60
    page.evaluate("showDetail('T-8')")
    set_scroll(page, anchor_top(page) + 180)
    expanded_anchor = anchor_top(page)
    relative = scroll_top(page) - anchor_top(page)
    button.click()
    assert drawer.bounding_box() == normal_box
    assert sticky(page) and abs(scroll_top(page) - anchor_top(page) - relative) < 1
    collapsed_anchor = anchor_top(page)
    if width > 1024:
        assert collapsed_anchor > expanded_anchor + 20
    button.click()
    assert sticky(page) and abs(scroll_top(page) - anchor_top(page) - relative) < 1
    # Short panels must still fill the body so their tab strip stays stuck after reflow.
    select_tab(page, 'info')
    set_scroll(page, anchor_top(page) + 20)
    button.click()
    assert sticky(page)
    button.click()
    assert sticky(page)
    select_tab(page, 'events')
    assert abs(scroll_top(page) - anchor_top(page) - relative) < 1
    data['task']['description'] = description
    page.evaluate("showDetail('T-8')")

    # The attachment viewer remains usable; Escape closes it before collapsing the panel.
    select_tab(page, 'attachments')
    preview = page.locator('#preview-fixture-shot')
    preview.click()
    expect(page.locator('#preview-image')).to_be_visible()
    image_width = page.locator('#preview-image').bounding_box()['width']
    page.locator('#preview-zoom-in').click()
    assert page.locator('#preview-image').bounding_box()['width'] > image_width
    page.evaluate("showDetail('T-8')")
    expect(page.locator('#preview-image')).to_be_visible()
    page.screenshot(path=str(output / f'detail-expanded-lightbox-{width}.png'))
    page.keyboard.press('Escape')
    expect(page.locator('#lightbox')).to_have_count(0)
    expect(preview).to_be_focused()
    expect(button).to_have_attribute('aria-pressed', 'true')
    page.keyboard.press('Escape')
    expect(drawer).to_be_visible()
    expect(button).to_have_attribute('aria-label', '展开详情')
    expect(button).to_have_attribute('aria-pressed', 'false')
    assert not drawer.evaluate("e => e.classList.contains('is-expanded')")
    assert button.inner_html() == enter_icon
    assert drawer.bounding_box() == normal_box
    select_tab(page, 'result')
    check_layout(page, width)
    page.screenshot(path=str(output / f'detail-collapsed-{width}.png'))
    page.keyboard.press('Escape')
    expect(drawer).to_have_count(0)

    # No Fullscreen API support is needed, including when the methods do not exist.
    page.evaluate("""() => {
        Element.prototype.requestFullscreen = undefined;
        document.exitFullscreen = undefined;
        Object.defineProperty(document, 'fullscreenEnabled', {value: false});
    }""")
    page.evaluate("showDetail('T-8')")
    expect(button).to_be_enabled()
    button.click()
    expect(button).to_have_attribute('aria-pressed', 'true')
    page.locator('#dialog-close').click()
    expect(drawer).to_have_count(0)
    page.evaluate("showDetail('T-8')")
    expect(button).to_have_attribute('aria-pressed', 'false')
    assert page.evaluate('document.fullscreenElement === null && window.fullscreenCalls === 0')
    select_tab(page, 'result')
    set_scroll(page, 0)
    return dict(layout=expanded_layout, native_fullscreen_calls=0,
                long_description_tab_top=dict(expanded=expanded_anchor, collapsed=collapsed_anchor),
                toggle='page expansion/collapse, icon, label, pressed state, close/reopen passed',
                escape='lightbox first, then collapse, then close',
                interactions='sticky tabs, reading position on reflow, refresh/focus, footer and lightbox passed',
                unavailable_api='expands with disabled/missing Fullscreen API')


def check_page(page, data, output, width):
    task = data["task"]
    body = page.locator(".drawer-body")
    page.evaluate("showDetail('T-8')")
    select_tab(page, "result")
    set_scroll(page, 0)
    page.evaluate("document.fonts.ready")
    expect(page.locator("#detail-description")).to_be_visible()
    expect(page.locator("#detail-result .markdown")).to_have_count(1)
    assert page.locator("#detail-description details").count() == 0
    assert page.locator(".attachment-list, #detail-events li").count() == 0
    assert page.locator("#detail-tabs [role=tab]").evaluate_all("els => els.map(e => e.dataset.tab)") == [
        "overview", "result", "attachments", "events", "clarifications", "related", "info"]
    assert page.locator('[role="tab"][tabindex="0"]').count() == 1
    layout = check_layout(page, width)
    page.screenshot(path=str(output / f"detail-overview-{width}.png"))
    expansion = check_expansion(page, data, output, width, layout)

    # The tab strip remains at the body viewport top, below the fixed header.
    top = anchor_top(page)
    set_scroll(page, top + 180)
    assert sticky(page)
    header_top = page.locator(".drawer-header").bounding_box()["y"]
    select_tab(page, "events")
    assert sticky(page) and abs(scroll_top(page) - top) < 1, (sticky(page), scroll_top(page), top, anchor_top(page), page.evaluate("currentDetailView.positions"))
    assert event_ids(page) == list(range(45, 0, -1))
    assert page.locator("#detail-events .markdown li").evaluate_all("els => els.length > 0 && els.every(e => getComputedStyle(e).borderLeftWidth === '0px')")
    expect(page.locator("#detail-events .event-latest")).to_have_text("最新")
    expect(page.locator("#events-more")).to_have_count(0)
    assert len(event_ids(page)) == 45 and event_ids(page)[-1] == 1
    set_scroll(page, top + 160)
    events_position = scroll_top(page)
    select_tab(page, "info")
    assert sticky(page)
    select_tab(page, "events")
    assert abs(scroll_top(page) - events_position) < 1
    assert len(event_ids(page)) == 45

    # Polling while reading leaves the same event at the same screen position.
    set_scroll(page, top + 260)
    first = page.locator('#detail-events li[data-event-key="44"]')
    before_y = first.bounding_box()["y"]
    data["events"].append(dict(id=46, actor="codex", event_type="progress", content="新增进度 · 合成验证记录",
                               created_at="2026-12-08T12:01:00+00:00"))
    page.evaluate("showDetail('T-8')")
    assert event_ids(page)[0] == 45 and len(event_ids(page)) == 45
    expect(page.locator("#events-new")).to_have_text("有 1 条新事件 · 查看")
    assert abs(first.bounding_box()["y"] - before_y) < 1
    page.locator("#events-new").click()
    assert event_ids(page)[:3] == [46, 45, 44]
    assert abs(scroll_top(page) - anchor_top(page)) < 1
    page.screenshot(path=str(output / f"detail-sticky-events-{width}.png"))
    assert page.locator(".drawer-header").bounding_box()["y"] == header_top

    # Arrow/Home/End navigation uses one tab stop and reveals the selected tab.
    page.locator("#tab-events").focus()
    page.keyboard.press("End")
    expect(page.locator("#tab-info")).to_be_focused()
    expect(page.locator("#detail-info")).to_be_visible()
    tab_box, nav_box = page.locator("#tab-info").bounding_box(), page.locator("#detail-tabs").bounding_box()
    assert tab_box["x"] >= nav_box["x"] - 1 and tab_box["x"] + tab_box["width"] <= nav_box["x"] + nav_box["width"] + 1
    page.keyboard.press("ArrowRight")
    expect(page.locator("#tab-overview")).to_be_focused()
    page.keyboard.press("Home")
    expect(page.locator("#tab-overview")).to_be_focused()
    page.keyboard.press("Tab")
    expect(page.locator("#detail-overview")).to_be_focused()
    assert page.locator('[role="tab"][tabindex="0"]').count() == 1

    select_tab(page, "attachments")
    expect(page.locator(".attachment-list li")).to_have_count(2)
    preview = page.locator("#preview-fixture-shot")
    preview.click()
    expect(page.locator("#preview-image")).to_be_visible()
    page.locator("#preview-close").click()
    expect(preview).to_be_focused()
    expect(page.locator("#tab-attachments")).to_have_attribute("aria-selected", "true")
    page.screenshot(path=str(output / f"detail-attachments-{width}.png"))

    # Draft text, selection, focus, active tab and reading position survive refresh.
    task.update(status="blocked", blocking_question="请确认本轮验证使用预发布环境。")
    page.evaluate("showDetail('T-8')")
    expect(page.locator('[data-stage="develop"] .stage-state')).to_have_text("待答复")
    page.locator("#a-clarify").click()
    answer = page.locator("#clarification-answer")
    expect(answer).to_be_focused()
    answer.fill("使用预发布环境。\n保留这段尚未提交的答复。")
    answer.evaluate("e => e.setSelectionRange(2, 6)")
    before = scroll_top(page)
    page.evaluate("showDetail('T-8')")
    expect(answer).to_be_focused()
    expect(answer).to_have_value("使用预发布环境。\n保留这段尚未提交的答复。")
    assert answer.evaluate("e => [e.selectionStart, e.selectionEnd]") == [2, 6]
    assert abs(scroll_top(page) - before) < 1
    select_tab(page, "result")
    select_tab(page, "clarifications")
    expect(answer).to_have_value("使用预发布环境。\n保留这段尚未提交的答复。")
    page.screenshot(path=str(output / f"detail-blocked-{width}.png"))
    assert page.evaluate("document.querySelector('.drawer').scrollWidth <= document.querySelector('.drawer').clientWidth + 1")

    task.update(status="failed", current_stage="review", stage="review")
    page.evaluate("showDetail('T-8')")
    expect(page.locator('[data-stage="review"] .stage-state')).to_have_text("失败")
    expect(page.locator('[data-stage="end"] .stage-state')).to_have_text("未结束")
    task.update(status="in_review", current_stage="design_review", stage="design_review")
    page.evaluate("showDetail('T-8')")
    expect(page.locator('[data-stage="design_review"] .stage-state')).to_have_text("待批准")
    expect(page.locator('[data-stage="develop"] .stage-state')).to_have_text("未开始")
    expect(page.locator("#a-approve-design")).to_be_visible()
    assert page.locator(".detail-controls").evaluate("e => [...e.children].map(c => c.id || c.className)") == [
        "detail-more", "detail-expand", "dialog-close"]
    controls = page.locator(".detail-controls > *").evaluate_all("els => els.map(e => e.getBoundingClientRect().top)")
    assert max(controls) - min(controls) < 1
    expect(page.locator("#a-done")).to_have_count(0)
    select_tab(page, "result")
    set_scroll(page, 0)
    page.screenshot(path=str(output / f"detail-design-gate-{width}.png"))

    # Configuration must omit the optional review node and mark final acceptance at end.
    task.update(include_review=False, current_stage="develop", stage="develop", status="in_review")
    page.evaluate("showDetail('T-8')")
    expect(page.locator('[data-stage="review"]')).to_have_count(0)
    expect(page.locator('[data-stage="end"] .stage-state')).to_have_text("待验收")
    expect(page.locator(".workflow-note")).to_contain_text("未开启开发后独立审查")
    expect(page.locator("#a-done")).to_be_visible()
    expect(page.locator("#a-approve-design")).to_have_count(0)
    stage_checks = check_stages(page)
    # Footer and horizontal navigation must fit at narrow and intermediate widths.
    for test_width in (320, 390, 700, 768, 1024, 1440):
        page.set_viewport_size(dict(width=test_width, height=844 if test_width <= 700 else 1000))
        select_tab(page, "info")
        set_scroll(page, anchor_top(page) + 20)
        page.wait_for_timeout(30)
        assert sticky(page)
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        assert page.evaluate("document.querySelector('.drawer').scrollWidth <= document.querySelector('.drawer').clientWidth + 1")
        footer = page.locator(".detail-footer").bounding_box()
        assert footer["y"] + footer["height"] <= page.viewport_size["height"] + 1
        if test_width <= 700:
            for button in page.locator(".detail-footer button:visible").all():
                box = button.bounding_box()
                assert box["height"] >= 44 and box["width"] >= 44
    return dict(width=width, layout=layout, expansion=expansion, stage_contracts=stage_checks, checks="passed",
                event_order="id DESC; first page count comes from events_total",
                reading_anchor="preserved within 1px on new events", draft_focus_selection="preserved",
                breakpoints=[320, 390, 700, 768, 1024, 1440])


def run(output):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width in (1440, 390, 320):
            print(f"Checking task detail at {width}px", flush=True)
            context = browser.new_context(viewport=dict(width=width, height=1000 if width > 700 else 844),
                                          is_mobile=width <= 700, has_touch=width <= 700)
            context.add_init_script("""
                window.fullscreenCalls = 0;
                const rejectFullscreen = () => {
                    window.fullscreenCalls++;
                    throw new Error('Native fullscreen must never be requested');
                };
                Element.prototype.requestFullscreen = rejectFullscreen;
                document.exitFullscreen = rejectFullscreen;
            """)
            page = context.new_page()
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            install_fixtures(page)
            task = fixtures()[0][0]
            task.update(title="任务详情页改版 · 验证示例", status="running", workflow_type="design_first", include_review=True,
                        current_stage="develop", stage="develop", last_progress_message="桌面与移动端布局验证中 · 合成数据",
                        description="把任务详情整理为「阶段进度 → 描述 → 横向 tab」，让进度、目标与交付内容一眼可见。\n\n"
                                    "- 阶段进度置顶，当前阶段明确高亮。\n- 描述与验收标准常驻，切换 tab 时保留在页面中。\n"
                                    "- 结果、附件与事件分区阅读，tab 栏随滚动吸顶。\n- 事件按时间倒序排列，最新进展在最上面。",
                        acceptance_criteria="设计经用户批准后进入开发；桌面与移动端验证布局、吸顶、阶段状态及事件倒序。",
                        result_summary=MARKDOWN * 5)
            data = detail_fixture(task)
            now = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)
            data["events"] = [dict(id=i, actor="codex", event_type="progress", content=f"事件 {i} · 合成验证记录\n\n" + MARKDOWN,
                                   created_at=(now + timedelta(minutes=i)).isoformat()) for i in range(1, 44)]
            data["events"] += [dict(id=44, actor="admin", event_type="clarification_answered", content="沿用批准版式。",
                                    created_at="2026-12-08T12:00:00+00:00"),
                               dict(id=45, actor="codex", event_type="progress", content="同一时刻按 ID 稳定倒序。",
                                    created_at="2026-12-08T20:00:00+08:00")]
            # Return oldest first to catch reversing only the already-sliced first page.
            page.route("**/api/ui/tasks/T-8", lambda route: route.fulfill(json=data))
            results.append(check_page(page, data, output, width))
            assert not errors, errors
            results[-1]["console_errors"] = errors
            context.close()
        browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    run(args.output_dir)
