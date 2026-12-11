"""Task UI accessibility checks against an isolated Hub and synthetic data.

uv run --with playwright python tests/browser_task_ui_notes.py --output-dir <scratch>
Use --baseline <ref> to check the same interactions against an earlier UI.
"""
from __future__ import annotations

import argparse
import base64
import json
import subprocess
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import ROOT, navigate, theme
from browser_event_pagination import local_hub
from shared.models import AttachmentUpload, TaskCreate


def seed(app):
    engine = app.state.engine
    ready = engine.create_task(TaskCreate(title="合成验收任务", repo="agent-todo"))["id"]
    assert engine.claim("ui-notes-fixture", ["codex"])["id"] == ready
    for index in range(7):
        engine.upload_attachment(ready, AttachmentUpload(
            filename=f"合成说明-{index}.txt", content_base64=base64.b64encode(b"synthetic").decode(),
            media_type="text/plain",
        ))
    engine.submit_stage_result(ready, "合成验收结果")
    blocked = engine.create_task(TaskCreate(title="合成澄清任务", repo="agent-todo"))["id"]
    assert engine.claim("ui-notes-fixture", ["codex"])["id"] == blocked
    engine.request_clarification(blocked, "请确认合成验收范围")
    gate = engine.create_task(TaskCreate(title="合成设计审批", repo="agent-todo", workflow_type="design_first"))["id"]
    assert engine.claim("ui-notes-fixture", ["codex", "antigravity"])["id"] == gate
    engine.submit_stage_result(gate, "合成设计结果", attachments=[AttachmentUpload(
        filename="design.html", content_base64=base64.b64encode(b"<!doctype html><title>Fixture</title>").decode(),
        media_type="text/html",
    )])
    return ready, blocked, gate


def inside_strip(page):
    return page.locator('[role="tab"][aria-selected="true"]').evaluate("""el => {
        const r = el.getBoundingClientRect(), host = el.parentElement.getBoundingClientRect();
        return r.left >= host.left && r.right <= host.right;
    }""")


def target(page, selector, size):
    el = page.locator(selector)
    expect(el).to_be_visible()
    el.scroll_into_view_if_needed()
    box = el.bounding_box()
    assert box["width"] >= size and box["height"] >= size, (selector, box, size)
    # Both horizontal edges must resolve to the same control, without forced clicks.
    assert el.evaluate("""el => {
        const r = el.getBoundingClientRect();
        return [r.left + 1, r.right - 1].every(x => el.contains(document.elementFromPoint(x, r.top + r.height / 2)));
    }"""), selector
    return {"selector": selector, "width": box["width"], "height": box["height"]}


def run(output, baseline=None):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with local_hub() as (app, url), sync_playwright() as p:
        ready, blocked, gate = seed(app)
        browser = p.chromium.launch()
        for width, height in ((1440, 1000), (390, 844)):
            for scheme in ("light", "dark"):
                with browser.new_context(viewport={"width": width, "height": height},
                                         is_mobile=width == 390, has_touch=width == 390) as context:
                    page = context.new_page()
                    errors = []
                    page.on("pageerror", lambda e: errors.append(str(e)))
                    if baseline:
                        def old_asset(route):
                            name = urlparse(route.request.url).path.removeprefix("/static/")
                            data = subprocess.check_output(["git", "show", f"{baseline}:server/web/{name}"], cwd=ROOT)
                            route.fulfill(body=data, content_type="text/css" if name.endswith(".css") else "text/javascript")
                        page.route("**/static/dashboard.*", old_asset)
                    assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
                    page.goto(url)
                    expect(page.locator(".agent-shell")).to_be_visible()
                    theme(page, scheme)
                    navigate(page, "list")
                    for tid, label in ((ready, "待验收"), (blocked, "阻塞"), (gate, "待设计审批")):
                        expect(page.locator(f'.task-row[data-id="{tid}"] .status')).to_have_text(label)
                    page.locator(f'.task-row[data-id="{ready}"]').click()
                    tabs = page.locator('[role="tab"]')
                    tabs.first.focus()
                    for modifier in ("Control", "Meta", "Alt"):
                        page.keyboard.press(f"{modifier}+ArrowRight")
                        expect(tabs.first).to_have_attribute("aria-selected", "true")
                    page.keyboard.press("End")
                    expect(tabs.last).to_be_focused()
                    assert inside_strip(page), "Selected tab is clipped"
                    expect(page.locator('[role="tab"][tabindex="0"]')).to_have_count(1)
                    page.screenshot(path=str(output / f"keyboard-end-{width}-{scheme}.png"))
                    sizes = [target(page, "#events-refresh", 44 if width == 390 else 32)]
                    page.keyboard.press("Home")
                    expect(tabs.first).to_be_focused()
                    assert inside_strip(page)
                    if width == 390:
                        sizes += [target(page, "#detail-tab-overview", 44)]
                    page.keyboard.press("ArrowLeft")
                    expect(tabs.last).to_be_focused()
                    assert inside_strip(page)
                    page.locator('[data-detail-tab="attachments"]').click()
                    if width == 390:
                        sizes += [target(page, "#attachments-more", 44), target(page, "#a-done", 44)]
                    page.locator("#attachments-more").click()
                    expect(page.locator(".attachment-list > li")).to_have_count(7)
                    page.locator("#dialog-close").click()
                    page.locator(f'.task-row[data-id="{blocked}"]').click()
                    page.locator('[data-detail-tab="related"]').click()
                    if width == 390:
                        sizes += [target(page, "#clarification-submit", 44)]
                    page.locator("#clarification-answer").fill("合成答复：保留已有操作")
                    page.locator("#clarification-submit").click()
                    expect(page.locator(".detail-status .status")).to_have_text("排队中")
                    # Restore this fixture for the next matrix cell via TaskEngine.
                    assert app.state.engine.claim("ui-notes-fixture", ["codex"])["id"] == blocked
                    app.state.engine.request_clarification(blocked, "请确认合成验收范围")
                    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                    assert not errors, errors
                    results.append(dict(width=width, theme=scheme, touch_targets=sizes, errors=errors))
        browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--baseline")
    args = parser.parse_args()
    run(args.output_dir, args.baseline)
