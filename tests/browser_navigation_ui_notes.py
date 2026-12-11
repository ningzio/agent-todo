"""Mobile navigation against a real isolated Hub, SQLite and SSE.

uv run --with playwright python tests/browser_navigation_ui_notes.py --output-dir <scratch>
All content is synthetic. Evidence stays outside the repository.
"""
from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import theme
from browser_event_pagination import local_hub
from shared.models import TaskCreate

ROOT = Path(__file__).resolve().parents[1]


def run(output: Path, baseline: str | None = None):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for scheme in ("light", "dark"):
            with local_hub() as (app, url), browser.new_context(
                viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True,
            ) as context:
                task = app.state.engine.create_task(TaskCreate(title="合成导航任务", repo="agent-todo"))
                page = context.new_page()
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                if baseline:
                    def old_asset(route):
                        asset = urlparse(route.request.url).path.removeprefix("/static/")
                        body = subprocess.check_output(["git", "show", f"{baseline}:server/web/{asset}"], cwd=ROOT)
                        route.fulfill(body=body, content_type="text/css" if asset.endswith(".css") else "text/javascript")
                    page.route("**/static/dashboard.*", old_asset)
                assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
                page.goto(url)
                expect(page.locator(".agent-shell")).to_be_visible()
                theme(page, scheme)
                page.keyboard.press("Escape")
                page.locator("#nav-toggle").tap()
                expect(page.locator("#nav-toggle")).to_have_attribute("aria-expanded", "true")
                expect(page.locator("#nav-scrim")).to_be_visible()
                cursor = app.state.db.add_event(task["id"], "fixture", "progress", "合成后台进展")
                page.wait_for_function("cursor => live.cursor >= cursor && !live.refreshing && !live.pendingSnapshot", arg=cursor)
                expect(page.locator(".agent-shell")).to_have_class("agent-shell mobile-nav-open")
                page.screenshot(path=str(output / f"nav-sse-{scheme}.png"))
                expect(page.locator("#nav-toggle")).to_have_attribute("aria-expanded", "true")
                expect(page.locator("#nav-scrim")).to_be_visible()
                # Tap the exposed right edge of the backdrop, with no forced click.
                page.locator("#nav-scrim").tap(position={"x": 380, "y": 200})
                expect(page.locator("#nav-toggle")).to_have_attribute("aria-expanded", "false")
                page.locator("#nav-toggle").tap()
                page.keyboard.press("Escape")
                expect(page.locator("#nav-scrim")).to_be_hidden()
                expect(page.locator("#nav-toggle")).to_be_focused()
                expect(page.locator("#nav-toggle")).to_have_attribute("aria-expanded", "false")
                page.locator("#nav-toggle").tap()
                expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
                # The inner space menu closes before the surrounding mobile nav.
                page.locator("#space-switcher").press("Enter")
                expect(page.locator(".space-menu")).to_be_visible()
                page.keyboard.press("Escape")
                expect(page.locator(".space-menu")).to_have_count(0)
                expect(page.locator("#space-switcher")).to_have_attribute("aria-expanded", "false")
                expect(page.locator("#space-switcher")).to_be_focused()
                expect(page.locator("#nav-toggle")).to_have_attribute("aria-expanded", "true")
                expect(page.locator("#nav-scrim")).to_be_visible()
                page.screenshot(path=str(output / f"space-escape-{scheme}.png"))
                page.keyboard.press("Escape")
                expect(page.locator("#nav-scrim")).to_be_hidden()
                expect(page.locator("#nav-toggle")).to_be_focused()
                page.locator("#nav-toggle").tap()
                expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
                sizes = []
                for selector in (".workspace-switch", ".primary-nav .nav-item", ".sidebar-bottom .nav-item"):
                    for el in page.locator(selector).all():
                        box = el.bounding_box()
                        assert box["height"] >= 44 and box["width"] >= 44, (selector, box)
                        assert el.evaluate("""el => {
                            const r = el.getBoundingClientRect();
                            return [r.top + 1, r.bottom - 1].every(y => el.contains(document.elementFromPoint(r.x + r.width / 2, y)));
                        }"""), selector
                        sizes.append({"selector": selector, "width": box["width"], "height": box["height"]})
                page.locator('.primary-nav [data-view="tasks"]').tap()
                expect(page.locator("#nav-scrim")).to_be_hidden()
                expect(page.locator(".agent-shell")).to_have_attribute("data-view", "tasks")
                page.locator("#menu").tap()
                for selector in ("#nav-toggle", ".app-topbar .actions .btn"):
                    for el in page.locator(selector).all():
                        box = el.bounding_box()
                        assert box["width"] >= 44 and box["height"] >= 44, (selector, box)
                        sizes.append({"selector": selector, "width": box["width"], "height": box["height"]})
                page.screenshot(path=str(output / f"menu-targets-{scheme}.png"))
                page.keyboard.press("Escape")
                expect(page.locator("#menu")).to_be_focused()
                page.locator("#nav-toggle").tap()
                page.locator("#rail-ob").tap()
                expect(page.locator("#dialog-title")).to_have_text("发件箱")
                expect(page.locator("#nav-scrim")).to_be_hidden()
                expect(page.locator("#nav-toggle")).to_have_attribute("aria-expanded", "false")
                expect(page.locator(".app-sidebar")).to_have_css("visibility", "hidden")
                expect(page.locator("#dialog-close")).to_be_focused()
                assert page.locator("#dialog-close").evaluate("""el => {
                    const r = el.getBoundingClientRect();
                    return el.contains(document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2));
                }""")
                page.screenshot(path=str(output / f"outbox-from-nav-{scheme}.png"))
                page.locator("#dialog-close").tap()
                expect(page.locator("#nav-toggle")).to_be_focused()
                page.locator("#nav-toggle").tap()
                page.set_viewport_size({"width": 701, "height": 844})
                expect(page.locator("#nav-scrim")).to_be_hidden()
                page.set_viewport_size({"width": 390, "height": 844})
                page.keyboard.press("Escape")
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                assert not errors, errors
                results.append({"theme": scheme, "viewport": page.viewport_size, "sse_backdrop": True,
                                "backdrop_tap": True, "escape_focus_return": True, "outbox_layer_and_focus": True,
                                "space_then_nav_escape": True, "desktop_backdrop_hidden": True,
                                "targets": sizes, "pageerrors": errors})
        browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--baseline")
    args = parser.parse_args()
    run(args.output_dir, args.baseline)
