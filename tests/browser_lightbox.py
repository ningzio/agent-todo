"""Image attachment interaction regression, with synthetic data only.

Run: uv run --with playwright python tests/browser_lightbox.py --output-dir <task-scratch>/lightbox
Uses real Chromium mouse/keyboard input and emulated mobile multi-touch input.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import ROOT, DashboardFixture, login, open_task


def picture(width, height, title):
    return f'''<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">
      <rect width="100%" height="100%" fill="#e9edf7"/>
      <rect x="40" y="40" width="{width - 80}" height="{height - 80}" rx="12" fill="white" stroke="#4058c7" stroke-width="4"/>
      <text x="80" y="120" font-family="sans-serif" font-size="40" fill="#202024">{title}</text>
      <path d="M80 160H{width - 80}" stroke="#e4e4e7" stroke-width="4"/>
      <rect x="80" y="200" width="{width - 160}" height="160" fill="#dfe4ff"/>
      <text x="100" y="290" font-family="sans-serif" font-size="32" fill="#3449ad">Original: {width} x {height}</text>
      <path d="M80 420H{width - 80}M80 480H{width - 80}M80 540H{width - 80}" stroke="#a1a1aa" stroke-width="12"/>
    </svg>'''


def install_fixtures(page):
    fixture = DashboardFixture()
    tasks, workers = fixture.tasks, fixture.workers
    fixture.authenticated = True
    images = [dict(id=f"image-{n}", name=name, media_type="image/svg+xml", size_bytes=2048)
              for n, name in enumerate(("桌面设计稿.svg", "手机设计稿.svg", "尚未展开的截图.svg"))]
    # Keep this legacy lightbox fixture's non-image rows as true download-only
    # files; text attachments are previewable in the dashboard now.
    documents = [dict(id=f"document-{n}", name=f"交付记录 {n}.zip", media_type="application/zip", size_bytes=32)
                 for n in range(4)]
    attachments = [images[0], documents[0], images[1], *documents[1:], images[2]]

    def handler(route):
        path = urlparse(route.request.url).path
        if path == "/api/ui/overview":
            return route.fulfill(json={"tasks": tasks, "workers": workers})
        if "/attachments/" in path:
            attachment_id = path.rsplit("/", 1)[1]
            if attachment_id.startswith("document-"):
                return route.fulfill(body="Synthetic download fixture", content_type="text/plain",
                                     headers={"Content-Disposition": 'attachment; filename="fixture.txt"'})
            portrait = attachment_id == "image-1"
            return route.fulfill(body=picture(800 if portrait else 1600, 1500 if portrait else 1000,
                                              "Mobile layout" if portrait else "Desktop layout"),
                                 content_type="image/svg+xml")
        if path.startswith("/api/ui/tasks/"):
            task = next(t for t in tasks if t["id"] == path.rsplit("/", 1)[1])
            data = fixture.detail(task["id"], {})
            data["attachments"] = attachments if task["id"] == "T-8" else images[:1]
            return route.fulfill(json=data)
        if path == "/":
            return route.fulfill(path=str(ROOT / "server/web/index.html"), content_type="text/html")
        if path.startswith("/static/"):
            target = ROOT / "server/web" / path.removeprefix("/static/")
            return route.fulfill(path=str(target), content_type={".js": "text/javascript", ".css": "text/css",
                                                               ".woff2": "font/woff2"}[target.suffix])
        return fixture.route(route)

    page.route("**/*", handler)
    page.goto("http://dashboard.test/")
    open_task(page, "T-8")
    expect(page.locator(".attachment-list > li")).to_have_count(6)
    return images


def loaded(page, title="桌面设计稿.svg"):
    expect(page.locator("#lightbox-title")).to_have_text(title)
    expect(page.locator("#preview-image")).to_be_visible()
    expect(page.locator("#preview-status")).not_to_be_visible()


def image_size(page):
    return page.locator("#preview-image").bounding_box()


def assert_size(page, expected):
    size = image_size(page)
    assert abs(size["width"] - expected["width"]) < 2, (size, expected)
    assert abs(size["height"] - expected["height"]) < 2, (size, expected)


def check_common(page, output, label):
    lightbox = page.locator("#lightbox")
    # Clicking a filename and clicking the thumbnail enter the same viewer.
    page.locator("#preview-image-0 .attachment-name").click()
    loaded(page)
    expect(page.locator("#preview-counter")).to_have_text("1 / 3")
    # Browser navigation shortcuts must remain unhandled; plain arrows still switch.
    assert page.evaluate("""() => ['altKey', 'ctrlKey', 'metaKey'].every(modifier =>
        ['ArrowLeft', 'ArrowRight'].every(key => document.dispatchEvent(
            new KeyboardEvent('keydown', {key, [modifier]: true, bubbles: true, cancelable: true}))))""")
    expect(page.locator("#preview-counter")).to_have_text("1 / 3")
    expect(lightbox).to_have_attribute("aria-modal", "true")
    bounds = lightbox.bounding_box()
    assert bounds["x"] == bounds["y"] == 0
    assert bounds["width"] == page.viewport_size["width"]
    assert bounds["height"] == page.viewport_size["height"]
    for button in lightbox.locator("button:visible").all():
        box = button.bounding_box()
        assert min(box["width"], box["height"]) >= 44
    page.screenshot(path=str(output / f"{label}-fit.png"))
    page.locator("#preview-next").click()
    loaded(page, "手机设计稿.svg")
    expect(page.locator("#preview-counter")).to_have_text("2 / 3")
    page.keyboard.press("ArrowRight")
    loaded(page, "尚未展开的截图.svg")
    expect(page.locator("#preview-counter")).to_have_text("3 / 3")
    # The seventh attachment is reachable without expanding the six visible rows.
    expect(page.locator(".attachment-list > li")).to_have_count(6)
    expect(page.locator("#preview-download")).to_have_attribute("href", "/api/ui/tasks/T-8/attachments/image-2")
    page.locator("#preview-next").click()
    loaded(page)
    page.keyboard.press("ArrowLeft")
    loaded(page, "尚未展开的截图.svg")
    page.locator("#preview-prev").click()
    loaded(page, "手机设计稿.svg")
    page.keyboard.press("Escape")
    expect(lightbox).to_have_count(0)
    expect(page.locator(".drawer")).to_be_visible()
    expect(page.locator("#preview-image-0")).to_be_focused()
    # Non-image entries keep their normal download and never enter the lightbox.
    with page.expect_download() as download:
        page.locator('.attachment-link[href$="document-0"]').click()
    # The API suite covers download bytes; this routed page checks link behavior.
    assert download.value.url.endswith("/api/ui/tasks/T-8/attachments/document-0")
    expect(lightbox).to_have_count(0)
    page.locator("#preview-image-0 img").click()
    loaded(page)
    page.locator(".lightbox-viewport").click(position={"x": 2, "y": 2})
    expect(lightbox).to_have_count(0)
    expect(page.locator("#preview-image-0")).to_be_focused()


def check_desktop(page, output):
    page.locator("#preview-image-0 img").click()
    loaded(page)
    fitted = image_size(page)
    image = page.locator("#preview-image")
    image.click()
    enlarged = image_size(page)
    assert enlarged["width"] > fitted["width"] * 1.5
    center = page.locator(".lightbox-viewport").bounding_box()
    cx, cy = center["x"] + center["width"] / 2, center["y"] + center["height"] / 2
    page.mouse.move(cx, cy)
    page.mouse.down()
    page.mouse.move(cx + 100, cy + 70, steps=8)
    page.mouse.up()
    panned = image_size(page)
    assert abs(panned["x"] - enlarged["x"]) > 50
    assert abs(panned["y"] - enlarged["y"]) > 30
    assert_size(page, enlarged)  # Ending a drag must not toggle zoom.
    page.screenshot(path=str(output / "desktop-pan.png"))
    # Polling the running detail uses a separate DOM and keeps this view intact.
    page.locator("#preview-close").focus()
    page.evaluate("showDetail('T-8')")
    assert_size(page, enlarged)
    assert abs(image_size(page)["x"] - panned["x"]) < 1
    expect(page.locator("#preview-close")).to_be_focused()
    image.click()
    assert_size(page, fitted)
    page.mouse.move(cx + 100, cy)
    page.mouse.wheel(0, -60)
    page.wait_for_function("w => document.querySelector('#preview-image').getBoundingClientRect().width > w * 1.4", arg=fitted["width"])
    wheel_size = image_size(page)
    page.mouse.wheel(0, 25)
    page.wait_for_function("w => document.querySelector('#preview-image').getBoundingClientRect().width < w", arg=wheel_size["width"])
    page.locator("#preview-reset").click()
    assert_size(page, fitted)
    image.focus()
    page.keyboard.press("Enter")
    assert image_size(page)["width"] > fitted["width"] * 1.5
    page.keyboard.press("Space")
    assert_size(page, fitted)
    page.locator("#preview-zoom-in").click()
    assert image_size(page)["width"] > fitted["width"] * 1.4
    page.locator("#preview-zoom-out").click()
    assert_size(page, fitted)
    # Collapsing the image viewport must preserve a finite scale and recover on resize.
    viewport = page.locator(".lightbox-viewport")
    original_scale = page.locator("#preview-scale").inner_text()
    viewport.evaluate("e => { e.style.width = '0px'; e.style.height = '0px'; }")
    page.evaluate("() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))")
    expect(page.locator("#preview-scale")).to_have_text(original_scale)
    viewport.evaluate("e => { e.style.width = ''; e.style.height = ''; }")
    page.wait_for_function("w => Math.abs(document.querySelector('#preview-image').getBoundingClientRect().width - w) < 2", arg=fitted["width"])
    # Tab and Shift+Tab stay in the active dialog, including the zoom controls.
    page.locator("#preview-download").focus()
    page.keyboard.press("Shift+Tab")
    expect(page.locator("#preview-zoom-in")).to_be_focused()
    page.keyboard.press("Tab")
    expect(page.locator("#preview-download")).to_be_focused()
    page.locator("#preview-close").click()
    expect(page.locator("#preview-image-0")).to_be_focused()


def touch(cdp, kind, points):
    cdp.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": [
        {"id": i, "x": x, "y": y, "radiusX": 2, "radiusY": 2} for i, x, y in points]})


def check_mobile(page, context, output, label):
    page.locator("#preview-image-0 img").tap()
    loaded(page)
    fitted = image_size(page)
    page.locator("#preview-image").tap()
    assert image_size(page)["width"] > fitted["width"] * 1.5
    page.locator("#preview-image").tap()
    assert_size(page, fitted)
    bounds = page.locator(".lightbox-viewport").bounding_box()
    cx, cy = bounds["x"] + bounds["width"] / 2, bounds["y"] + bounds["height"] / 2
    cdp = context.new_cdp_session(page)
    touch(cdp, "touchStart", [(0, cx - 25, cy), (1, cx + 25, cy)])
    for distance in (35, 50, 65, 80):
        touch(cdp, "touchMove", [(0, cx - distance, cy), (1, cx + distance, cy)])
    touch(cdp, "touchEnd", [])
    pinched = image_size(page)
    assert pinched["width"] > fitted["width"] * 2.5
    assert page.evaluate("visualViewport.scale") == 1
    touch(cdp, "touchStart", [(0, cx, cy)])
    for step in range(1, 6):
        touch(cdp, "touchMove", [(0, cx + step * 16, cy + step * 8)])
    touch(cdp, "touchEnd", [])
    assert_size(page, pinched)
    assert abs(image_size(page)["x"] - pinched["x"]) > 40
    page.screenshot(path=str(output / f"{label}-pinch-pan.png"))
    touch(cdp, "touchStart", [(0, cx - 80, cy), (1, cx + 80, cy)])
    for distance in (65, 50, 35, 20):
        touch(cdp, "touchMove", [(0, cx - distance, cy), (1, cx + distance, cy)])
    touch(cdp, "touchEnd", [])
    assert_size(page, fitted)
    page.locator("#preview-next").tap()
    loaded(page, "手机设计稿.svg")
    page.locator("#preview-zoom-in").tap()
    page.locator("#preview-reset").tap()
    expect(page.locator("#preview-reset")).to_be_disabled()
    page.set_viewport_size({"width": 844, "height": 390})
    expect(page.locator("#preview-close")).to_be_in_viewport()
    expect(page.locator("#preview-zoom-in")).to_be_in_viewport()
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.screenshot(path=str(output / f"{label}-landscape.png"))
    page.locator("#preview-close").tap()
    expect(page.locator("#lightbox")).to_have_count(0)
    page.set_viewport_size({"width": int(label.split("-")[1]), "height": 844})
    cdp.detach()


def check_failure_and_single(page, output, label, images):
    # Use a new URL so an already decoded image cannot hide the simulated failure.
    images[1]["id"] = "image-error"
    page.route("**/attachments/image-error?preview=1", lambda route: route.fulfill(status=500))
    page.evaluate("showDetail('T-8')")
    page.locator("#preview-image-0").click()
    loaded(page)
    page.locator("#preview-next").click()
    expect(page.locator("#preview-status")).to_have_text("图片暂时无法预览，请下载查看。")
    expect(page.locator("#preview-zoom-in")).to_be_disabled()
    expect(page.locator("#preview-download")).to_be_visible()
    page.screenshot(path=str(output / f"{label}-error.png"))
    page.locator("#preview-next").click()
    loaded(page, "尚未展开的截图.svg")
    expect(page.locator("#preview-reset")).to_be_disabled()
    expect(page.locator("#preview-zoom-in")).to_be_enabled()
    page.keyboard.press("Escape")
    page.keyboard.press("Escape")
    open_task(page, "T-5")
    page.locator("#preview-image-0").click()
    loaded(page)
    expect(page.locator("#preview-prev")).not_to_be_visible()
    expect(page.locator("#preview-next")).not_to_be_visible()
    page.keyboard.press("ArrowRight")
    expect(page.locator("#preview-counter")).to_have_text("1 / 1")
    page.keyboard.press("Escape")
    expect(page.locator("#preview-image-0")).to_be_focused()


def check_pinch_backdrop_close(page, context, output, label, images):
    """A pinch must not swallow the next image's first backdrop tap, even before load."""
    cdp = context.new_cdp_session(page)
    original_id = images[1]["id"]
    for state in ("loading", "error"):
        images[1]["id"] = f"pinch-{state}"
        pattern = f"**/attachments/pinch-{state}?preview=1"
        pending = []
        page.route(pattern, lambda route: pending.append(route) if state == "loading" else route.fulfill(status=500))
        page.evaluate("showDetail('T-8')")
        page.locator("#preview-image-0").tap()
        loaded(page)
        viewport = page.locator(".lightbox-viewport")
        bounds = viewport.bounding_box()
        cx, cy = bounds["x"] + bounds["width"] / 2, bounds["y"] + bounds["height"] / 2
        initial = image_size(page)
        touch(cdp, "touchStart", [(0, cx - 25, cy), (1, cx + 25, cy)])
        touch(cdp, "touchMove", [(0, cx - 70, cy), (1, cx + 70, cy)])
        touch(cdp, "touchEnd", [])
        assert image_size(page)["width"] > initial["width"] * 2
        page.locator("#preview-next").tap()
        expect(page.locator("#lightbox-title")).to_have_text("手机设计稿.svg")
        expect(page.locator("#preview-status")).to_have_text(
            "正在加载图片…" if state == "loading" else "图片暂时无法预览，请下载查看。")
        expect(page.locator("#preview-image")).not_to_be_visible()
        expect(page.locator("#preview-zoom-in")).to_be_disabled()
        page.screenshot(path=str(output / f"{label}-pinch-{state}-backdrop.png"))
        viewport.tap(position={"x": 2, "y": 2})
        expect(page.locator("#lightbox")).to_have_count(0)
        expect(page.locator(".drawer")).to_be_visible()
        expect(page.locator("#preview-image-0")).to_be_focused()
        for route in pending:
            route.fulfill(status=500)
        page.unroute(pattern)
    images[1]["id"] = original_id
    cdp.detach()


def run(output):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width, mobile in ((1440, False), (390, True), (320, True)):
            label = f"mobile-{width}" if mobile else "desktop"
            context = browser.new_context(viewport={"width": width, "height": 844},
                                          is_mobile=mobile, has_touch=mobile)
            page = context.new_page()
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            images = install_fixtures(page)
            page.evaluate("document.fonts.ready")
            check_common(page, output, label)
            if mobile:
                check_mobile(page, context, output, label)
                check_pinch_backdrop_close(page, context, output, label, images)
            else:
                check_desktop(page, output)
            check_failure_and_single(page, output, label, images)
            assert not errors, errors
            results.append({"viewport": width, "mobile_touch": mobile, "checks": "passed", "console_errors": errors})
            context.close()
        browser.close()
    report = json.dumps(results, ensure_ascii=False, indent=2)
    (output / "checks.json").write_text(report + "\n")
    print(report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    run(parser.parse_args().output_dir)
