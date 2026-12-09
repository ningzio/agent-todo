"""Detail navigation and modal focus regression against an isolated local Hub.

uv run --with playwright python tests/browser_detail_navigation.py --output-dir <scratch>
Uses synthetic tasks, real mouse/keyboard input and a temporary SQLite database.
"""
from __future__ import annotations

import argparse
import base64
import json
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import PNG, navigate
from browser_event_pagination import local_hub
from shared.models import AttachmentUpload, TaskCreate


def hit_test(target):
    return target.evaluate("""el => {
        const r = el.getBoundingClientRect(), x = r.x + r.width / 2, y = r.y + r.height / 2;
        const hit = document.elementFromPoint(x, y);
        return {x, y, tag: hit.tagName, class: hit.className, navigation_hit: el.contains(hit)};
    }""")


def check_inert(page, blocking):
    expect(page.locator('.drawer')).to_have_attribute('aria-modal', str(blocking).lower())
    actual = page.locator('[data-background]').evaluate_all('els => els.map(el => el.inert)')
    assert actual == [blocking, blocking, True], actual


def check_closed(page):
    expect(page.locator('#ov')).to_have_count(0)
    assert page.locator('[data-background]').evaluate_all('els => els.every(el => !el.inert)')
    assert page.evaluate("!state.dialogOpen && detailTimer === null && document.body.style.overflow === ''")


def check_trap(page, last):
    page.locator('#dialog-close').focus()
    page.keyboard.press('Shift+Tab')
    expect(page.locator(last)).to_be_focused()
    page.keyboard.press('Tab')
    expect(page.locator('#dialog-close')).to_be_focused()


def check_navigation(page, url, tid, output, width):
    errors, console_errors, detail_requests = [], [], []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.on('console', lambda message: console_errors.append(message.text) if message.type == 'error' else None)
    page.on('request', lambda request: detail_requests.append(request.url)
            if urlparse(request.url).path == f'/api/ui/tasks/{tid}' else None)
    # Authenticate before loading the UI to keep the console free of expected 401s.
    assert page.request.post(url + '/api/auth/login', data={'token': 'pagination-fixture'}).ok
    page.goto(url)
    row = page.locator(f'.task-row[data-id="{tid}"]')
    target = page.locator('.primary-nav [data-view="workers"]' if width > 700 else '#menu')
    expect(row).to_be_visible()
    before = hit_test(target)

    def open_detail():
        row.click()
        expect(page.locator('.task-detail')).to_be_visible()
        check_inert(page, False)

    open_detail()
    opened = hit_test(target)
    assert before['navigation_hit'] and opened['navigation_hit'], (before, opened)
    page.screenshot(path=str(output / f'detail-navigation-{width}.png'))
    # Reproduce T-199's actual coordinate click, without force or JS click().
    page.mouse.click(opened['x'], opened['y'])
    if width <= 700:
        page.locator('.mobile-nav[data-view="workers"]').click()
    expect(page.locator('.agent-shell')).to_have_attribute('data-view', 'workers')
    expect(page.locator('.workers-page')).to_be_visible()
    check_closed(page)
    page.screenshot(path=str(output / f'workers-after-detail-{width}.png'))

    for destination in ('board', 'list', 'attention'):
        navigate(page, 'list')
        open_detail()
        if width <= 700:
            page.locator('#menu').click()
        page.locator(f'{".primary-nav" if width > 700 else ".actions"} [data-view="{destination}"]').click()
        expect(page.locator('.agent-shell')).to_have_attribute('data-view', 'list' if destination == 'attention' else destination)
        if destination == 'attention':
            expect(page.locator('#filter-attention')).to_have_attribute('aria-pressed', 'true')
        check_closed(page)

    navigate(page, 'list')
    open_detail()
    # A parallel panel must allow keyboard navigation outside the detail as well.
    target.focus()
    page.keyboard.press('Shift+Tab')
    expect(page.locator('.primary-nav [data-view="board"]' if width > 700 else '#new')).to_be_focused()
    page.keyboard.press('Tab')
    expect(target).to_be_focused()
    page.locator('#dialog-close').click()
    check_closed(page)
    expect(row).to_be_focused()
    open_detail()
    page.keyboard.press('Escape')
    check_closed(page)
    expect(row).to_be_focused()

    if width > 700:
        for selector in ('[data-status-filter="running"]', '[data-executor="codex"]', '#sidebar-reset'):
            open_detail()
            page.locator(selector).click()
            check_closed(page)
            expect(row).to_be_visible()

    # Replacing a detail with a real form must still disable all shell controls.
    open_detail()
    page.locator('#new').click()
    check_inert(page, True)
    check_trap(page, '#c-go')
    blocked = hit_test(target)
    assert not blocked['navigation_hit'], blocked
    page.mouse.click(blocked['x'], blocked['y'])
    # A backdrop click may dismiss the form, but must not navigate the shell.
    expect(page.locator('.agent-shell')).to_have_attribute('data-view', 'list')
    page.keyboard.press('Escape')
    check_closed(page)

    open_detail()
    page.locator('#a-cancel').click()
    check_inert(page, True)
    check_trap(page, '#feedback-go')
    page.screenshot(path=str(output / f'cancel-confirmation-{width}.png'))
    page.locator('#feedback-back').click()
    expect(page.locator('.task-detail')).to_be_visible()
    check_inert(page, False)

    # Image preview is a true modal over a non-modal detail; closing it restores
    # the detail's narrower inert scope and its original focus target.
    preview = page.locator('.attachment-preview').first
    preview.click()
    expect(page.locator('#lightbox')).to_have_attribute('aria-modal', 'true')
    expect(page.locator('#preview-image')).to_be_visible()
    assert page.locator('[data-background]').evaluate_all('els => els.every(el => el.inert)')
    assert page.locator('.drawer').evaluate('el => el.inert')
    page.locator('#preview-download').focus()
    page.keyboard.press('Shift+Tab')
    expect(page.locator('#preview-zoom-in')).to_be_focused()
    page.keyboard.press('Tab')
    expect(page.locator('#preview-download')).to_be_focused()
    page.keyboard.press('Escape')
    expect(preview).to_be_focused()
    assert not page.locator('.drawer').evaluate('el => el.inert')
    check_inert(page, False)
    navigate(page, 'workers')
    check_closed(page)

    # Leaving during the initial fetch must invalidate the late response.
    navigate(page, 'list')
    pending = []
    pattern = f'**/api/ui/tasks/{tid}'
    page.route(pattern, lambda route: pending.append(route))
    row.click()
    expect(page.locator('.detail-loading')).to_be_visible()
    check_inert(page, False)
    navigate(page, 'workers')
    check_closed(page)
    assert len(pending) == 1
    with page.expect_response(lambda response: urlparse(response.url).path == f'/api/ui/tasks/{tid}'):
        pending[0].fulfill(response=pending[0].fetch())
    page.unroute(pattern)
    page.evaluate('() => new Promise(requestAnimationFrame)')
    expect(page.locator('.workers-page')).to_be_visible()
    check_closed(page)

    # SSE suppresses the fallback timer; navigation must cancel either mode.
    navigate(page, 'list')
    open_detail()
    assert page.evaluate('live.connected ? detailTimer === null : detailTimer !== null')
    page.clock.install()
    navigate(page, 'workers')
    count = len(detail_requests)
    page.clock.run_for(6000)
    assert len(detail_requests) == count
    check_closed(page)
    assert not errors and not console_errors, (errors, console_errors)
    return dict(width=width, before=before, detail_open=opened,
                all_navigation=True, close_and_escape=True, nonmodal_keyboard=True,
                form_and_confirmation_focus_traps=True, nested_lightbox=True,
                late_response_ignored=True, detail_poll_cancelled=True,
                js_errors=errors, console_errors=console_errors)


def run(output, widths):
    output.mkdir(parents=True, exist_ok=True)
    with local_hub() as (app, url), sync_playwright() as p:
        engine = app.state.engine
        task = engine.create_task(TaskCreate(title='详情导航回归 · 合成任务'))
        assert engine.claim('navigation-fixture', ['codex'])['id'] == task['id']
        engine.upload_attachment(task['id'], AttachmentUpload(
            filename='synthetic.png', content_base64=base64.b64encode(PNG).decode(), media_type='image/png'))
        engine.create_task(TaskCreate(title='另一合成任务', draft=True))
        browser = p.chromium.launch()
        results = dict(browser=browser.version, local_hub=True, checks=[])
        try:
            for width in widths:
                context = browser.new_context(viewport=dict(width=width, height=960))
                try:
                    results['checks'].append(check_navigation(context.new_page(), url, task['id'], output, width))
                    print(f'PASS detail navigation and modal focus {width}px', flush=True)
                finally:
                    context.close()
        finally:
            browser.close()
    (output / 'checks.json').write_text(json.dumps(results, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--widths', type=lambda value: tuple(map(int, value.split(','))), default=(1440, 1024, 768, 390, 320))
    args = parser.parse_args()
    run(args.output_dir, args.widths)
