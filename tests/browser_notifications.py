"""Real isolated Hub checks for notification recovery and timeline geometry.

uv run --with playwright python tests/browser_notifications.py --output-dir <scratch>
Only synthetic data and in-memory email providers; no external delivery.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate, theme
from browser_event_pagination import local_hub
from server.notifier.base import SendResult
from server.notifier.console import ConsoleEmailProvider
from shared.models import TaskCreate


class UnreachableMail:
    name = "fixture"

    async def send(self, message):
        return SendResult(provider=self.name, ok=False, error="Fixture unreachable: " + "x" * 300)


def drain(notifier):
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(asyncio.run, notifier.process_outbox_once()).result()


def seed(app):
    engine, notifier = app.state.engine, app.state.notifier
    notifier.settings.muse_email = "fixture@example.test"
    notifier.settings.notify_max_per_window = 1
    task = engine.create_task(TaskCreate(title="通知异常与恢复 · 合成验证", repo="agent-todo"))
    tid = task["id"]
    engine.claim("fixture-worker", ["codex"])
    engine.request_clarification(tid, "Who handles the unreachable target?")
    notifier.provider = UnreachableMail()
    assert drain(notifier) == 0
    engine.answer_clarification(tid, "Try the recovered provider")
    engine.claim("fixture-worker", ["codex"])
    engine.request_clarification(tid, "A second decision")
    notifier.provider = ConsoleEmailProvider()
    assert drain(notifier) == 1
    engine.answer_clarification(tid, "Check cooldown")
    engine.claim("fixture-worker", ["codex"])
    engine.request_clarification(tid, "The suppressed decision still needs attention")
    return tid


def checks(page, url, tid, width, output):
    page.goto(url)
    page.locator("#tok").fill("pagination-fixture")
    page.locator("#go").click()
    expect(page.locator(".agent-shell")).to_be_visible()
    navigate(page, "list")
    results = []
    for scheme in ("light", "dark"):
        theme(page, scheme)
        if width <= 700:
            page.locator("#nav-toggle").click()
        page.locator("#rail-ob").click()
        expect(page.locator(".outbox-item")).to_have_count(3)
        expect(page.locator(".outbox-item .status")).to_have_text(["已抑制", "已发送", "发送失败"])
        expect(page.locator(".outbox-task-link")).to_have_count(3)
        page.evaluate("document.fonts.ready")
        metrics = page.locator(".drawer-body").evaluate("""e => {
            const error = e.querySelector('.form-error'), button = e.querySelector('.outbox-task-link');
            const style = node => getComputedStyle(node);
            const rect = node => { const r=node.getBoundingClientRect(); return {x:r.x,y:r.y,width:r.width,height:r.height}; };
            const luminance = color => {
              const values=color.match(/[0-9.]+/g)?.slice(0,3).map(Number) || [0,0,0];
              const linear=values.map(value => { const n=value/255; return n<=.04045 ? n/12.92 : ((n+.055)/1.055)**2.4; });
              return .2126*linear[0]+.7152*linear[1]+.0722*linear[2];
            };
            const contrast = (foreground, background) => {
              const l1=luminance(foreground), l2=luminance(background);
              return Number(((Math.max(l1,l2)+.05)/(Math.min(l1,l2)+.05)).toFixed(2));
            };
            const title=e.querySelector('.outbox-item h3'), status=e.querySelector('.outbox-item .status');
            const select=e.querySelector('#outbox-status'), refresh=e.querySelector('#outbox-refresh');
            const item=e.querySelector('.outbox-item'), toolbar=e.querySelector('.outbox-toolbar');
            const itemStyles=style(item), titleStyles=style(title), statusStyles=style(status);
            const background = node => {
              while (node) {
                const color=style(node).backgroundColor;
                if (color!=='rgba(0, 0, 0, 0)' && color!=='transparent') return color;
                node=node.parentElement;
              }
              return 'rgb(255, 255, 255)';
            };
            const panelBg=background(e);
            const toolbarStyles=style(toolbar), selectStyles=style(select), refreshStyles=style(refresh);
            return {client:e.clientWidth, scroll:e.scrollWidth,
                pageWidth:document.documentElement.clientWidth, documentWidth:document.documentElement.scrollWidth,
                theme:document.documentElement.dataset.theme,
                toolbar:{...rect(toolbar),gap:toolbarStyles.gap,marginBottom:toolbarStyles.marginBottom},
                filter:{...rect(select),border:selectStyles.borderTopWidth,radius:selectStyles.borderTopLeftRadius,
                    padding:selectStyles.padding,fontSize:selectStyles.fontSize,color:selectStyles.color},
                refresh:{...rect(refresh),height:refresh.getBoundingClientRect().height,radius:refreshStyles.borderTopLeftRadius,
                    icon:refresh.querySelector('svg')?rect(refresh.querySelector('svg')):null},
                firstItem:{...rect(item),padding:itemStyles.padding,borderBottom:itemStyles.borderBottomWidth,
                    radius:itemStyles.borderRadius,shadow:itemStyles.boxShadow},
                title:{...rect(title),fontSize:titleStyles.fontSize,lineHeight:titleStyles.lineHeight,
                    client:title.clientWidth,scroll:title.scrollWidth},
                status:{...rect(status),fontSize:statusStyles.fontSize,centerDelta:Number((status.getBoundingClientRect().top+status.getBoundingClientRect().height/2-(title.getBoundingClientRect().top+title.getBoundingClientRect().height/2)).toFixed(2)),
                    color:statusStyles.color,contrast:contrast(statusStyles.color,background(status))},
                taskLink:{...rect(button),minHeight:button.getBoundingClientRect().height,color:style(button).color,
                    contrast:contrast(style(button).color,background(button))},
                error:{color:style(error).color,contrast:contrast(style(error).color,panelBg)},
                lastBorder:getComputedStyle(e.querySelector('.outbox-item:last-of-type')).borderBottomWidth};
        }""")
        assert metrics["scroll"] <= metrics["client"]
        assert metrics["documentWidth"] <= metrics["pageWidth"]
        assert metrics["taskLink"]["minHeight"] >= 44 and metrics["lastBorder"] == "0px"
        assert metrics["status"]["contrast"] >= 4.5 and metrics["taskLink"]["contrast"] >= 4.5
        assert abs(metrics["status"]["centerDelta"]) <= 1, metrics["status"]
        assert metrics["title"]["scroll"] <= metrics["title"]["client"]
        # Compare resolved semantic colors, since the UI derives its error token
        # in the active theme (a raw custom property need not be an RGB string).
        assert page.locator(".form-error").evaluate("e => getComputedStyle(e).color !== getComputedStyle(e.previousElementSibling).color")
        page.screenshot(path=str(output / f"notifications-{width}-{scheme}.png"), full_page=False)
        page.locator(".outbox-task-link").first.click()
        expect(page.locator(".drawer")).to_have_attribute("data-task-id", tid)
        page.locator("#detail-tab-activity").click()
        expect(page.locator("#detail-event-list")).to_contain_text("通知发送失败")
        expect(page.locator("#detail-event-list")).to_contain_text("通知已抑制")
        geometry = page.locator("#detail-event-list .timeline > li").first.evaluate("""e => {
            const row=e.getBoundingClientRect(), dot=getComputedStyle(e,'::before');
            const host=e.closest('.detail-event-list').getBoundingClientRect();
            const left=row.left+parseFloat(getComputedStyle(e).borderLeftWidth)+parseFloat(dot.left);
            const time=e.querySelector('time'), label=e.querySelector('.event-label');
            const center=node => node ? node.getBoundingClientRect().top+node.getBoundingClientRect().height/2 : null;
            return {dotLeft:left, hostLeft:host.left, width:parseFloat(dot.width), dotTop:parseFloat(dot.top),
              row:{x:row.x,y:row.y,width:row.width,height:row.height,borderLeft:getComputedStyle(e).borderLeftWidth,
                borderColor:getComputedStyle(e).borderLeftColor,padding:getComputedStyle(e).padding},
              dotColor:dot.backgroundColor,dotRadius:dot.borderRadius,
              time:time?{fontSize:getComputedStyle(time).fontSize,lineHeight:getComputedStyle(time).lineHeight,
                centerY:center(time)}:null,
              label:label?{fontSize:getComputedStyle(label).fontSize,lineHeight:getComputedStyle(label).lineHeight,
                centerY:center(label)}:null,
              labelCenterDelta:time&&label?Number((center(label)-center(time)).toFixed(2)):null,
              host:{x:host.x,y:host.y,width:host.width,height:host.height,clientWidth:e.closest('.detail-event-list').clientWidth,
                scrollWidth:e.closest('.detail-event-list').scrollWidth}};
        }""")
        assert geometry["dotLeft"] >= geometry["hostLeft"] and geometry["width"] == 7
        assert geometry["host"]["scrollWidth"] <= geometry["host"]["clientWidth"]
        page.screenshot(path=str(output / f"notification-detail-{width}-{scheme}.png"), full_page=False)
        page.locator("#detail-event-list").screenshot(path=str(output / f"timeline-crop-{width}-{scheme}.png"))
        page.locator("#detail-event-list .timeline > li").first.screenshot(path=str(output / f"timeline-row-zoom-{width}-{scheme}.png"))
        results.append({"theme": scheme, "outbox": metrics, "timeline": geometry})
        page.locator("#dialog-close").click()
    return results


def run(output):
    output.mkdir(parents=True, exist_ok=True)
    with local_hub() as (app, url), sync_playwright() as p:
        tid = seed(app)
        browser = p.chromium.launch()
        results, errors = [], []
        try:
            for width, height in ((1440, 1000), (390, 844)):
                context = browser.new_context(viewport={"width": width, "height": height}, device_scale_factor=2)
                try:
                    page = context.new_page()
                    page.on("pageerror", lambda error: errors.append(str(error)))
                    results.append({"width": width, "checks": checks(page, url, tid, width, output)})
                    print(f"PASS notification recovery and timeline {width}px", flush=True)
                finally:
                    context.close()
            context = browser.new_context(viewport={"width": 390, "height": 844})
            try:
                page = context.new_page()
                assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
                task = app.state.engine.create_task(TaskCreate(title="Pending delivery refresh", repo="agent-todo"))
                app.state.engine.claim("fixture-worker", ["codex"])
                app.state.engine.request_clarification(task["id"], "Refresh after delivery")
                page.goto(url)
                expect(page.locator(".agent-shell")).to_be_visible()
                page.locator("#nav-toggle").click()
                page.locator("#rail-ob").click()
                expect(page.locator(".outbox-item .status").first).to_have_text("待发送")
                assert drain(app.state.notifier) == 1
                page.locator("#outbox-refresh").click()
                expect(page.locator(".outbox-item .status").first).to_have_text("已发送")
                expect(page.locator("#outbox-refresh")).to_be_focused()
                results.append({"check": "refresh after provider recovery", "passed": True})
            finally:
                context.close()
        finally:
            browser.close()
        assert not errors, errors
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    run(parser.parse_args().output_dir)
