"""Real-Hub regression for T-410 F04–F12, using synthetic long content.

uv run --with playwright python tests/browser_task_findings.py --output-dir <scratch>
--baseline <ref> captures the same interactions against an earlier UI.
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
from shared.models import AttachmentUpload, TaskCreate, WorkerFinalizeRequest

LONG_TITLE = "合成标题：三行截断与完整阅读入口：" + "中英混排 layoutReviewWithoutSpaces " * 10 + "验收终点"
FILENAMES = [
    "任务说明-layout-review-跨视口附件名称验证-明暗主题-final-v3.txt",
    "artifact-" + "abcdef0123456789" * 8 + "-9f4a2c8e.tar.gz",
    "无扩展名的中文文件" * 12, "short.txt",
    "emoji-🧪-" + "验证" * 30 + "-final-v4.txt",
    "a<&\"quote-" + "escaped" * 12 + ".txt",
]


def seed(app):
    engine = app.state.engine
    ready = engine.create_task(TaskCreate(title=LONG_TITLE, repo="agent-todo"))["id"]
    assert engine.claim("findings-fixture", ["codex"])["id"] == ready
    for name in FILENAMES:
        engine.upload_attachment(ready, AttachmentUpload(filename=name,
            content_base64=base64.b64encode(b"Synthetic attachment").decode(), media_type="text/plain"))
    engine.submit_stage_result(ready, "# 合成阶段报告\n\n" + "\n\n".join(
        f"第 {i} 项验证：长报告应可滚动阅读，触底后继续滚轮不能移动外层详情。" for i in range(70)))
    blocked = engine.create_task(TaskCreate(title="合成澄清任务", repo="agent-todo"))["id"]
    assert engine.claim("findings-fixture", ["codex"])["id"] == blocked
    engine.request_clarification(blocked, "请确认合成范围，保留所有现有字段。")
    for status in ("draft", "queued", "running", "done", "failed", "cancelled"):
        capability = "findings-" + status
        tid = engine.create_task(TaskCreate(title="合成状态 " + status, repo="agent-todo",
            draft=status == "draft", required_capabilities=[capability], max_retries=0))["id"]
        if status in {"running", "done", "failed"}:
            assert engine.claim("findings-fixture", ["codex", capability])["id"] == tid
        if status == "done":
            engine.submit_stage_result(tid, "合成结果")
            engine.complete_task(tid)
        elif status == "failed":
            engine.finalize_from_worker(tid, WorkerFinalizeRequest(worker_id="findings-fixture", exit_code=1, summary="合成失败"))
        elif status == "cancelled":
            engine.cancel_task(tid, "合成历史")
    return ready, blocked, [a["name"] for a in engine.list_attachments(ready)]


def geometry(locator):
    return locator.evaluate("""el => {
      const r=el.getBoundingClientRect(),s=getComputedStyle(el);
      return {x:r.x,y:r.y,width:r.width,height:r.height,right:r.right,
        scrollHeight:el.scrollHeight,clientHeight:el.clientHeight,scrollWidth:el.scrollWidth,
        clientWidth:el.clientWidth,lineHeight:s.lineHeight,display:s.display,position:s.position,
        background:s.backgroundColor,border:s.borderBottomWidth,overscroll:s.overscrollBehavior,shadow:s.boxShadow};
    }""")


def contrast(locator):
    return locator.evaluate("""el => {
      const rgb=s=>s.match(/[\\d.]+/g).map(Number);
      const blend=(a,b)=>a.slice(0,3).map((v,i)=>v*(a[3]??1)+b[i]*(1-(a[3]??1)));
      const bg=e=>e?blend(rgb(getComputedStyle(e).backgroundColor),bg(e.parentElement)):[255,255,255];
      const lum=c=>c.map(v=>v/255).map(v=>v<=.04045?v/12.92:((v+.055)/1.055)**2.4)
        .reduce((a,v,i)=>a+v*[.2126,.7152,.0722][i],0);
      const ratio=(a,b)=>(Math.max(lum(a),lum(b))+.05)/(Math.min(lum(a),lum(b))+.05);
      const s=getComputedStyle(el),border=rgb(s.borderTopColor),inner=bg(el),outer=bg(el.parentElement);
      return {border:s.borderTopColor,inner,outer,ratios:[ratio(border,inner),ratio(border,outer)]};
    }""")


def run(output, baseline=None):
    output.mkdir(parents=True, exist_ok=True)
    checks, measurements = [], []

    def check(name, passed, detail):
        checks.append(dict(name=name, passed=bool(passed), detail=detail))

    with local_hub() as (app, url), sync_playwright() as p:
        ready, blocked, filenames = seed(app)
        browser = p.chromium.launch()
        version = browser.version
        for width, height in ((1440, 1000), (390, 844), (1024, 960)):
            for scheme in ("light", "dark"):
                key = f"{width}-{scheme}"
                with browser.new_context(viewport={"width": width, "height": height},
                        is_mobile=width == 390, has_touch=width == 390,
                        permissions=["clipboard-read", "clipboard-write"]) as context:
                    page = context.new_page()
                    errors = dict(page=[], console=[], http=[])
                    page.on("pageerror", lambda e: errors["page"].append(str(e)))
                    page.on("console", lambda m: errors["console"].append(m.text) if m.type == "error" else None)
                    page.on("response", lambda r: errors["http"].append([r.status,r.url]) if r.status >= 400 else None)
                    if baseline:
                        def old_asset(route):
                            name = urlparse(route.request.url).path.removeprefix("/static/")
                            data = subprocess.check_output(["git","show",f"{baseline}:server/web/{name}"], cwd=ROOT)
                            route.fulfill(body=data, content_type="text/css" if name.endswith(".css") else "text/javascript")
                        page.route("**/static/dashboard.*", old_asset)
                    assert page.request.post(url + "/api/auth/login", data={"token":"pagination-fixture"}).ok
                    page.goto(url)
                    expect(page.locator(".agent-shell")).to_be_visible()
                    theme(page, scheme)
                    navigate(page, "list")
                    cell = dict(matrix=key, viewport=page.evaluate("({width:innerWidth,height:innerHeight,dpr:devicePixelRatio,coarse:matchMedia('(pointer:coarse)').matches})"))
                    row = page.locator(f'.task-row[data-id="{ready}"]')
                    stored = app.state.db.get_task(ready)
                    check(key+" all list information retained", row.locator("td").count() in (7, 9)
                        and "findings-fixture" in row.locator(".worker-cell").inner_text()
                        and "codex" in row.locator(".executor-cell").inner_text()
                        and row.locator("time").get_attribute("datetime") == stored["updated_at"]
                        and row.locator(".progress-cell").get_attribute("title").startswith("合成阶段报告"),
                        row.inner_text())
                    minimum = 44 if width == 390 else 32
                    for selector in ("#list-view", "#board-view"):
                        r = geometry(page.locator(selector))
                        check(key+selector+" target", min(r["width"],r["height"]) >= minimum,r)
                    for selector in ("#status-chip-running", "#terminal-range"):
                        r = contrast(page.locator(selector))
                        check(key+selector+" contrast",min(r["ratios"])>=3,r)
                    page.screenshot(path=str(output/f"list-{key}.png"))
                    if width == 1024:
                        wrap = page.locator(".task-table-wrap")
                        identity = page.locator(f'.task-row[data-id="{ready}"] td').nth(1)
                        initial = geometry(identity)
                        box = wrap.bounding_box()
                        page.mouse.move(box["x"]+box["width"]-40,box["y"]+60)
                        page.mouse.wheel(500,0)
                        page.wait_for_timeout(300)
                        after = geometry(identity)
                        scroll = wrap.evaluate("e=>({left:e.scrollLeft,width:e.clientWidth,total:e.scrollWidth})")
                        check(key+" frozen identity",scroll["left"]>100 and abs(initial["x"]-after["x"])<1,dict(before=initial,after=after,scroll=scroll))
                        check(key+" scroll seam",initial["shadow"]=="none" and after["shadow"]!="none",[initial["shadow"],after["shadow"]])
                        page.screenshot(path=str(output/f"list-scrolled-{key}.png"))
                        if not baseline:
                            identity.click()
                            expect(page.locator(".drawer")).to_have_attribute("data-task-id",ready)
                        check(key+" browser errors",not any(errors.values()),errors)
                        measurements.append(cell)
                        continue
                    switch = page.locator("#board-view").bounding_box()
                    page.mouse.click(switch["x"]+switch["width"]/2,switch["y"]+switch["height"]-1)
                    expect(page.locator(".kanban-page")).to_be_visible()
                    check(key+" all eight board states retained",page.locator("[data-column-section]").count()==8,
                        page.locator("[data-column-section]").evaluate_all("els=>els.map(e=>e.dataset.columnSection)"))
                    if width == 390:
                        page.locator('[data-column="in_review"]').click()
                    card = page.locator(f'.card[data-id="{ready}"]')
                    card.scroll_into_view_if_needed()
                    title = card.locator(".card-title") if card.locator(".card-title").count() else card.locator("h3")
                    r = geometry(title)
                    check(key+" board title three lines",r["height"]<=3*float(r["lineHeight"].removesuffix("px"))+1,r)
                    cell["board_title"] = r
                    menu = card.locator(".card-move")
                    r = geometry(menu)
                    check(key+" card menu target",min(r["width"],r["height"])>=minimum,r)
                    page.screenshot(path=str(output/f"board-{key}.png"))
                    box=menu.bounding_box()
                    page.mouse.click(box["x"]+box["width"]-1,box["y"]+box["height"]/2)
                    expect(page.locator("#board-move-form")).to_be_visible()
                    page.locator("#board-move-back").click()
                    card.locator(".card-open").click()
                    expect(page.locator("#dialog-title")).to_contain_text(LONG_TITLE)
                    disclosure = page.locator("#detail-title-toggle")
                    if not baseline:
                        expect(disclosure).to_be_visible()
                    check(key+" full title entry",disclosure.is_visible(),geometry(page.locator("#dialog-title")))
                    if disclosure.is_visible():
                        disclosure.click()
                        check(key+" full title readable",page.locator("#detail-title-text").evaluate("e=>getComputedStyle(e).overflowY==='auto' && getComputedStyle(e).webkitLineClamp==='none'"),geometry(page.locator("#detail-title-text")))
                        page.screenshot(path=str(output/f"title-expanded-{key}.png"))
                        title_text = page.locator("#detail-title-text")
                        title_text.hover()
                        page.mouse.wheel(0, 2000)
                        page.wait_for_timeout(150)
                        check(key+" full title end reachable",title_text.evaluate("e=>e.scrollTop+e.clientHeight>=e.scrollHeight-1"),geometry(title_text))
                        page.screenshot(path=str(output/f"title-end-{key}.png"))
                        page.locator('[data-detail-tab="activity"]').click()
                        page.locator("#events-refresh").click()
                        expect(disclosure).to_have_attribute("aria-expanded", "true")
                        check(key+" title reading position survives refresh",title_text.evaluate("e=>e.scrollTop+e.clientHeight>=e.scrollHeight-1"),geometry(title_text))
                        disclosure.click()
                        check(key+" collapsed title returns to beginning",title_text.evaluate("e=>e.scrollTop===0"),geometry(title_text))
                    page.screenshot(path=str(output/f"detail-{key}.png"))
                    r=geometry(page.locator(".detail-properties"))
                    check(key+" no inner property divider",r["border"]=="0px",r)
                    page.locator('[data-detail-tab="attachments"]').click()
                    names=page.locator(".attachment-name")
                    expect(names).to_have_count(len(filenames))
                    for index,name in enumerate(filenames):
                        expect(names.nth(index)).to_have_text(name)
                        tail=names.nth(index).locator(".filename-tail")
                        if len(name)>20:
                            check(key+f" filename {index} suffix",tail.count()==1 and tail.evaluate("e=>e.scrollWidth<=e.clientWidth") if tail.count() else False,geometry(names.nth(index)))
                    page.screenshot(path=str(output/f"attachments-{key}.png"))
                    full_name=page.locator(".attachment-filename").first
                    if full_name.count():
                        full_name.locator("summary").click()
                        expect(full_name.locator(".attachment-full-name")).to_have_text(filenames[0])
                        full_name.locator("button").click()
                        check(key+" copy full filename",page.evaluate("navigator.clipboard.readText()") == filenames[0],filenames[0])
                        page.screenshot(path=str(output/f"filename-expanded-{key}.png"))
                        page.locator('[data-detail-tab="activity"]').click()
                        page.locator("#events-refresh").click()
                        page.locator('[data-detail-tab="attachments"]').click()
                        check(key+" filename survives refresh",full_name.get_attribute("open") is not None,filenames[0])
                    else:
                        check(key+" copy full filename",False,"No full filename entry")
                    page.locator(".attachment-preview").first.click()
                    expect(page.locator("#lightbox-title")).to_have_text(filenames[0])
                    page.keyboard.press("Escape")
                    page.locator('[data-detail-tab="stages"]').click()
                    report=page.locator(".detail-result")
                    report.scroll_into_view_if_needed()
                    host=page.locator(".drawer-body")
                    box=report.bounding_box()
                    page.mouse.move(box["x"]+box["width"]/2,min(box["y"]+100,height-160))
                    for _ in range(60):
                        page.mouse.wheel(0,180)
                        page.wait_for_timeout(20)
                        if report.evaluate("e=>e.scrollTop+e.clientHeight>=e.scrollHeight-1"):
                            break
                    page.wait_for_timeout(200)
                    before=dict(inner=report.evaluate("e=>e.scrollTop"),outer=host.evaluate("e=>e.scrollTop"))
                    page.mouse.wheel(0,180)
                    page.wait_for_timeout(300)
                    after=dict(inner=report.evaluate("e=>e.scrollTop"),outer=host.evaluate("e=>e.scrollTop"))
                    bottom=report.evaluate("e=>e.scrollHeight>e.clientHeight && e.scrollTop+e.clientHeight>=e.scrollHeight-1")
                    room=host.evaluate("e=>e.scrollTop+e.clientHeight<e.scrollHeight-20")
                    check(key+" report scroll containment",bottom and abs(before["outer"]-after["outer"])<1,dict(before=before,after=after,outer_has_room=room,report=geometry(report)))
                    cell["report_scroll"]=dict(before=before,after=after,outer_has_room=room)
                    page.screenshot(path=str(output/f"report-bottom-{key}.png"))
                    page.locator("#dialog-close").click()
                    navigate(page,"list")
                    page.locator(f'.task-row[data-id="{blocked}"]').click()
                    page.locator('[data-detail-tab="related"]').click()
                    r=contrast(page.locator("#clarification-answer"))
                    check(key+" textarea contrast",min(r["ratios"])>=3,r)
                    page.screenshot(path=str(output/f"related-{key}.png"))
                    check(key+" no page overflow",page.evaluate("document.documentElement.scrollWidth<=innerWidth"),width)
                    check(key+" browser errors",not any(errors.values()),errors)
                    measurements.append(cell)
        browser.close()
    result=dict(browser=version,baseline=baseline,checks=checks,measurements=measurements)
    (output/"checks.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    failures=[c for c in checks if not c["passed"]]
    print(json.dumps(dict(browser=version,checks=len(checks),failures=failures),ensure_ascii=False))
    assert not failures,f"{len(failures)} findings checks failed; see checks.json"


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir",type=Path,required=True)
    parser.add_argument("--baseline")
    args=parser.parse_args()
    run(args.output_dir,args.baseline)
