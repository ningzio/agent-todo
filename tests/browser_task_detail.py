"""Approved continuous task-detail layout, stage semantics and refresh checks.

Uses synthetic data only; screenshots go to the supplied scratch directory.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from playwright.sync_api import expect, sync_playwright
from browser_dashboard import DashboardFixture, login, open_task, theme


def event_ids(page):
    return page.locator("#detail-event-list .timeline > li").evaluate_all("rows => rows.map(row => Number(row.dataset.eventKey))")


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



def check_layout(page, width):
    boxes = page.evaluate("""() => {
      const box = selector => { const r = document.querySelector(selector).getBoundingClientRect(); return {x:r.x,y:r.y,right:r.right,bottom:r.bottom,width:r.width,height:r.height}; };
      return {drawer:box('.drawer'),header:box('.drawer-header'),body:box('.drawer-body'),footer:box('.detail-footer'),workflow:box('.detail-workflow'),description:box('#detail-description'),primary:box('.detail-primary'),sidebar:box('.detail-sidebar'),documentWidth:document.documentElement.scrollWidth};
    }""")
    assert boxes['documentWidth'] <= width
    assert abs(boxes['header']['bottom'] - boxes['body']['y']) < 1
    assert abs(boxes['body']['bottom'] - boxes['footer']['y']) < 1
    assert boxes['footer']['bottom'] <= page.viewport_size['height'] + 1
    assert boxes['workflow']['bottom'] <= boxes['description']['y'] + 1
    if width > 900:
        assert boxes['primary']['right'] <= boxes['sidebar']['x'] + 1
    else:
        assert boxes['primary']['bottom'] <= boxes['sidebar']['y'] + 1
    return boxes


def run(output):
    output.mkdir(parents=True, exist_ok=True)
    results=[]
    with sync_playwright() as p:
        browser=p.chromium.launch()
        for width in (1440,1024,900,768,700,390,320):
            context=browser.new_context(viewport=dict(width=width,height=960))
            page=context.new_page(); errors=[]
            page.on('pageerror', lambda e: errors.append(str(e)))
            fixture=DashboardFixture(); page.route('**/*',fixture.route)
            page.goto('http://dashboard.test/'); login(page)
            count=check_stages(page)
            open_task(page,'T-6')
            expect(page.locator('#clarification-answer')).to_be_visible()
            page.locator('#clarification-answer').fill('批准的范围与边界')
            page.locator('#clarification-answer').evaluate('e => e.setSelectionRange(2,5)')
            page.locator('#events-refresh').evaluate('e => e.click()')
            expect(page.locator('#clarification-answer')).to_have_value('批准的范围与边界')
            expect(page.locator('#clarification-answer')).to_be_focused()
            assert page.locator('#clarification-answer').evaluate('e => [e.selectionStart,e.selectionEnd]') == [2,5]
            page.locator('.drawer-body').evaluate('e => e.scrollTop=0')
            geometry=check_layout(page,width)
            for scheme in ('light','dark'):
                page.keyboard.press('Escape'); theme(page,scheme); open_task(page,'T-10')
                for selector in ('#detail-description','#detail-attachments','#detail-result','#detail-clarifications','#detail-events','#detail-design'):
                    assert page.locator(selector).count()==1
                page.screenshot(path=str(output/f'detail-{scheme}-{width}.png'))
            page.keyboard.press('Escape')
            expect(page.locator('.task-row[data-id="T-10"]')).to_be_focused()
            assert not errors,errors
            results.append(dict(width=width,stage_contract_checks=count,geometry=geometry,draft_focus_selection=True,console_errors=errors))
            context.close()
        browser.close()
    (output/'checks.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(results,ensure_ascii=False,indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__); parser.add_argument('--output-dir',type=Path,required=True)
    run(parser.parse_args().output_dir)
