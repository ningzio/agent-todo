"""Integration gaps: grouping, contrast, native drag, keyboard/touch moves.

Synthetic API data only. Real Hub workflow persistence is covered separately by
browser_event_pagination.py. Save evidence outside the repository.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from playwright.sync_api import expect, sync_playwright
from browser_dashboard import DashboardFixture, login, navigate, theme


def check_groups(page, width):
    page.locator('#group-by').select_option('status')
    expect(page.locator('[data-group]')).to_have_count(8)
    page.locator('[data-group="running"]').click()
    expect(page.locator('[data-group="running"]')).to_have_attribute('aria-expanded','false')
    expect(page.locator('.task-row')).to_have_count(12)
    page.locator('[data-group="running"]').press('Enter')
    expect(page.locator('.task-row')).to_have_count(14)
    page.locator('#group-by').select_option('none')
    expect(page.locator('[data-group]')).to_have_count(0)
    expect(page.locator('.task-row')).to_have_count(14)
    if width > 700:
        page.locator('[data-executor="cue"]').click()
        page.locator('[data-executor="antigravity"]').click()
        expect(page.locator('.task-row')).to_have_count(4)
        expect(page.locator('#executor-filter')).to_have_value('selected')
        page.locator('#status-filter').select_option('running')
        expect(page.locator('.task-row')).to_have_count(1)
        page.locator('#board-search').fill('T-12')
        expect(page.locator('.task-row')).to_have_count(1)
        page.locator('#board-search').fill('T-7')
        expect(page.locator('.task-row')).to_have_count(0)
        page.locator('#clear-filters').click()
        expect(page.locator('.task-row')).to_have_count(14)
    page.locator('#group-by').select_option('attention')
    assert abs(page.locator('.task-row').first.bounding_box()['height'] - (36 if width > 700 else 54)) < 1


def contrast(page, width):
    measurements=[]
    for scheme in ('light','dark'):
        theme(page,scheme)
        for state in ('rest','hover','focus'):
            if state=='hover': page.locator('#new').hover()
            if state=='focus': page.locator('#refresh').focus()
            page.wait_for_timeout(180)
            ratios=page.evaluate('''() => {
              const rgb = value => (value.match(/[\\d.]+/g)||[]).map(Number);
              const background = element => {
                for(let el=element;el;el=el.parentElement){const c=rgb(getComputedStyle(el).backgroundColor);if(c.length===3||c[3]===1)return c;}
                return [255,255,255];
              };
              const lum = c => c.slice(0,3).map(v=>v/255).map(v=>v<=.04045?v/12.92:((v+.055)/1.055)**2.4).reduce((a,v,i)=>a+v*[.2126,.7152,.0722][i],0);
              return ['.breadcrumb strong','.global-search input','.worker-group','.worker-hub-sha','.worker-group .version-upgrade','#new','#refresh','#ob'].flatMap(selector=>{
                const e=document.querySelector(selector);if(!e||!e.getClientRects().length||getComputedStyle(e).display==='none')return [];
                const fg=lum(rgb(getComputedStyle(e).color)),bg=lum(background(e));
                return [{selector,ratio:(Math.max(fg,bg)+.05)/(Math.min(fg,bg)+.05),background:getComputedStyle(e).backgroundColor}];
              });
            }''')
            assert all(item['ratio'] >= 4.5 for item in ratios), (scheme,state,ratios)
            measurements.append(dict(theme=scheme,state=state,ratios=ratios))
        page.mouse.move(0,0)
    # Metadata in each view inherits the same semantic theme tokens.
    for view in ('board','workers','detail'):
        if view=='detail':
            navigate(page,'list');page.locator('.task-row[data-id="T-10"]').press('Enter')
        else: navigate(page,view)
        for scheme in ('light','dark'):
            if view=='detail':
                page.keyboard.press('Escape');theme(page,scheme);page.locator('.task-row[data-id="T-10"]').press('Enter')
            else: theme(page,scheme)
            page.wait_for_timeout(180)
            ratios=page.evaluate("""() => {
                const rgb=v=>(v.match(/[\\d.]+/g)||[]).map(Number);
                const lum=c=>c.slice(0,3).map(v=>v/255).map(v=>v<=.04045?v/12.92:((v+.055)/1.055)**2.4).reduce((a,v,i)=>a+v*[.2126,.7152,.0722][i],0);
                return ['.card .priority','.card .engine','.card-worker','.card-flow','.review-card .engine','.version-alignment .muted','.detail-properties dt','.detail-event-list time'].flatMap(selector=>{
                    const e=document.querySelector(selector);if(!e||!e.getClientRects().length)return [];
                    let bg=[255,255,255];for(let el=e;el;el=el.parentElement){const c=rgb(getComputedStyle(el).backgroundColor);if(c.length===3||c[3]===1){bg=c;break;}}
                    const a=lum(rgb(getComputedStyle(e).color)),b=lum(bg);return [{selector,ratio:(Math.max(a,b)+.05)/(Math.min(a,b)+.05)}];
                });
            }""")
            assert all(item['ratio']>=4.5 for item in ratios),(view,scheme,ratios)
            measurements.append(dict(view=view,theme=scheme,ratios=ratios))
        if view=='detail':page.keyboard.press('Escape')
    theme(page,'light');navigate(page,'list')
    if width>700:
        navigate(page,'workers');page.locator('[data-status-filter="running"]').click()
        expect(page.locator('.task-row')).to_have_count(2)
        page.locator('#status-filter').select_option('all')
        navigate(page,'workers');page.locator('#board-search').fill('T-8')
        expect(page.locator('.task-row')).to_have_count(1)
        page.locator('#board-search').fill('')
    return measurements


def move_dialog(page, tid, target):
    page.locator(f'.card[data-id="{tid}"] .card-move').click()
    page.locator('#board-move-target').select_option(target)
    page.locator('#board-move-form [type=submit]').click()
    expect(page.locator('#dialog-title')).to_be_visible()


def check_moves(page, fixture, width):
    page.locator('#board-view').click()
    post_count=lambda: sum(body is not None for path,body,_ in fixture.requests if path.startswith('/api/ui/tasks/'))
    before=post_count()
    if width == 1440:
        page.locator('.card[data-id="T-7"]').drag_to(page.locator('[data-column-section="done"]'),target_position=dict(x=30,y=20))
        expect(page.locator('#ov')).to_have_count(0)
        assert post_count()==before
        page.locator('.card[data-id="T-9"]').drag_to(page.locator('[data-column-section="draft"]'),target_position=dict(x=20,y=20))
        expect(page.locator('#ov')).to_have_count(0)
        page.locator('.card[data-id="T-9"]').drag_to(page.locator('[data-column-section="queued"]'),target_position=dict(x=30,y=20))
        expect(page.locator('#board-move-target')).to_have_value('queued')
        assert post_count()==before
        page.locator('#board-move-form [type=submit]').click()
    else:
        move_dialog(page,'T-9','queued')
    expect(page.locator('#a-approve')).to_be_visible()
    page.locator('#a-approve').click()
    fixture.posted('/api/ui/tasks/T-9/approve',{})
    expect(page.locator('.detail-status .status')).to_have_text('排队中')
    page.keyboard.press('Escape')
    expect(page.locator('[data-column-section="queued"] .card[data-id="T-9"]')).to_have_count(1)
    page.reload()
    navigate(page,'board')
    expect(page.locator('[data-column-section="queued"] .card[data-id="T-9"]')).to_have_count(1)
    # Keyboard path reaches the same flow and lets the user abandon a move.
    button=page.locator('.card[data-id="T-8"] .card-move')
    button.focus(); button.press('Enter')
    page.keyboard.press('Escape')
    expect(page.locator('.card[data-id="T-8"]')).to_be_focused()
    before=post_count()
    move_dialog(page,'T-8','done')
    assert post_count()==before
    page.locator('#a-done').click()
    fixture.posted('/api/ui/tasks/T-8/complete',{'note':''})
    expect(page.locator('.detail-status .status')).to_have_text('已完成')
    page.keyboard.press('Escape')
    expect(page.locator('[data-column-section="done"] .card[data-id="T-8"]')).to_have_count(1)
    # Failed API calls leave the task in its actual column and support retry.
    move_dialog(page,'T-10','queued')
    expect(page.locator('#a-done')).to_have_count(0)
    fixture.fail_once=lambda request: request.url.endswith('/approve-design')
    page.locator('#a-approve-design').click()
    expect(page.locator('#notice')).to_contain_text('服务暂时不可用')
    assert fixture.task('T-10')['status']=='in_review'
    expect(page.locator('#a-approve-design')).to_be_enabled()
    page.locator('#a-approve-design').click()
    expect(page.locator('.detail-status .status')).to_have_text('排队中')
    page.keyboard.press('Escape')
    expect(page.locator('[data-column-section="queued"] .card[data-id="T-10"]')).to_have_count(1)
    move_dialog(page,'T-2','queued')
    expect(page.locator('#feedback-form')).to_be_visible()
    before=post_count()
    page.locator('#feedback-go').click()
    assert post_count()==before
    page.locator('#feedback-text').fill('补齐验证并重做')
    page.locator('#feedback-go').click()
    fixture.posted('/api/ui/tasks/T-2/rework',{'feedback':'补齐验证并重做'})
    expect(page.locator('.detail-status .status')).to_have_text('排队中')
    page.keyboard.press('Escape')
    move_dialog(page,'T-6','queued')
    expect(page.locator('#clarification-answer')).to_be_focused()
    page.locator('#clarification-answer').fill('使用测试环境')
    page.locator('#clarification-submit').click()
    fixture.posted('/api/ui/tasks/T-6/clarify',{'answer':'使用测试环境'})
    expect(page.locator('.detail-status .status')).to_have_text('排队中')
    page.keyboard.press('Escape')
    move_dialog(page,'T-5','cancelled')
    page.locator('#feedback-text').fill('取消测试')
    page.locator('#feedback-go').click()
    fixture.posted('/api/ui/tasks/T-5/cancel',{'reason':'取消测试'})
    expect(page.locator('.detail-status .status')).to_have_text('已取消')
    page.keyboard.press('Escape')
    expect(page.locator('[data-column-section="cancelled"] .card[data-id="T-5"]')).to_have_count(1)
    expect(page.locator('.card[data-id="T-4"]')).to_have_attribute('draggable','false')
    expect(page.locator('.card[data-id="T-1"] .card-move')).to_have_count(0)


def check_real_hub(output):
    from browser_event_pagination import local_hub
    from shared.models import TaskCreate
    with local_hub() as (app,url), sync_playwright() as p:
        engine,db=app.state.engine,app.state.db
        draft=engine.create_task(TaskCreate(title="拖拽批准 · 合成任务",draft=True))
        review=engine.create_task(TaskCreate(title="拖拽验收 · 合成任务"))
        assert engine.claim('drag-browser',['codex'])['id']==review['id']
        engine.submit_stage_result(review['id'],'合成任务已执行，等待验收。')
        design=engine.create_task(TaskCreate(title="拖拽设计审批 · 合成任务",workflow_type='design_first'))
        assert engine.claim('drag-browser',['codex'])['id']==design['id']
        engine.submit_stage_result(design['id'],'合成设计稿已就绪。')
        browser=p.chromium.launch();page=browser.new_page(viewport=dict(width=1440,height=960))
        errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
        page.goto(url);page.locator('#tok').fill('pagination-fixture');page.locator('#go').click()
        page.locator('#board-view').click()
        def drag(tid,target):
            page.locator(f'.card[data-id="{tid}"]').drag_to(page.locator(f'[data-column-section="{target}"]'),target_position=dict(x=25,y=20))
            expect(page.locator('#board-move-target')).to_have_value(target)
            page.locator('#board-move-form [type=submit]').click()
        drag(draft['id'],'queued')
        assert db.get_task(draft['id'])['status']=='draft'
        page.screenshot(path=str(output/'real-drag-approval-confirm.png'))
        page.locator('#a-approve').click()
        expect(page.locator('.detail-status .status')).to_have_text('排队中')
        assert db.get_task(draft['id'])['status']=='queued'
        page.keyboard.press('Escape')
        drag(review['id'],'done')
        page.locator('#a-done').click()
        expect(page.locator('.detail-status .status')).to_have_text('已完成')
        assert db.get_task(review['id'])['status']=='done'
        page.keyboard.press('Escape')
        # A design gate can never be dropped directly to Done.
        page.locator(f'.card[data-id="{design["id"]}"]').drag_to(page.locator('[data-column-section="done"]'),target_position=dict(x=25,y=20))
        expect(page.locator('#ov')).to_have_count(0)
        assert db.get_task(design['id'])['current_stage']=='design_review'
        drag(design['id'],'queued')
        expect(page.locator('#a-done')).to_have_count(0)
        page.locator('#a-approve-design').click()
        expect(page.locator('.detail-status .status')).to_have_text('排队中')
        task=db.get_task(design['id'])
        assert task['status']=='queued' and task['current_stage']=='develop'
        assert task['session_refs']['design_review']['approved_at']
        page.keyboard.press('Escape');page.reload();navigate(page,'board')
        for tid,status in [(draft['id'],'queued'),(review['id'],'done'),(design['id'],'queued')]:
            expect(page.locator(f'[data-column-section="{status}"] .card[data-id="{tid}"]')).to_have_count(1)
        page.screenshot(path=str(output/'real-drag-persisted.png'))
        assert not errors,errors
        browser.close()
        return dict(real_sqlite=True,draft_approval='persisted',review_completion='persisted',design_gate='approved then develop; direct Done blocked',reload='persisted',console_errors=errors)


def run(output,widths):
    output.mkdir(parents=True,exist_ok=True); results=[]
    with sync_playwright() as p:
        browser=p.chromium.launch()
        for width in widths:
            context=browser.new_context(viewport=dict(width=width,height=960))
            page=context.new_page(); errors=[]
            page.on('pageerror',lambda e:errors.append(str(e)))
            fixture=DashboardFixture();page.route('**/*',fixture.route)
            page.goto('http://dashboard.test/');login(page)
            check_groups(page,width)
            ratios=contrast(page,width)
            check_moves(page,fixture,width)
            assert not errors,errors
            results.append(dict(width=width,groups_multi_filter=True,native_drag=width==1440,move_confirmation_persistence_retry=True,contrast=ratios,console_errors=errors))
            print(f'PASS integration gaps {width}px',flush=True)
            context.close()
        browser.close()
    results.append(check_real_hub(output))
    (output/'checks.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--widths',type=lambda v:tuple(map(int,v.split(','))),default=(1440,1024,768,390,320))
    args=parser.parse_args();run(args.output_dir,args.widths)
