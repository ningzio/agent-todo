"""F06–F15: isolated real Hub/browser checks; evidence belongs in --output-dir.

uv run --with playwright python tests/browser_settings_findings.py --output-dir <scratch>
"""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode, urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dot_oauth import CHALLENGE, CLIENT, local_hub as oauth_hub
from browser_event_pagination import local_hub
from shared.models import TaskCreate, WorkerHeartbeatRequest

ROOT = Path(__file__).resolve().parents[1]

COLORS = """el => {
  function luminance(color) {
    return color.match(/[\\d.]+/g).slice(0,3).map(Number).map(v => {
      v /= 255; return v <= .04045 ? v / 12.92 : ((v+.055)/1.055)**2.4;
    }).reduce((n,v,i) => n + v*[.2126,.7152,.0722][i],0);
  }
  const s=getComputedStyle(el), outer=getComputedStyle(el.parentElement);
  const bg=s.backgroundColor==='rgba(0, 0, 0, 0)' ? getComputedStyle(document.body).backgroundColor : s.backgroundColor;
  const backgrounds=[bg];
  let parent=el.parentElement;
  while (parent) {
    const color=getComputedStyle(parent).backgroundColor;
    if (color!=='rgba(0, 0, 0, 0)') { backgrounds.push(color); break; }
    parent=parent.parentElement;
  }
  const border=luminance(s.borderTopColor);
  return {border:s.borderTopColor, backgrounds,
    ratios:backgrounds.map(color => {const bg=luminance(color);return (Math.max(bg,border)+.05)/(Math.min(bg,border)+.05);}),
    outline:s.outlineColor, gap:s.gap};
}"""
GEOMETRY = """el => {
  const r=el.getBoundingClientRect(), s=getComputedStyle(el);
  return {x:r.x,y:r.y,width:r.width,height:r.height,right:r.right,bottom:r.bottom,
    display:s.display, gap:s.gap, padding:s.padding,
    edgeHits:[r.top+1,r.bottom-1].map(y=>el.contains(document.elementFromPoint(r.x+r.width/2,y)))};
}"""


def settle(page):
    page.evaluate('''() => Promise.all(document.getAnimations().filter(a =>
      a.effect?.getTiming().iterations !== Infinity).map(a => a.finished.catch(() => {})))''')


def shot(page, output, name):
    page.evaluate('document.fonts.ready')
    settle(page)
    page.mouse.move(0, 0)
    # Chromium full-page capture can resize fixed sidebars during capture.
    # Keep dashboard evidence at the actual tested CSS viewport.
    page.screenshot(path=str(output / f'{name}.png'), full_page=not page.locator('.agent-shell').count())


def boundary(page, selector):
    el = page.locator(selector)
    el.scroll_into_view_if_needed()
    values = {}
    page.mouse.move(0, 0)
    settle(page)
    values['normal'] = el.evaluate(COLORS)
    el.hover()
    settle(page)
    values['hover'] = el.evaluate(COLORS)
    # Real keyboard entry into the field, rather than scripting focus state.
    el.click()
    settle(page)
    values['focus'] = el.evaluate(COLORS)
    assert all(min(v['ratios']) >= 3 for v in values.values()), (selector, values)
    return values


def errors(page, token_selector, button_selector, correct_token, output, name):
    token, button, error = page.locator(token_selector), page.locator(button_selector), page.locator('#login-error')
    token.fill('wrong-synthetic-token')
    button.click()
    expect(error).to_have_text('管理令牌无效，请重新输入。')
    expect(token).to_have_attribute('aria-invalid', 'true')
    shot(page, output, name + '-401')
    token.fill(correct_token)
    expect(error).to_be_hidden()
    expect(token).not_to_have_attribute('aria-invalid', 'true')
    for kind in ('503', 'network'):
        def fail(route):
            if kind == '503':
                route.fulfill(status=503, content_type='application/json', body='{}')
            else:
                route.abort('connectionfailed')
        page.route('**/api/auth/login', fail)
        button.click()
        expect(error).to_have_text('登录服务暂时不可用，请稍后重试。' if kind == '503' else '网络连接失败，请检查连接后重试。')
        expect(token).not_to_have_attribute('aria-invalid', 'true')
        shot(page, output, name + '-' + kind)
        page.unroute('**/api/auth/login', fail)
        token.press('End')
        token.press('Space')
        expect(error).to_be_hidden()
        token.fill(correct_token)
    pending=[]
    page.route('**/api/auth/login',lambda route:pending.append(route))
    token.fill('stale-synthetic-token')
    button.click()
    page.wait_for_timeout(50)
    assert pending
    token.fill(correct_token)
    pending[0].fulfill(status=401,content_type='application/json',body='{}')
    expect(button).to_be_enabled()
    expect(error).to_be_hidden()
    expect(token).not_to_have_attribute('aria-invalid','true')
    page.unroute('**/api/auth/login')
    return {'401_invalid': True, 'edit_clears': True, '503_service_error': True, 'network_error': True, 'stale_401_ignored':True}


def nav_checks(page, app, task_id, output, name):
    page.locator('#nav-toggle').press('Enter')
    expect(page.locator('#nav-close')).to_be_focused()
    expect(page.locator('.navigation-region')).to_have_attribute('role', 'dialog')
    expect(page.locator('.navigation-region')).to_have_attribute('aria-modal', 'true')
    assert page.locator('.app-main').evaluate('e=>e.inert')
    # Reverse from first to last, forward back to first. Every intermediate Tab
    # remains in the dialog; space listbox's portal participates in the same scope.
    page.keyboard.press('Shift+Tab')
    expect(page.locator('#rail-ob')).to_be_focused()
    page.keyboard.press('Tab')
    expect(page.locator('#nav-close')).to_be_focused()
    sequence = []
    for _ in range(14):
        page.keyboard.press('Tab')
        assert page.evaluate("document.querySelector('.navigation-region').contains(document.activeElement)")
        sequence.append(page.evaluate('document.activeElement.id || document.activeElement.className'))
    targets = {}
    for selector in ('#workers-open', '.sidebar-worker'):
        el = page.locator(selector).first
        el.scroll_into_view_if_needed()
        targets[selector] = el.evaluate(GEOMETRY)
        assert targets[selector]['width'] >= 44 and targets[selector]['height'] >= 44
        assert all(targets[selector]['edgeHits'])
    page.locator('#space-switcher').press('Enter')
    expect(page.locator('#space-menu')).to_be_visible()
    expect(page.locator('#space-menu [aria-selected="true"]')).to_be_focused()
    page.keyboard.press('ArrowDown')
    cursor = app.state.db.add_event(task_id, 'fixture', 'progress', '合成焦点隔离回归')
    page.wait_for_function('cursor => live.cursor >= cursor && !live.refreshing && !live.pendingSnapshot', arg=cursor)
    expect(page.locator('#space-option-mandou')).to_be_focused()
    assert page.locator('.app-main').evaluate('e=>e.inert')
    shot(page, output, name + '-nav')
    page.keyboard.press('Escape')
    expect(page.locator('#space-switcher')).to_be_focused()
    expect(page.locator('#nav-toggle')).to_have_attribute('aria-expanded', 'true')
    page.keyboard.press('Escape')
    expect(page.locator('#nav-toggle')).to_be_focused()
    assert not page.locator('.app-main').evaluate('e=>e.inert')
    page.locator('#nav-toggle').click()
    page.locator('#nav-close').click()
    expect(page.locator('#nav-toggle')).to_be_focused()
    page.locator('#nav-toggle').click()
    page.set_viewport_size({'width':701,'height':900})
    expect(page.locator('#nav-scrim')).to_be_hidden()
    expect(page.locator('.navigation-region')).not_to_have_attribute('aria-modal', 'true')
    assert not page.locator('.app-main').evaluate('e=>e.inert')
    expect(page.locator('#space-switcher')).to_be_focused()
    page.set_viewport_size({'width':390,'height':844})
    expect(page.locator('#nav-toggle')).to_be_focused()
    expect(page.locator('#nav-scrim')).to_be_hidden()
    assert not page.locator('.app-main').evaluate('e=>e.inert')
    page.locator('#nav-toggle').click()
    page.locator('#nav-scrim').click(position={'x':380,'y':400})
    expect(page.locator('#nav-toggle')).to_be_focused()
    return {'tabSequence':sequence,'targets':targets,'sse_portal_focus':True,'breakpoint_cleanup':True,'return_focus':True}


def dashboard(browser, output, baseline):
    results = []
    with local_hub() as (app, base):
        engine = app.state.engine
        for i in range(4):
            engine.create_task(TaskCreate(title='合成普通任务 ' + '较长的中文任务标题' * (i+1), repo='agent-todo'))
        urgent = engine.create_task(TaskCreate(title='合成紧急 P0：窄屏保留任务号与标题', repo='agent-todo', priority='P0'))
        engine.heartbeat(WorkerHeartbeatRequest(worker_id='settings-worker', name='合成执行节点', capabilities=['codex']))
        assert engine.claim('settings-worker', ['codex'])['id']==urgent['id']
        for width in (390,701,768,900,1440):
            for scheme in ('light','dark'):
                urgent = engine.create_task(TaskCreate(title='合成紧急 P0：窄屏保留任务号与标题', repo='agent-todo', priority='P0'))
                with browser.new_context(viewport={'width':width,'height':844 if width==390 else 900},
                        color_scheme=scheme, is_mobile=width==390, has_touch=width==390) as context:
                    context.add_init_script("localStorage.setItem('agenthub-theme'," + json.dumps(scheme) + ");")
                    page=context.new_page()
                    page.set_default_timeout(10000)
                    page_errors=[]
                    page.on('pageerror', lambda e:page_errors.append(str(e)))
                    if baseline:
                        def old_asset(route):
                            asset=urlparse(route.request.url).path.removeprefix('/static/')
                            body=subprocess.check_output(['git','show',f'{baseline}:server/web/{asset}'],cwd=ROOT)
                            route.fulfill(body=body,content_type='text/css' if asset.endswith('.css') else 'text/javascript')
                        page.route('**/static/dashboard.*',old_asset)
                    page.goto(base)
                    expect(page.locator('#tok')).to_be_visible()
                    name=f'dashboard-{width}-{scheme}'
                    result={'width':width,'theme':scheme,'baseline':baseline}
                    if not baseline and width in (390,1440):
                        result['login_boundary']=boundary(page,'#tok')
                        result['login_errors']=errors(page,'#tok','#go','pagination-fixture',output,name+'-login')
                    else:
                        page.locator('#tok').fill('pagination-fixture')
                    page.locator('#go').click()
                    expect(page.locator('#overview-title')).to_be_visible()
                    expect(page.locator('html')).to_have_attribute('data-theme',scheme)
                    settle(page)
                    result['layout']=page.evaluate("""() => ({viewport:innerWidth,scrollWidth:document.documentElement.scrollWidth,
                      tableWidth:document.querySelector('.overview-table').getBoundingClientRect().width,
                      wrapWidth:document.querySelector('.overview-table-wrap').clientWidth,
                      scrollWidthTable:document.querySelector('.overview-table-wrap').scrollWidth,
                      headers:[...document.querySelectorAll('.overview-table th')].map(e=>({text:e.textContent,display:getComputedStyle(e).display,height:e.getBoundingClientRect().height})),
                      toolbar:[...document.querySelectorAll('.app-topbar button')].filter(e=>e.getClientRects().length).map(e=>({id:e.id,right:e.getBoundingClientRect().right,height:e.getBoundingClientRect().height,width:e.getBoundingClientRect().width}))})""")
                    shot(page,output,name+'-overview')
                    if baseline:
                        results.append(result)
                        continue
                    layout=result['layout']
                    if width>700:
                        result['workers_shortcut']=page.locator('#workers-open').evaluate(GEOMETRY)
                        assert result['workers_shortcut']['width']>=44 and result['workers_shortcut']['height']>=44
                    assert layout['scrollWidth']<=width, layout
                    assert layout['scrollWidthTable']<=layout['wrapWidth'], layout
                    visible=[h['text'] for h in layout['headers'] if h['display']!='none']
                    assert visible==(['任务','状态','优先级','阶段','执行节点','更新'] if width==1440 else ['任务','状态','更新']),visible
                    assert all(h['height']<=32 for h in layout['headers'])
                    assert all(b['right']<=width and b['height']>=32 and b['width']>=32 for b in layout['toolbar'])
                    row=page.locator(f'.overview-task-row[data-id="{urgent["id"]}"]')
                    if width!=1440:
                        expect(row.locator('.overview-urgent')).to_be_visible()
                    row.click()
                    expect(page.locator('#dialog-title')).to_contain_text('合成紧急')
                    # Full metadata remains available through the normal detail path.
                    expect(page.locator('.drawer')).to_contain_text('紧急')
                    page.locator('#dialog-close').click()
                    if width in (701,768,900):
                        page.locator('#sidebar-resizer').press('End')
                        settle(page)
                        assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
                        result['max_sidebar']={'width':page.locator('.app-sidebar').bounding_box()['width'], 'document_width':page.evaluate('document.documentElement.scrollWidth')}
                        page.locator('#workers-open').click()
                        expect(page.locator('.workers-page')).to_be_visible()
                        assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
                        result['max_sidebar']['workers_document_width']=page.evaluate('document.documentElement.scrollWidth')
                        shot(page,output,name+'-workers-max-sidebar')
                        page.locator('.primary-nav [data-view="overview"]').click()
                        for _ in range(8): page.locator('#sidebar-resizer').press('ArrowLeft')
                        settle(page)
                    if width==390:
                        result['navigation']=nav_checks(page,app,urgent['id'],output,name)
                    if page.locator('#menu').is_visible():
                        page.locator('#menu').click()
                        expect(page.locator('#theme-toggle .theme-label')).to_have_text('切换浅色主题' if scheme=='dark' else '切换深色主题')
                        shot(page,output,name+'-menu')
                        # A neutral outside target closes the menu before any other action.
                        page.locator('.overview-distribution h2').click()
                        expect(page.locator('#menu')).to_have_attribute('aria-expanded','false')
                        page.locator('#menu').click()
                        # A single real pointer gesture outside also opens the form.
                        page.locator('#new').click()
                        expect(page.locator('#create-form')).to_be_visible()
                        expect(page.locator('#menu')).to_have_attribute('aria-expanded','false')
                        page.locator('#dialog-close').click()
                        page.locator('#menu').click()
                        page.keyboard.press('Escape')
                        expect(page.locator('#menu')).to_be_focused()
                        result['menu']={'outside_action_preserved':True,'escape_focus':True,'visible_theme_label':True}
                    result['search_boundary']=boundary(page,'.global-search')
                    if width in (390,701,1440):
                        page.locator('#new').click()
                        expect(page.locator('#c-repo')).to_have_text('agent-todo')
                        expect(page.locator('input#c-repo')).to_have_count(0)
                        fields={selector:boundary(page,selector) for selector in ('#c-title','#c-desc','#c-wf')}
                        result['create_boundaries']=fields
                        assert page.locator('#create-form .field').evaluate_all("els=>els.every(e=>getComputedStyle(e).gap==='6px')")
                        result['form']={'field_gap':page.locator('#c-title').locator('..').evaluate('e=>getComputedStyle(e).gap'),
                            'group_gap':page.locator('#create-form').evaluate('e=>getComputedStyle(e).gap'),
                            'padding':page.locator('.drawer-body').evaluate('e=>getComputedStyle(e).padding')}
                        page.locator('#c-title').fill(f'合成新建 scope 验证 {width} {scheme}')
                        shot(page,output,name+'-create')
                        with page.expect_request(lambda r:'/api/ui/tasks?' in r.url and r.method=='POST') as created:
                            page.locator('#c-go').click()
                        assert created.value.post_data_json['repo']=='agent-todo'
                        assert 'space_id=agenthub' in created.value.url
                        expect(page.locator('#ov')).to_have_count(0)
                        # Select Inbox through the real listbox; its repo remains editable.
                        if width==390: page.locator('#nav-toggle').click()
                        page.locator('#space-switcher').click()
                        page.locator('[data-space="inbox"]').click()
                        expect(page.locator('#space-switcher')).to_contain_text('未归类')
                        page.locator('#new').click()
                        page.locator('input#c-repo').fill('synthetic-unmapped-repo')
                        page.locator('#c-title').fill('合成未归类 scope 验证')
                        with page.expect_request(lambda r:'/api/ui/tasks?' in r.url and r.method=='POST') as created:
                            page.locator('#c-go').click()
                        assert created.value.post_data_json['repo']=='synthetic-unmapped-repo'
                        assert 'space_id=inbox' in created.value.url
                        expect(page.locator('#ov')).to_have_count(0)
                        result['form']['both_scope_requests']=True
                    assert not page_errors,page_errors
                    result['pageerrors']=page_errors
                    results.append(result)
    return results


FIRST_FRAME = """() => {
  window.themeFrames=[];
  function frame(t) {
    const s=getComputedStyle(document.documentElement), b=document.body;
    window.themeFrames.push({time:t,theme:document.documentElement.dataset.theme,
      scheme:s.colorScheme,html:s.backgroundColor,body:b?getComputedStyle(b).backgroundColor:null,
      painted:!!(b && b.getBoundingClientRect().height && document.styleSheets.length)});
    if (window.themeFrames.length<12) requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);
}"""


def oauth(browser,output):
    results=[]
    with oauth_hub() as (base,redirect):
        # Both stored overrides, both system-only preferences, invalid and blocked storage.
        preferences=[('light','dark'),('dark','light'),(None,'light'),(None,'dark'),('invalid','dark'),('blocked','dark')]
        for width in (390,701,1440):
            for saved,system in preferences:
                expected=saved if saved in ('light','dark') else system
                with browser.new_context(viewport={'width':width,'height':900},color_scheme=system,
                        is_mobile=width==390,has_touch=width==390) as context:
                    if saved=='blocked':
                        context.add_init_script("Object.defineProperty(window,'localStorage',{get(){throw new Error('synthetic storage blocked')}});")
                    elif saved is not None:
                        context.add_init_script("localStorage.setItem('agenthub-theme',"+json.dumps(saved)+");")
                    context.add_init_script("("+FIRST_FRAME+")()")
                    page=context.new_page()
                    page_errors=[];csp=[]
                    page.on('pageerror',lambda e:page_errors.append(str(e)))
                    page.on('console',lambda msg:csp.append(msg.text) if msg.type=='error' and 'Content Security Policy' in msg.text else None)
                    # Hold CSS to emulate a slow network. The nonce initializer must
                    # run before the stylesheet is released and before first paint.
                    page.route('**/static/dashboard.css',lambda route:(time.sleep(.12),route.continue_()))
                    auth_url=base+'/oauth/authorize?'+urlencode({'client_id':CLIENT,'redirect_uri':redirect,
                        'response_type':'code','code_challenge':CHALLENGE,'code_challenge_method':'S256',
                        'state':'settings-fixture','resource':base+'/mcp/dot','scope':'dot.read dot.create_task'})
                    response=page.goto(auth_url)
                    expect(page.locator('#token')).to_be_visible()
                    headers=response.headers
                    assert headers['cache-control']=='no-store'
                    assert 'nonce-' in headers['content-security-policy'] and "'unsafe-inline'" not in headers['content-security-policy']
                    name=f'oauth-{width}-saved-{saved}-system-{system}'

                    for _ in range(20):
                        if len(page.evaluate('() => window.themeFrames'))>=4: break
                        page.wait_for_timeout(20)
                    login_frames=page.evaluate('window.themeFrames')
                    assert any(f['painted'] for f in login_frames),login_frames
                    assert all(f['theme']==expected and f['scheme']==expected and (expected!='dark' or f['html']=='rgb(21, 23, 28)') for f in login_frames if f['painted']),login_frames
                    assert page.locator('html').get_attribute('data-theme')==expected
                    result={'width':width,'saved':saved,'system':system,'expected':expected,'login_frames':login_frames,
                        'no_store':True,'nonce_csp':True}
                    # Collect screenshots of four primary preference cases per width.
                    if saved in ('light','dark') or saved is None:
                        shot(page,output,name+'-login')
                    if saved in ('light','dark'):
                        result['boundary']=boundary(page,'#token')
                        result['errors']=errors(page,'#token','button[type="submit"]','synthetic-browser-admin',output,name)
                    else:
                        page.locator('#token').fill('synthetic-browser-admin')
                    page.locator('button[type="submit"]').click()
                    expect(page.get_by_role('heading',name='允许 Dot 访问？')).to_be_visible()

                    for _ in range(20):
                        if len(page.evaluate('() => window.themeFrames'))>=4: break
                        page.wait_for_timeout(20)
                    consent_frames=page.evaluate('window.themeFrames')
                    assert any(f['painted'] for f in consent_frames),consent_frames
                    assert all(f['theme']==expected and f['scheme']==expected and (expected!='dark' or f['html']=='rgb(21, 23, 28)') for f in consent_frames if f['painted']),consent_frames
                    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
                    for value in (CLIENT,'dot.read dot.create_task',redirect,'发布任务'):
                        expect(page.locator('.oauth-details')).to_contain_text(value)
                    result['consent_frames']=consent_frames
                    result['authorization_boundaries_visible']=True
                    if saved in ('light','dark') or saved is None:
                        shot(page,output,name+'-consent')
                    page.locator('button[value="deny"]').click()
                    page.wait_for_url('**/callback?**')
                    assert 'access_denied' in page.url
                    assert not page_errors and not csp,(page_errors,csp)
                    result['pageerrors']=page_errors;result['csp_errors']=csp
                    results.append(result)
    return results


def main(output,baseline,section):
    output.mkdir(parents=True,exist_ok=True)
    with sync_playwright() as p:
        browser=p.chromium.launch()
        results={'browser':browser.version,'baseline':baseline,'dashboard':dashboard(browser,output,baseline) if section!='oauth' else []}
        (output/'checks.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
        if not baseline and section!='dashboard':
            results['oauth']=oauth(browser,output)
        browser.close()
    (output/'checks.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'browser':results['browser'],'dashboard_cells':len(results['dashboard']),'oauth_cells':len(results.get('oauth',[]))}))


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--baseline')
    parser.add_argument('--section', choices=('all','dashboard','oauth'), default='all')
    args=parser.parse_args()
    main(args.output_dir,args.baseline,args.section)
