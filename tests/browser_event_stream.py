"""Real Hub SSE acceptance: independent cookies, interactions and offline replay.

uv run --with playwright python tests/browser_event_stream.py --output-dir <scratch>
All tasks and credentials are synthetic; evidence is written outside the repo.
"""
from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate
from browser_event_pagination import local_hub
from shared.models import TaskCreate


def wait_idle(page):
    page.wait_for_function("!live.refreshing && !live.refreshTimer && !live.pendingSnapshot && !live.pendingDetail")


def snapshot(page):
    return page.evaluate("({cursor:live.cursor, connected:live.connected, tasks:state.tasks.map(t=>({id:t.id,status:t.status}))})")


def checks(app, url, browser, output, width):
    engine, db = app.state.engine, app.state.db
    contexts = [browser.new_context(viewport={"width": width, "height": 960}) for _ in range(2)]
    pages = [context.new_page() for context in contexts]
    one, two = pages
    errors, messages, requests = [], [], []
    for index, page in enumerate(pages):
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("request", lambda request, i=index: requests.append({"page": i, "url": request.url}))
        page.add_init_script("""window.receivedIds = [];
          const NativeEventSource = window.EventSource;
          window.EventSource = class extends NativeEventSource {
            constructor(url, options) { super(url, options);
              this.addEventListener('message', event => window.receivedIds.push(JSON.parse(event.data).id));
            }
          };""")
        assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
        page.goto(url)
        page.wait_for_function("live.connected")
        navigate(page, "list")
    try:
        latencies = []
        for i in range(20):
            task = engine.create_task(TaskCreate(title=f"SSE latency {width} {i}", repo="agent-todo", draft=True))
            row = two.locator(f'.task-row[data-id="{task["id"]}"]')
            expect(row).to_be_visible()
            # A browser-context API request is the same authenticated transition as a UI action.
            started = time.perf_counter()
            assert one.request.post(url + f'/api/ui/tasks/{task["id"]}/approve', data={}).ok
            committed = time.perf_counter()
            expect(row).to_have_attribute("data-status", "queued", timeout=2000)
            latencies.append({"request_to_display_ms": round((time.perf_counter() - started) * 1000, 2),
                              "response_to_display_ms": round((time.perf_counter() - committed) * 1000, 2)})
        p95 = sorted(item["request_to_display_ms"] for item in latencies)[math.ceil(.95 * len(latencies)) - 1]
        assert p95 <= 2000, latencies
        messages.append({"check": "two independent contexts state transitions", "p95_ms": p95, "samples": latencies})
        two.screenshot(path=str(output / f"live-list-{width}.png"))

        # The real create form survives both incoming events and deferred repaint.
        two.locator("#new").click()
        two.locator("#c-title").fill("Unsubmitted live draft")
        two.locator("#c-desc").fill("Keep this form and focus")
        two.evaluate("window.formBefore = document.querySelector('#create-form')")
        deferred = engine.create_task(TaskCreate(title=f"Deferred modal {width}", repo="agent-todo", draft=True))
        deferred_id = db.last_event_id(deferred["id"])
        two.wait_for_function("id => live.cursor >= id", arg=deferred_id)
        two.wait_for_timeout(250)
        assert two.evaluate("window.formBefore === document.querySelector('#create-form')")
        expect(two.locator("#c-desc")).to_be_focused()
        expect(two.locator("#c-title")).to_have_value("Unsubmitted live draft")
        assert two.locator(".app-sidebar").evaluate("el=>el.inert")
        two.locator("#c-cancel").click()
        expect(two.locator(f'.task-row[data-id="{deferred["id"]}"]')).to_be_visible()

        # Search and selection survive a real live board snapshot render.
        search = two.locator("#board-search")
        search.fill("SSE latency")
        search.evaluate("el => el.setSelectionRange(2, 7)")
        searched = engine.create_task(TaskCreate(title=f"SSE latency search {width}", repo="agent-todo", draft=True))
        expect(two.locator(f'.task-row[data-id="{searched["id"]}"]')).to_be_visible()
        expect(search).to_be_focused()
        expect(search).to_have_value("SSE latency")
        assert search.evaluate("el=>[el.selectionStart,el.selectionEnd]") == [2, 7]
        search.fill("")
        # IME composition is deferred as well.
        search.dispatch_event("compositionstart")
        two.evaluate("window.searchBefore = document.querySelector('#board-search')")
        db.add_event(searched["id"], "fixture", "progress", "During composition")
        two.wait_for_function("live.pendingSnapshot")
        two.wait_for_timeout(250)
        assert two.evaluate("window.searchBefore === document.querySelector('#board-search')")
        search.dispatch_event("compositionend")
        wait_idle(two)

        # Keep a native drag alive while a different task is committed.
        navigate(two, "board")
        card = two.locator(f'.card[data-id="{deferred["id"]}"]')
        card.scroll_into_view_if_needed()
        box = card.bounding_box()
        two.mouse.move(box["x"] + 30, box["y"] + 20)
        two.mouse.down()
        two.mouse.move(box["x"] + 75, box["y"] + 45, steps=12)
        two.wait_for_function("state.boardDragging !== null")
        two.evaluate("window.dragBefore = document.querySelector('.is-dragging')")
        dragging = engine.create_task(TaskCreate(title=f"Arrived during drag {width}", repo="agent-todo", draft=True))
        two.wait_for_function("id=>live.cursor>=id", arg=db.last_event_id(dragging["id"]))
        two.wait_for_timeout(250)
        assert two.evaluate("window.dragBefore === document.querySelector('.is-dragging')")
        two.keyboard.press("Escape")
        two.mouse.up()
        two.wait_for_function("state.boardDragging === null")
        expect(two.locator(f'.card[data-id="{dragging["id"]}"]')).to_be_visible()
        navigate(two, "list")
        messages.append({"check": "create modal, search selection, IME and native drag preserve state", "passed": True})

        # Only the detail for the affected task refreshes, preserving its draft and anchor.
        blocked = engine.create_task(TaskCreate(title=f"Draft and detail {width}", repo="agent-todo", draft=True))
        engine.approve_proposal(blocked["id"], {})
        # The seed is the only queued task with this unique capability.
        with db.transaction():
            db.update_task(blocked["id"], required_capabilities=[f"detail-{width}"])
        assert engine.claim(f"browser-{width}", ["codex", f"detail-{width}"])
        # Earlier queued tasks take priority: claim this seed explicitly by draining them.
        while db.get_task(blocked["id"])["status"] != "running":
            assert engine.claim(f"browser-{width}", ["codex", f"detail-{width}"])
        engine.request_clarification(blocked["id"], "Fixture question")
        two.wait_for_function("id=>state.tasks.some(t=>t.id===id && t.status==='blocked')", arg=blocked["id"])
        two.locator(f'.task-row[data-id="{blocked["id"]}"]').click()
        two.locator("#detail-tab-related").click()
        answer = two.locator("#clarification-answer")
        answer.fill("Unsubmitted answer remains")
        answer.evaluate("el=>el.setSelectionRange(4, 9)")
        expect(two.locator(".drawer")).to_have_attribute("aria-modal", "false")
        assert not two.locator(".app-sidebar").evaluate("el=>el.inert")
        wait_idle(two)
        two.evaluate("window.detailBefore = document.querySelector('#clarification-answer')")
        unrelated = db.add_event(searched["id"], "fixture", "progress", "unrelated detail")
        two.wait_for_function("id=>live.cursor>=id", arg=unrelated)
        wait_idle(two)
        assert two.evaluate("window.detailBefore === document.querySelector('#clarification-answer')")
        own_id = db.add_event(blocked["id"], "fixture", "progress", "Current detail update")
        two.wait_for_function("id=>live.cursor>=id && !live.refreshing && !live.refreshTimer && !live.pendingDetail", arg=own_id)
        expect(answer).to_have_value("Unsubmitted answer remains")
        expect(answer).to_be_focused()
        assert answer.evaluate("el=>[el.selectionStart,el.selectionEnd]") == [4, 9]
        expect(two.locator(f'#detail-event-list [data-event-key="{own_id}"]')).to_contain_text("Current detail update")
        two.screenshot(path=str(output / f"live-detail-draft-{width}.png"))
        navigate(two, "workers")
        expect(two.locator(".drawer")).to_have_count(0)
        navigate(two, "list")
        messages.append({"check": "detail only refreshes for current task; draft, selection and sidebar preserved", "passed": True})

        # Actual browser offline state: REST catch-up must deliver every public ID.
        wait_idle(two)
        cursor = two.evaluate("live.cursor")
        contexts[1].set_offline(True)
        # CDP may leave a previously open response alive. Close it through its error
        # path while the browser is offline, so retry requests fail on the network.
        two.evaluate("live.source?.onerror()")
        expected = []
        for i in range(20):
            db.add_event("_system", "system", "artifact_cleanup", "hidden")
            expected.append(db.add_event(searched["id"], "fixture", "progress", f"offline {i}"))
        final = one.request.post(url + f'/api/ui/tasks/{searched["id"]}/cancel', data={"reason": "offline final state"})
        assert final.ok
        expected.append(db.last_event_id(searched["id"]))
        # Record both SSE and REST replay handling, without changing the implementation.
        two.evaluate("""() => { window.handledIds = [];
          const originalReceive = receiveLiveEvent;
          receiveLiveEvent = event => { window.handledIds.push(event.id); return originalReceive(event); }; }""")
        assert two.evaluate("live.cursor") == cursor
        contexts[1].set_offline(False)
        two.wait_for_function("id=>live.connected && live.cursor>=id", arg=expected[-1], timeout=15000)
        expect(two.locator(f'.task-row[data-id="{searched["id"]}"]')).to_have_attribute("data-status", "cancelled")
        handled = two.evaluate("window.handledIds")
        assert [event_id for event_id in handled if event_id in expected] == expected, (handled, expected)
        wait_idle(two)
        duplicates = two.evaluate("""id=>{ const previous=live.cursor; receiveLiveEvent({id,task_id:'T-1'});
          return {cursor:live.cursor,previous,pending:live.pendingSnapshot,timer:live.refreshTimer}; }""", expected[-1])
        assert duplicates["cursor"] == duplicates["previous"] and not duplicates["pending"] and not duplicates["timer"]
        messages.append({"check": "offline 20 events plus final transition, full ordered replay over system ID gaps and duplicate idempotency",
                         "cursor_before": cursor, "expected_ids": expected, "handled_ids": handled})
        two.screenshot(path=str(output / f"offline-recovered-{width}.png"))

        # Disable EventSource to prove polling alone refreshes the board. Use
        # wall time here so async network completions cannot strand a debounce
        # behind a paused Playwright clock.
        wait_idle(two)
        two.evaluate("window.savedEventSource=window.EventSource; window.EventSource=null; stopLive()")
        polled = engine.create_task(TaskCreate(title=f"Polling fallback {width}", repo="agent-todo", draft=True))
        expect(two.locator(f'.task-row[data-id="{polled["id"]}"]')).to_be_visible(timeout=18000)
        assert not two.evaluate("live.connected || live.source")
        two.evaluate("window.EventSource=window.savedEventSource; startLive()")
        two.wait_for_function("live.connected")
        wait_idle(two)
        # Worker heartbeat changes do not create task_events.
        two.clock.install()
        head = db.event_head()
        # The current space only includes workers related to its tasks.
        worker_id = f"browser-{width}"
        db.heartbeat(worker_id, "worker", ["codex"], 2, [], {}, 120)
        assert db.event_head() == head
        two.clock.run_for(31000)
        two.wait_for_function("id=>state.workers.some(w=>w.id===id && w.max_concurrency===2)", arg=worker_id)
        # Hidden documents stop streaming; restoring visibility replays pending rows.
        two.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:true}); document.dispatchEvent(new Event('visibilitychange'))")
        assert not two.evaluate("live.source || live.retryTimer")
        hidden = db.add_event(searched["id"], "fixture", "progress", "while hidden")
        two.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:false}); document.dispatchEvent(new Event('visibilitychange'))")
        two.clock.run_for(1600)
        two.wait_for_function("id=>live.connected && live.cursor>=id", arg=hidden)
        messages.append({"check": "15s polling fallback, 30s worker reconciliation and hidden-page replay", "passed": True})
        two.clock.resume()
        # A tab hidden during its very first overview request must still finish
        # authenticating and subscribe when shown again.
        # A fresh context avoids inheriting the fake clock used to test polling.
        initial_context = browser.new_context(viewport={"width": width, "height": 960})
        initial = initial_context.new_page()
        assert initial.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
        initial_errors, pending = [], []
        initial.on("pageerror", lambda error: initial_errors.append(str(error)))
        initial.route("**/api/ui/overview**", lambda route: pending.append(route))
        initial.goto(url)
        for _ in range(100):
            if pending:
                break
            initial.wait_for_timeout(10)
        assert len(pending) == 1, [route.request.url for route in pending]
        initial.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:true}); document.dispatchEvent(new Event('visibilitychange'))")
        pending.pop().fulfill(json=one.request.get(url + "/api/ui/overview").json())
        initial.wait_for_function("state.authenticated")
        assert not initial.evaluate("live.source")
        initial.unroute("**/api/ui/overview**")
        initial.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:false}); document.dispatchEvent(new Event('visibilitychange'))")
        initial.wait_for_function("live.connected")
        expect(initial.locator(".workspace")).to_be_visible()
        assert not initial_errors, initial_errors
        initial_context.close()
        messages.append({"check": "initial overview finishing while hidden recovers on visibility", "passed": True})
        two.evaluate("stopLive(); live.retryDelay=1000")
        contexts[1].clear_cookies()
        two.evaluate("queueLiveReconnect()")
        expect(two.locator("#login-form")).to_be_visible(timeout=10000)
        assert not two.evaluate("live.source || live.retryTimer")
        assert not errors, errors
        assert all("token=" not in item["url"] and "pagination-fixture" not in item["url"] for item in requests)
        return {"width": width, "checks": messages, "js_errors": errors, "requests": requests,
                "final_snapshot": snapshot(one)}
    finally:
        for context in contexts:
            context.close()


def run(output, widths):
    output.mkdir(parents=True, exist_ok=True)
    with local_hub() as (app, url), sync_playwright() as p:
        browser = p.chromium.launch()
        results = {"browser": browser.version, "local_hub": True, "checks": []}
        try:
            for width in widths:
                results["checks"].append(checks(app, url, browser, output, width))
                print(f"PASS SSE two-context and offline replay {width}px", flush=True)
        finally:
            browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--widths", type=lambda s: tuple(map(int, s.split(","))), default=(1440, 390))
    args = parser.parse_args()
    run(args.output_dir, args.widths)
