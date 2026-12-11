"""Worker management in a real isolated Hub, with synthetic data only.

Run with Playwright available:
uv run --with playwright python tests/browser_worker_management.py --output-dir <scratch>
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate, theme
from browser_event_pagination import local_hub
from server.cleanup import SYSTEM_EVENTS
from server.db import iso, now_dt
from shared.models import TaskCreate, WorkerHeartbeatRequest


def checks(browser, output, width, scheme):
    with local_hub() as (app, url), browser.new_context(viewport={"width": width, "height": 960}) as context:
        engine, db = app.state.engine, app.state.db
        associations = []
        for worker_id in ("expired-worker", "recent-worker", "busy-worker"):
            engine.heartbeat(WorkerHeartbeatRequest(worker_id=worker_id, capabilities=["codex"]))
            # Space-scoped snapshots discover workers through task history.
            # Finish a real attempt so each node belongs to AgentHub but is idle.
            task = engine.create_task(TaskCreate(
                title=f"Synthetic historical work on {worker_id}", repo="agent-todo"))
            assert engine.claim(worker_id, ["codex"])["id"] == task["id"]
            completed = engine.submit_stage_result(task["id"], "Synthetic fixture completion")
            assert completed["locked_by_worker_id"] is None
            associations.append({"worker_id": worker_id, "task_id": task["id"],
                                 "repo": task["repo"], "status": completed["status"]})
        with db.transaction() as conn:
            for worker_id, age in (("expired-worker", 180), ("recent-worker", 75)):
                conn.execute("UPDATE workers SET last_heartbeat_at=? WHERE id=?",
                             (iso(now_dt() - timedelta(seconds=age)), worker_id))
        page = context.new_page()
        errors, console_errors, responses = [], [], []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("console", lambda message: console_errors.append(message.text) if message.type == "error" else None)
        page.on("response", lambda response: responses.append({"url": response.url, "status": response.status})
                if response.request.method == "DELETE" else None)
        page.goto(url)
        page.locator("#tok").fill("pagination-fixture")
        page.locator("#go").click()
        expect(page.locator(".agent-shell")).to_be_visible()
        theme(page, scheme)
        navigate(page, "workers")
        rows = page.locator(".worker-row")
        expect(rows).to_have_count(3)
        expect(page.locator('.worker-row[data-worker-id="expired-worker"] .worker-state')).to_have_text("离线")
        expect(page.locator('.worker-row[data-worker-id="recent-worker"] .worker-state')).to_have_text("在线")
        page.locator('.worker-row[data-worker-id="expired-worker"]').click()
        action = page.locator("#worker-deregister")
        action.scroll_into_view_if_needed()
        expect(action).to_be_visible()
        prefix = f"{width}-{scheme}"
        page.screenshot(path=str(output / f"workers-offline-{prefix}.png"), full_page=True)

        # Cancel is focused by default and both Escape and cancel preserve the row.
        action.click()
        dialog = page.get_by_role("dialog", name="注销 Worker")
        expect(dialog).to_contain_text("注销仅用于已下线的 worker")
        expect(dialog).to_contain_text("下一次心跳时重新出现")
        expect(page.locator("#worker-deregister-cancel")).to_be_focused()
        page.keyboard.press("Escape")
        expect(dialog).to_have_count(0)
        expect(action).to_be_focused()
        action.click()
        page.locator("#worker-deregister-cancel").click()
        expect(dialog).to_have_count(0)
        expect(action).to_be_focused()
        expect(rows).to_have_count(3)
        assert responses == [], responses
        action.click()
        expect(page.locator(".workspace")).to_have_js_property("inert", True)
        page.screenshot(path=str(output / f"workers-confirm-{prefix}.png"), full_page=True)

        # Hold the real request at the browser boundary to inspect pending feedback.
        held = []
        delete_url = re.compile(r"/api/ui/workers/expired-worker(?:\?.*)?$")
        page.route(delete_url, lambda route: held.append(route))
        with page.expect_request(delete_url):
            page.locator("#worker-deregister-go").click()
        expect(page.locator("#worker-deregister-go")).to_be_disabled()
        expect(page.locator("#worker-deregister-go")).to_have_text("正在注销…")
        assert len(held) == 1
        assert held[0].request.method == "DELETE"
        assert parse_qs(urlparse(held[0].request.url).query) == {"space_id": ["agenthub"]}
        page.screenshot(path=str(output / f"workers-pending-{prefix}.png"), full_page=True)
        held[0].continue_()
        page.unroute(delete_url)
        expect(page.locator('.worker-row[data-worker-id="expired-worker"]')).to_have_count(0)
        expect(rows).to_have_count(2)
        expect(page.locator("#notice")).to_have_text("Worker 已注销。")
        expect(dialog).to_have_count(0)
        page.screenshot(path=str(output / f"workers-removed-{prefix}.png"), full_page=True)
        events = db.list_events(SYSTEM_EVENTS)
        assert len(events) == 1 and events[0]["event_type"] == "worker_deregistered"
        assert events[0]["actor"] == "admin"
        assert events[0]["payload"]["worker_id"] == "expired-worker"
        expect(page.locator("#notice")).to_be_hidden(timeout=8000)

        # A task claimed after confirmation opens proves the server guard wins
        # over an idle snapshot and a stale/zero heartbeat running_count.
        page.locator('.worker-row[data-worker-id="busy-worker"]').click()
        page.locator("#worker-deregister").click()
        task = engine.create_task(TaskCreate(
            title="Synthetic task claimed during confirmation", repo="agent-todo"))
        assert engine.claim("busy-worker", ["codex"])["id"] == task["id"]
        engine.heartbeat(WorkerHeartbeatRequest(worker_id="busy-worker", capabilities=["codex"]))
        assert next(w for w in db.list_workers() if w["id"] == "busy-worker")["running_count"] == 0
        page.locator("#worker-deregister-go").click()
        expect(page.locator("#worker-deregister-error")).to_have_text(
            "该 Worker 仍有运行中的任务，无法注销。请等待任务结束后重试。")
        expect(page.locator("#worker-deregister-go")).to_be_enabled()
        page.screenshot(path=str(output / f"workers-conflict-{prefix}.png"), full_page=True)
        assert db.get_task(task["id"])["status"] == "running"
        assert db.get_task(task["id"])["locked_by_worker_id"] == "busy-worker"
        assert len(db.list_events(SYSTEM_EVENTS)) == 1
        page.locator("#worker-deregister-cancel").click()
        expect(rows).to_have_count(2)

        # Normal heartbeat upsert reintroduces the removed worker on refresh.
        engine.heartbeat(WorkerHeartbeatRequest(worker_id="expired-worker", capabilities=["codex"]))
        page.locator("#worker-refresh").click()
        expect(rows).to_have_count(3)
        expect(page.locator('.worker-row[data-worker-id="expired-worker"] .worker-state')).to_have_text("在线")
        page.screenshot(path=str(output / f"workers-reregistered-{prefix}.png"), full_page=True)
        assert [r["status"] for r in responses] == [200, 409], responses
        assert all(parse_qs(urlparse(r["url"]).query) == {"space_id": ["agenthub"]} for r in responses), responses
        assert errors == [], errors
        # Initial unauthenticated overview and intentional conflict are expected.
        assert len(console_errors) == 2, console_errors
        assert sum("401" in message for message in console_errors) == 1, console_errors
        assert sum("409" in message for message in console_errors) == 1, console_errors
        geometry = page.evaluate("""() => ({viewport: innerWidth, viewportHeight: innerHeight, dpr: devicePixelRatio,
          documentWidth: document.documentElement.scrollWidth,
          action: document.querySelector('#worker-deregister').getBoundingClientRect().toJSON()})""")
        assert geometry["documentWidth"] <= width + 1, geometry
        assert 0 <= geometry["action"]["left"] < geometry["action"]["right"] <= width, geometry
        return {"width": width, "theme": scheme, "space_id": "agenthub", "associations": associations,
                "checks": ["space-scoped workers", "heartbeat status", "cancel and focus",
                "pending feedback", "removal and audit", "409 preserves running task", "heartbeat reregistration"],
                "requests": responses, "page_errors": errors, "expected_console_errors": console_errors,
                "geometry": geometry}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            results = [checks(browser, args.output_dir, width, scheme)
                       for width in (1440, 390) for scheme in ("light", "dark")]
            data = {"browser": browser.version, "results": results}
            (args.output_dir / "browser-results.json").write_text(json.dumps(data, ensure_ascii=False, indent=2))
            print(json.dumps(data, ensure_ascii=False, indent=2))
        finally:
            browser.close()


if __name__ == "__main__":
    main()
