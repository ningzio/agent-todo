"""Worker liveness and row geometry in a real isolated Hub.

uv run --with playwright python tests/browser_worker_collaboration.py --output-dir <scratch>
Synthetic workers only; no production requests or external executor sessions.
"""
from __future__ import annotations

import argparse
import json
from datetime import timedelta
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate, theme
from browser_event_pagination import local_hub
from server.db import iso, now_dt
from shared.models import TaskCreate, WorkerHeartbeatRequest


def check(browser, output, width, scheme):
    with local_hub() as (app, url), browser.new_context(
        viewport={"width": width, "height": 900 if width == 1440 else 844},
        device_scale_factor=2, is_mobile=width == 390, has_touch=width == 390,
    ) as context:
        engine, db = app.state.engine, app.state.db
        request = WorkerHeartbeatRequest(
            worker_id="drain-worker", capabilities=["codex"], max_concurrency=1,
            draining=True, drain_timed_out=True,
        )
        engine.heartbeat(request)
        history = engine.create_task(TaskCreate(title="Synthetic historical owner", repo="agent-todo"))
        assert engine.claim(request.worker_id, ["codex"])["id"] == history["id"]
        engine.cancel_task(history["id"], "Synthetic history complete")
        with db.transaction() as conn:
            conn.execute("UPDATE workers SET last_heartbeat_at=? WHERE id=?",
                         (iso(now_dt() - timedelta(seconds=180)), request.worker_id))

        page = context.new_page()
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(url)
        page.locator("#tok").fill("pagination-fixture")
        page.locator("#go").click()
        expect(page.locator(".agent-shell")).to_be_visible()
        theme(page, scheme)
        navigate(page, "workers")
        page.evaluate("document.fonts.ready")
        row = page.locator('.worker-row[data-worker-id="drain-worker"]')
        expect(row.locator(".worker-state")).to_have_text("离线")
        expect(row.locator(".worker-state .dot")).to_have_class("dot offline")
        expect(page.locator(".worker-current > header .worker-state")).to_have_text("离线")
        snapshot = db.list_workers(app.state.settings.lease_seconds)[0]
        assert snapshot["online"] is False and snapshot["status"] == "offline"
        assert snapshot["draining"] is True and snapshot["drain_timed_out"] is True
        label = f"{width}-{scheme}"
        page.screenshot(path=str(output / f"offline-{label}.png"))

        # The SVG's inline line box used to place it 2.59 CSS px above center.
        geometry = row.evaluate("""e => {
          const host=e.querySelector('.worker-row-arrow');
          const cell=host.getBoundingClientRect(),border=parseFloat(getComputedStyle(host).borderBottomWidth);
          const svg=e.querySelector('.worker-row-arrow svg').getBoundingClientRect();
          return {cell:cell.toJSON(),svg:svg.toJSON(),border,delta:svg.y+svg.height/2-cell.y-(cell.height-border)/2};
        }""")
        assert abs(geometry["delta"]) < .02, geometry
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        # Removing static sort prose must leave the upgrade filter usable.
        page.locator("#upgrade-filter").check()
        expect(page.locator(".worker-row")).to_have_count(0)
        page.locator("#upgrade-filter").uncheck()
        expect(row).to_have_count(1)

        engine.heartbeat(request)
        page.locator("#worker-refresh").click()
        expect(row.locator(".worker-state")).to_have_text("排空超时")
        expect(row.locator(".worker-state .dot")).to_have_class("dot draining")
        row.press("Enter")
        expect(row).to_have_attribute("aria-pressed", "true")
        expect(page.locator(".worker-current > header .worker-state")).to_have_text("排空超时")
        if width == 390:
            page.locator("#nav-toggle").click()
            expect(page.locator(".app-sidebar")).to_have_css("transform", "matrix(1, 0, 0, 1, 0, 0)")
        sidebar_dot = page.locator('.sidebar-worker[data-worker-open="drain-worker"] .dot')
        expect(sidebar_dot).to_have_class("dot draining")
        color = sidebar_dot.evaluate("e => ({actual:getComputedStyle(e).backgroundColor,expected:getComputedStyle(document.querySelector('.worker-state .dot.draining')).backgroundColor})")
        assert color["actual"] == color["expected"] and color["actual"] != "rgba(0, 0, 0, 0)", color
        page.screenshot(path=str(output / f"recovered-{label}.png"))
        assert errors == [], errors
        return {"width": width, "scheme": scheme, "dpr": 2, "offline_api": snapshot,
                "arrow": geometry, "recovered_color": color, "pageerrors": errors}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            results = [check(browser, args.output_dir, width, scheme)
                       for width in (1440, 390) for scheme in ("light", "dark")]
            report = {"browser": browser.version, "results": results}
            (args.output_dir / "measurements.json").write_text(json.dumps(report, ensure_ascii=False, indent=2))
            print(json.dumps(report, ensure_ascii=False, indent=2))
        finally:
            browser.close()


if __name__ == "__main__":
    main()
