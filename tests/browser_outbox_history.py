"""Exercise unified notification history in a real browser against an isolated Hub.

Run: uv run --with playwright python tests/browser_outbox_history.py --output-dir <scratch>
Only synthetic SQLite rows are used; no provider or webhook delivery is invoked.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate
from browser_event_pagination import local_hub
from server.db import now_iso
from shared.models import TaskCreate


def seed(app) -> tuple[str, int]:
    engine, db = app.state.engine, app.state.db
    task = engine.create_task(TaskCreate(
        title="通知死信分页 · 合成浏览器验证", repo="agent-todo", draft=True,
    ))
    failed_email_ids = []
    for index in range(102):
        failed_email_ids.append(db.insert_outbox({
            "task_id": task["id"], "trigger_event": "blocked", "recipient": "fixture@example.test",
            "subject": f"合成失败邮件 {index + 1:03d}", "body": "仅用于本地界面检查",
            "status": "failed", "scheduled_for": "2000-01-01T00:00:00+00:00",
        }))
    with db.transaction() as c:
        c.execute("UPDATE notifications_outbox SET created_at='2000-01-01T00:00:00+00:00' WHERE id=?",
                  (failed_email_ids[0],))
        created = now_iso()
        c.execute(
            "INSERT INTO dot_subscriptions(id,principal_id,worker_id,project_key,event_name,status,"
            "expires_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
            ("browser-outbox-sub", "dot", "fixture-worker", "agent-todo", "task.assigned", "active",
             "2999-01-01T00:00:00+00:00", created, created),
        )
        c.execute(
            "INSERT INTO dot_event_outbox(event_id,dedup_key,subscription_id,task_id,event_name,"
            "payload_json,status,attempt_count,created_at,last_error,last_status_code,finished_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            ("browser-outbox-dot", "browser-outbox-dot", "browser-outbox-sub", task["id"],
             "task.assigned", "{}", "failed", 6, created, "callback_unavailable", 503, created),
        )
        c.execute(
            "INSERT INTO dot_event_outbox(event_id,dedup_key,subscription_id,task_id,event_name,"
            "payload_json,status,attempt_count,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            ("browser-outbox-consumed", "browser-outbox-consumed", "browser-outbox-sub", task["id"],
             "task.assigned", "{}", "consumed", 0, created),
        )
    db.insert_outbox({
        "task_id": task["id"], "trigger_event": "blocked", "recipient": "fixture@example.test",
        "subject": "合成待处理通知", "body": "本地夹具", "status": "pending",
        "scheduled_for": "2999-01-01T00:00:00+00:00",
    })
    db.insert_outbox({
        "task_id": task["id"], "trigger_event": "in_review", "recipient": "fixture@example.test",
        "subject": "合成已作废通知", "body": "本地夹具", "status": "superseded",
        "scheduled_for": "2000-01-01T00:00:00+00:00",
    })
    db.insert_outbox({
        "task_id": task["id"], "trigger_event": "blocked", "recipient": "fixture@example.test",
        "subject": "合成发送中邮件", "body": "仅用于筛选验证", "status": "sending",
        "scheduled_for": "2999-01-01T00:00:00+00:00",
    })
    return task["id"], failed_email_ids[0]


def inspect_view(page, url: str, width: int, output: Path) -> dict:
    page.set_viewport_size({"width": width, "height": 1000 if width > 700 else 844})
    page.goto(url)
    page.locator("#tok").fill("pagination-fixture")
    page.locator("#go").click()
    expect(page.locator(".agent-shell")).to_be_visible()
    navigate(page, "list")
    if width <= 700:
        page.locator("#nav-toggle").click()
    page.locator("#rail-ob").click()
    expect(page.locator(".outbox-item")).to_have_count(25)
    expect(page.locator(".outbox-toolbar")).to_contain_text("共 107 条")
    expect(page.locator(".outbox-toolbar")).to_contain_text("失败 103 条")
    consumed = page.locator(".outbox-item").filter(has_text="已尝试 0 次")
    expect(consumed).to_contain_text("Dot 已领取")
    expect(consumed).not_to_contain_text("渠道 Dot")

    page.locator("#outbox-status").select_option("failed")
    expect(page.locator(".outbox-item")).to_have_count(25)
    expect(page.locator(".outbox-toolbar")).to_contain_text("失败 103 条")
    expect(page.locator(".outbox-pagination")).to_contain_text("第 1 / 5 页")
    dot_row = page.locator(".outbox-item").filter(has_text="Dot · task.assigned")
    expect(dot_row).to_contain_text("发送失败")
    expect(dot_row).to_contain_text("已尝试 6 次")
    page.screenshot(path=str(output / f"outbox-failed-{width}.png"), full_page=False)

    for _ in range(4):
        page.locator("#outbox-next").click()
    expect(page.locator(".outbox-pagination")).to_contain_text("第 5 / 5 页")
    expect(page.locator(".outbox-item")).to_have_count(3)
    expect(page.locator(".outbox-item").filter(has_text="合成失败邮件 001")).to_have_count(1)

    page.locator("#outbox-status").select_option("superseded")
    expect(page.locator(".outbox-item")).to_have_count(1)
    expect(page.locator(".outbox-item")).to_contain_text("已作废")
    page.locator("#outbox-status").select_option("consumed")
    expect(page.locator(".outbox-item")).to_have_count(1)
    expect(page.locator(".outbox-item")).to_contain_text("Dot 已领取")
    page.locator("#outbox-status").select_option("sending")
    expect(page.locator(".outbox-item")).to_have_count(1)
    expect(page.locator(".outbox-item")).to_contain_text("发送中")
    page.locator("#outbox-status").select_option("pending")
    expect(page.locator(".outbox-item")).to_have_count(1)
    expect(page.locator(".outbox-item")).to_contain_text("待发送")

    metrics = page.locator(".drawer-body").evaluate("""body => {
      const select = body.querySelector('#outbox-status');
      const buttons = [...body.querySelectorAll('.outbox-pagination .btn')];
      return {clientWidth:body.clientWidth,scrollWidth:body.scrollWidth,
        pageWidth:document.documentElement.clientWidth,documentWidth:document.documentElement.scrollWidth,
        selectHeight:select.getBoundingClientRect().height,
        pageButtonHeights:buttons.map(button=>button.getBoundingClientRect().height)};
    }""")
    assert metrics["scrollWidth"] <= metrics["clientWidth"]
    assert metrics["documentWidth"] <= metrics["pageWidth"]
    assert metrics["selectHeight"] >= 44 and all(height >= 44 for height in metrics["pageButtonHeights"])
    return {"width": width, "metrics": metrics, "failed_pages": 5, "failed_total": 103,
            "dot_failed_attempts": 6,
            "status_filters": ["failed", "superseded", "consumed", "sending", "pending"]}


def run(output: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    with local_hub() as (app, url), sync_playwright() as playwright:
        seed(app)
        browser = playwright.chromium.launch()
        errors = []
        try:
            results = []
            for width in (1440, 390):
                context = browser.new_context(viewport={"width": width, "height": 1000 if width > 700 else 844})
                try:
                    page = context.new_page()
                    page.on("pageerror", lambda error: errors.append(str(error)))
                    results.append(inspect_view(page, url, width, output))
                    print(f"PASS unified failed notification history at {width}px", flush=True)
                finally:
                    context.close()
        finally:
            browser.close()
        assert not errors, errors
    (output / "browser-checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    run(parser.parse_args().output_dir)
