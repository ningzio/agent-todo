"""Task filtering against a real isolated Hub, SQLite and SSE (no mocked API).

uv run --with playwright python tests/browser_task_filters.py --output-dir <scratch>
All content is synthetic. Evidence belongs outside the repository.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate, theme as set_theme
from browser_event_pagination import local_hub
from shared.models import TaskCreate, WorkerFinalizeRequest

TERMINAL = ("done", "failed", "cancelled")


def seed(app):
    engine, db = app.state.engine, app.state.db
    now = datetime.now(timezone.utc)

    def task(status, title, hours=0):
        capability = f"filter-{db.event_head()}"
        created = engine.create_task(TaskCreate(
            title=title, repo="agent-todo", draft=status == "draft", required_capabilities=[capability], max_retries=0,
        ))
        tid = created["id"]
        if status in {"running", "blocked", "in_review", "done", "failed"}:
            assert engine.claim("filter-fixture", ["codex", capability])["id"] == tid
        if status == "blocked":
            engine.request_clarification(tid, "合成问题：请确认验收范围。")
        elif status == "failed":
            engine.finalize_from_worker(tid, WorkerFinalizeRequest(
                worker_id="filter-fixture", exit_code=1, summary="合成失败记录。",
            ))
        elif status in {"in_review", "done"}:
            engine.submit_stage_result(tid, "合成验收结果。")
            if status == "done":
                engine.complete_task(tid)
        elif status == "cancelled":
            engine.cancel_task(tid, "合成历史记录。")
        timestamp = (now - timedelta(hours=hours)).isoformat()
        db.update_task(tid, updated_at=timestamp, finished_at=timestamp if status in TERMINAL else None)
        assert db.get_task(tid)["status"] == status
        return tid

    old = task("done", "Archive Receipt · 历史验收记录", 45 * 24)
    active = [task(status, f"长期活跃 · {status}", 60 * 24)
              for status in ("draft", "queued", "running", "blocked", "in_review")]
    terminal = {}
    for status in TERMINAL:
        for hours in (12, 36, 47, 49, 4 * 24, 14 * 24, 45 * 24):
            terminal[status, hours] = task(status, f"{status} · {hours} 小时前结束", hours)
    # Old tasks, including all five active states, fall beyond the former cap.
    for index in range(305):
        task("cancelled", f"历史任务 {index + 1} · 合成归档", 60 * 24)
    # A recent metadata update is deliberately unrelated to entering a terminal state.
    db.update_task(old, last_progress_message="历史记录补充说明。", updated_at=now.isoformat())
    return old, active, terminal


def sql_ids(db, hours="48", statuses=(), query=""):
    sql, args = "SELECT id FROM tasks WHERE 1=1", []
    if statuses:
        sql += " AND status IN (" + ",".join("?" for _ in statuses) + ")"
        args.extend(statuses)
    if query:
        sql += " AND (instr(lower(id), lower(?)) > 0 OR instr(lower(title), lower(?)) > 0)"
        args.extend((query, query))
    elif hours != "all":
        sql += " AND (status NOT IN ('done','failed','cancelled') OR julianday(finished_at) >= julianday('now', ?))"
        args.append(f"-{hours} hours")
    return {row["id"] for row in db._conn.execute(sql, args).fetchall()}


def row_ids(page, selector=".task-row"):
    # The space task list loads a page at a time; compare the complete match set.
    if selector == ".task-row":
        while page.locator("#load-more-tasks").count():
            page.locator("#load-more-tasks").click()
    return set(page.locator(selector).evaluate_all("rows => rows.map(row => row.dataset.id)"))


def idle(page, cursor=None):
    if cursor is not None:
        page.wait_for_function("id => live.cursor >= id", arg=cursor)
    page.wait_for_function("!live.refreshing && !live.refreshTimer && !live.pendingSnapshot && !live.pendingDetail")


def counts(page, db):
    expected = {row["status"]: row["count"] for row in db._conn.execute(
        "SELECT status, COUNT(*) AS count FROM tasks GROUP BY status",
    ).fetchall()}
    total = db._conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
    expect(page.locator("#status-chip-all .filter-count")).to_have_text(str(total))
    for status in ("draft", "queued", "running", "blocked", "in_review", *TERMINAL):
        expect(page.locator(f"#status-chip-{status} .filter-count")).to_have_text(str(expected.get(status, 0)))
    assert page.evaluate("state.total") == total
    return {"total": total, "by_status": expected}


def no_overflow(page):
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "Page overflows"
    assert page.locator(".task-filters").evaluate("el => el.scrollWidth <= el.clientWidth"), "Filters overflow"


def matching_card_visible(page):
    assert page.locator(".kanban-scroll").evaluate("""host => {
      const bounds = host.getBoundingClientRect();
      return [...host.querySelectorAll('.card')].some(card => {
        const box = card.getBoundingClientRect();
        return box.left < bounds.right - 16 && box.right > bounds.left + 16 && box.top < innerHeight;
      });
    }"""), "Filtered board has no visible matching card"


def assert_active_column_has_matches(page):
    selected = page.locator('.mobile-columns button[aria-pressed="true"]')
    expect(selected).to_have_count(1)
    status = selected.get_attribute("data-column")
    active = page.locator(".column.mobile-active")
    expect(active).to_have_count(1)
    assert active.get_attribute("data-column-section") == status
    count = int(active.locator(".column-count").inner_text())
    assert count > 0
    assert count == active.locator(".card").count()
    assert count == int(selected.locator("span").inner_text())
    expect(active).to_be_visible()
    if page.viewport_size["width"] <= 700:
        assert page.locator(".mobile-columns").evaluate("""nav => {
            const bounds = nav.getBoundingClientRect();
            const tab = nav.querySelector('[aria-pressed="true"]').getBoundingClientRect();
            return tab.left >= bounds.left - 1 && tab.right <= bounds.right + 1;
        }"""), "Selected status tab is outside the visible strip"
    return status


def badge_contrast(page, output, width):
    measurements = {}
    for theme in ("dark", "light"):
        set_theme(page, theme)
        expect(page.locator("html")).to_have_attribute("data-theme", theme)
        ratios = page.locator(".status-chips .filter-count").evaluate_all("""elements => {
          const lum = value => value.match(/[\\d.]+/g).slice(0, 3).map(Number)
            .map(v => v / 255).map(v => v <= .04045 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4)
            .reduce((sum, v, i) => sum + v * [.2126, .7152, .0722][i], 0);
          return elements.map(el => {
            const style = getComputedStyle(el), fg = lum(style.color), bg = lum(style.backgroundColor);
            return (Math.max(fg, bg) + .05) / (Math.min(fg, bg) + .05);
          });
        }""")
        assert min(ratios) >= 4.5, (theme, ratios)
        measurements[theme] = min(ratios)
        if theme == "dark":
            page.screenshot(path=str(output / f"dark-badges-{width}.png"), full_page=True)
    return measurements


def check(browser, output, width):
    with local_hub() as (app, url):
        db, engine = app.state.db, app.state.engine
        old, active, terminal = seed(app)
        with browser.new_context(viewport={"width": width, "height": 960}) as context:
            page = context.new_page()
            page.set_default_timeout(10000)
            errors, console_errors, http_errors = [], [], []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.on("console", lambda message: console_errors.append(message.text) if message.type == "error" else None)
            page.on("response", lambda response: http_errors.append([response.status, response.url]) if response.status >= 400 else None)
            assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
            page.goto(url)
            page.wait_for_function("live.connected")
            idle(page)
            navigate(page, "list")
            expected = sql_ids(db)
            assert row_ids(page) == expected
            assert set(active) <= expected and old not in expected
            initial_counts = counts(page, db)
            expect(page.locator("#terminal-range")).to_have_value("48")
            expect(page.locator("#board-count")).to_have_text(
                f"显示 {len(expected)} / {len(expected)} 条匹配 · 共 {initial_counts['total']} 条需求",
            )
            no_overflow(page)
            page.screenshot(path=str(output / f"default-{width}.png"), full_page=True)
            contrast = badge_contrast(page, output, width)

            for hours in ("24", "168", "720", "all", "48"):
                page.locator("#terminal-range").select_option(hours)
                assert row_ids(page) == sql_ids(db, hours)
                counts(page, db)

            page.locator("#terminal-range").select_option("168")
            page.locator("#status-chip-done").click()
            page.locator("#status-chip-failed").press("Enter")
            expect(page.locator("#status-chip-failed")).to_be_focused()
            assert row_ids(page) == sql_ids(db, "168", ("done", "failed"))
            counts(page, db)
            no_overflow(page)
            page.screenshot(path=str(output / f"combined-{width}.png"), full_page=True)
            search = page.locator("#board-search")
            search.fill(old.lower())
            assert old in row_ids(page)
            assert row_ids(page) == sql_ids(db, "168", ("done", "failed"), old)
            expect(page.locator("#terminal-range")).to_be_disabled()
            search.fill("archive receipt")
            expect(page.locator(".task-row")).to_have_count(1)
            assert row_ids(page) == {old}
            page.screenshot(path=str(output / f"historical-search-{width}.png"), full_page=True)
            search.fill("")
            expect(page.locator("#terminal-range")).to_be_enabled()
            expect(page.locator("#terminal-range")).to_have_value("168")
            assert old not in row_ids(page)

            # A hidden old terminal task's new event/updated_at cannot renew its window.
            db.update_task(old, updated_at=datetime.now(timezone.utc).isoformat())
            event = db.add_event(old, "fixture", "progress", "历史记录有新说明。")
            idle(page, event)
            assert old not in row_ids(page)
            expect(page.locator("#status-chip-done")).to_have_attribute("aria-pressed", "true")
            expect(page.locator("#status-chip-failed")).to_have_attribute("aria-pressed", "true")
            expect(page.locator("#terminal-range")).to_have_value("168")

            # Non-matching creation and transitions change authoritative badges only.
            queued = engine.create_task(TaskCreate(title="SSE 被状态过滤的排队任务", repo="agent-todo"))["id"]
            idle(page, db.last_event_id(queued))
            assert queued not in row_ids(page)
            counts(page, db)
            failed = terminal["failed", 12]
            assert failed in row_ids(page)
            engine.request_rework(failed, "合成重试验证。")
            idle(page, db.last_event_id(failed))
            assert failed not in row_ids(page)
            counts(page, db)

            # Search text, selection, status and time filters survive a live snapshot.
            search.fill("archive receipt")
            search.evaluate("el => el.setSelectionRange(2, 7)")
            event = db.add_event(old, "fixture", "progress", "搜索期间有新事件。")
            idle(page, event)
            expect(search).to_have_value("archive receipt")
            expect(search).to_be_focused()
            assert search.evaluate("el => [el.selectionStart, el.selectionEnd]") == [2, 7]
            assert row_ids(page) == {old}
            search.fill("")
            page.locator("#board-view").click()
            assert row_ids(page, ".card") == sql_ids(db, "168", ("done", "failed"))
            matching_card_visible(page)
            assert assert_active_column_has_matches(page) == "done"
            if width <= 700:
                assert page.locator(".column:visible").count() == 1
                tab_heights = page.locator(".mobile-columns button").evaluate_all(
                    "buttons => buttons.map(button => button.getBoundingClientRect().height)",
                )
                assert min(tab_heights) >= 44, tab_heights

            # Changing the status filter while already on the board updates the
            # active label with its match; a still-matching manual column stays selected.
            page.locator("#status-chip-done").click()
            assert row_ids(page, ".card") == sql_ids(db, "168", ("failed",))
            matching_card_visible(page)
            assert assert_active_column_has_matches(page) == "failed"
            page.locator("#status-chip-done").click()
            assert row_ids(page, ".card") == sql_ids(db, "168", ("done", "failed"))
            assert assert_active_column_has_matches(page) == "failed"

            # Explicit filters reveal matches; a later background event keeps a
            # deliberately chosen empty part of the horizontal board in place.
            host = page.locator(".kanban-scroll")
            if width <= 700:
                empty_tab = page.locator("#mobile-column-in_review")
                empty_tab.click()
                expect(empty_tab).to_have_attribute("aria-pressed", "true")
                expect(empty_tab).to_be_focused()
                assert page.locator(".column.mobile-active").get_attribute("data-column-section") == "in_review"
                assert page.locator('.column[data-column-section="in_review"] .card').count() == 0
                position = host.evaluate("el => el.scrollLeft")
                tab_position = page.locator(".mobile-columns").evaluate("el => el.scrollLeft")
                if page.locator(".mobile-columns").evaluate("el => el.scrollWidth > el.clientWidth"):
                    assert tab_position > 0, "SSE check needs a scrolled status strip"
            else:
                host.evaluate("el => el.scrollLeft = 0")
                position = host.evaluate("el => el.scrollLeft")
            sse_position_before = page.evaluate("""() => ({
                column: state.column, focus: document.activeElement?.id,
                board: document.querySelector('.kanban-scroll').scrollLeft,
                tabs: document.querySelector('.mobile-columns').scrollLeft
            })""")
            event = db.add_event(old, "fixture", "progress", "看板仍须遵守时间范围。")
            idle(page, event)
            sse_position_after = page.evaluate("""() => ({
                column: state.column, focus: document.activeElement?.id,
                board: document.querySelector('.kanban-scroll').scrollLeft,
                tabs: document.querySelector('.mobile-columns').scrollLeft
            })""")
            assert sse_position_after == sse_position_before
            assert host.evaluate("el => el.scrollLeft") == position
            if width <= 700:
                expect(page.locator("#mobile-column-in_review")).to_have_attribute("aria-pressed", "true")
                expect(page.locator("#mobile-column-in_review")).to_be_focused()
                assert page.locator(".column.mobile-active").get_attribute("data-column-section") == "in_review"
                assert page.locator(".mobile-columns").evaluate("el => el.scrollLeft") == tab_position
                page.screenshot(path=str(output / f"sse-empty-column-{width}.png"), full_page=True)
            assert old not in row_ids(page, ".card")
            page.locator("#terminal-range").focus()
            page.locator("#terminal-range").select_option("24")
            matching_card_visible(page)
            assert assert_active_column_has_matches(page) == "done"
            expect(page.locator("#terminal-range")).to_be_focused()
            page.locator("#terminal-range").select_option("168")
            matching_card_visible(page)
            assert assert_active_column_has_matches(page) == "done"
            if width <= 700:
                page.locator("#mobile-column-failed").click()
                assert assert_active_column_has_matches(page) == "failed"
            search.fill("archive receipt")
            matching_card_visible(page)
            assert assert_active_column_has_matches(page) == "done"
            assert row_ids(page, ".card") == {old}
            search.fill("")
            counts(page, db)
            no_overflow(page)
            search.fill("no-such-task-matches-this-filter")
            expect(page.locator(".empty-title")).to_have_text("没有匹配的任务")
            assert page.locator(".column .card").count() == 0
            assert all(int(value) == 0 for value in page.locator(".mobile-columns button span").all_inner_texts())
            page.screenshot(path=str(output / f"empty-board-{width}.png"), full_page=True)
            page.locator("#clear-filters").click()
            assert row_ids(page, ".card") == sql_ids(db)
            assert_active_column_has_matches(page)
            no_overflow(page)
            page.screenshot(path=str(output / f"board-{width}.png"), full_page=True)

            page.locator("#list-view").click()
            page.locator("#reset-task-filters").click()
            assert row_ids(page) == sql_ids(db)
            assert queued in row_ids(page)
            engine.cancel_task(queued, "合成实时终态验证。")
            idle(page, db.last_event_id(queued))
            expect(page.locator(f'.task-row[data-id="{queued}"]')).to_have_attribute("data-status", "cancelled")
            assert row_ids(page) == sql_ids(db)
            final_counts = counts(page, db)
            page.locator("#board-search").fill("不存在的过滤验收关键词")
            expect(page.locator(".empty-title")).to_have_text("没有匹配的任务")
            page.locator("#clear-filters").click()
            assert row_ids(page) == sql_ids(db)
            no_overflow(page)
            assert not errors, errors
            assert not console_errors, console_errors
            assert not http_errors, http_errors
            page.close()
            return {"width": width, "initial": initial_counts, "final": final_counts,
                    "default_rows": len(expected), "sql_comparison": True, "all_history_search": True,
                    "time_ranges": ["24h", "48h", "7d", "30d", "all"], "multi_status": True,
                    "sse_filter_and_badges": True, "list_and_board": True, "no_overflow": True,
                    "badge_contrast_min": contrast, "board_reveals_matches": True,
                    "sse_preserves_manual_board_position": True,
                    "sse_position_before": sse_position_before, "sse_position_after": sse_position_after,
                    "active_column_and_status_tab_match": True,
                    "mobile_single_column_44px_tabs_and_sse_focus": width <= 700,
                    "empty_board_and_clear": True,
                    "page_errors": errors, "console_errors": console_errors,
                    "http_errors": http_errors}


def run(output, widths):
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width in widths:
            results.append(check(browser, output, width))
            print(f"PASS task filters {width}px", flush=True)
        browser.close()
    (output / "filter-checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--widths", type=lambda value: tuple(map(int, value.split(","))), default=(1440, 390))
    args = parser.parse_args()
    run(args.output_dir, args.widths)
