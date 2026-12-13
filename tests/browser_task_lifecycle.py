"""Lifecycle controls against a real isolated Hub; evidence stays in --output-dir.

uv run --with playwright python tests/browser_task_lifecycle.py --output-dir <scratch>
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_dashboard import navigate, theme
from browser_event_pagination import local_hub
from server.github import BranchComparison
from shared.models import TaskCreate, WorkerMergeClaimRequest, WorkerMergeResult
from shared.workflows import DEFAULT_CONFIG
from server.workflow_config import WorkflowConfig


def seed(app):
    engine = app.state.engine
    task = engine.create_task(TaskCreate(
        title="合并预检失败", repo="agent-todo", required_capabilities=["merge-fixture"],
    ))
    tid = task["id"]
    engine.claim("developer", ["codex", "merge-fixture"])
    engine.github.compare_branches = lambda *args: BranchComparison(True, "a" * 40, "b" * 40)
    engine.submit_stage_result(tid, "代码已发布", {
        "branch_name": f"agent/{tid}", "commit_sha": "b" * 40, "pushed": True,
        # A canonical PR must win over an executor's older artifact.
        "pr_url": "https://github.com/ningzio/agent-todo/pull/1",
    })
    engine.set_task_pr(tid, 15, "open")
    job = engine.claim_merge_job(WorkerMergeClaimRequest(
        worker_id="merger", repos=["agent-todo"], phase="precheck",
    ))
    engine.report_merge_job(job["id"], WorkerMergeResult(
        worker_id="merger", claim_token=job["claim_token"], status="failed",
        error="git fetch failed (exit 128)",
    ))
    gate = engine.create_task(TaskCreate(
        title="按冻结计划验收", repo="agent-todo", workflow_type="bug_ui",
        bug_ui_triage={"trivial": True},
    ))
    engine.claim("developer", ["codex"])
    engine.submit_stage_result(gate["id"], "开发完成")
    # A human routing override changes effective policy without rewriting plan.
    routed = engine.create_task(TaskCreate(
        title="验收改派人工", repo="agent-todo", workflow_type="bug_ui",
        acceptance_executor="cue", bug_ui_triage={"trivial": True},
    ))
    engine.claim("developer", ["codex"])
    engine.submit_stage_result(routed["id"], "开发完成")
    engine.claim("cue", ["cue"])
    engine.request_clarification(routed["id"], "需要人工决定")
    engine.retry_stage(routed["id"], executor="human")
    config = Path(app.state.settings.db_path).parent / "workflows.toml"
    config.write_text(DEFAULT_CONFIG.read_text() + '''
[[workflows.audit_custom.stages]]
name = "inspect"
label = "核验<说明>"
role = "researcher"
''')
    engine.workflow_config = WorkflowConfig(str(config))
    custom = engine.create_task(TaskCreate(title="配置中的自定义阶段", repo="agent-todo", workflow_type="audit_custom"))
    return tid, gate["id"], routed["id"], custom["id"], job["id"]


def open_task(page, tid):
    if page.locator(".detail-route").count():
        page.keyboard.press("Escape")
    page.locator(f'.task-row[data-id="{tid}"]').click()
    expect(page.locator(".detail-status .drawer-kicker")).to_have_text(tid)


def check(browser, output, width):
    with local_hub() as (app, url), browser.new_context(viewport={"width": width, "height": 1000}) as context:
        tid, gate, routed, custom, job_id = seed(app)
        page = context.new_page()
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(url)
        page.locator("#tok").fill("pagination-fixture")
        page.locator("#go").click()
        page.wait_for_function("live.connected")
        navigate(page, "board")
        expect(page.locator(f'.card[data-id="{tid}"] .card-merge-error')).to_have_text("合并失败 · 查看详情")
        overflow = page.locator(".card-top").evaluate_all("els => els.map(el => el.scrollWidth - el.clientWidth)")
        assert max(overflow) <= 1, overflow
        navigate(page, "list")
        for scheme in ("light", "dark"):
            theme(page, scheme)
            open_task(page, custom)
            page.locator("#detail-tab-stages").click()
            expect(page.locator('.stage-node[data-stage="inspect"] .stage-name')).to_have_text("核验<说明>")
            expect(page.locator(".stage-chain img")).to_have_count(0)
            open_task(page, tid)
            expect(page.locator('.detail-meta a[href="https://github.com/ningzio/agent-todo/pull/15"]')).to_have_text("PR #15 · 待合并")
            expect(page.locator(".detail-merge")).to_contain_text("git fetch failed (exit 128)")
            expect(page.locator(".detail-meta")).to_contain_text("developer · 已释放")
            expect(page.locator(".detail-meta dt", has_text="任务状态")).to_have_count(0)
            for key, label in (("created_at", "创建时间"), ("updated_at", "更新时间")):
                time = page.locator(".detail-meta > div", has=page.locator("dt", has_text=label)).locator("time")
                assert time.get_attribute("datetime") == app.state.db.get_task(tid)[key]
            page.screenshot(path=str(output / f"merge-{scheme}-{width}.png"))
            page.locator("#detail-tab-activity").click()
            expect(page.locator(".timeline")).to_contain_text("合并失败")
            contrast = page.locator(".event-latest").evaluate("""el => {
                const lum = rgb => rgb.match(/[\\d.]+/g).slice(0,3).map(Number).map(v=>v/255)
                  .map(v=>v<=.04045?v/12.92:((v+.055)/1.055)**2.4)
                  .reduce((a,v,i)=>a+v*[.2126,.7152,.0722][i],0);
                const s=getComputedStyle(el), a=lum(s.color), b=lum(s.backgroundColor);
                return (Math.max(a,b)+.05)/(Math.min(a,b)+.05);
            }""")
            assert contrast >= 4.5, contrast
            open_task(page, gate)
            page.locator("#detail-tab-stages").click()
            assert page.locator(".stage-node").evaluate_all("els=>els.map(el=>el.dataset.stage)") == ["dev", "qc_verify", "end"]
            expect(page.locator('.stage-node[aria-current="step"]')).to_have_attribute("data-stage", "qc_verify")
            expect(page.locator("#a-done")).to_have_count(0)
            expect(page.locator("#a-approve-gate")).to_be_visible()
            page.screenshot(path=str(output / f"gate-{scheme}-{width}.png"))
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            open_task(page, routed)
            page.locator("#detail-tab-stages").click()
            expect(page.locator('.stage-node[aria-current="step"]')).to_have_attribute("data-stage", "qc_verify")
            expect(page.locator("#a-approve-gate")).to_be_visible()
        # Approval and rejection both use the existing engine gate, then acceptance remains explicit.
        page.locator("#a-reject-gate").click()
        page.locator("#feedback-text").fill("请补充验收证据")
        page.locator("#feedback-go").click()
        expect(page.locator(".detail-status")).to_contain_text("排队中")
        assert app.state.db.get_task(routed)["current_stage"] == "dev"
        open_task(page, gate)
        page.locator("#a-approve-gate").click()
        expect(page.locator("#a-done")).to_be_visible()
        assert app.state.db.get_task(gate)["status"] == "in_review"
        page.locator("#a-done").click()
        expect(page.locator(".detail-status")).to_contain_text("已完成")
        open_task(page, tid)
        page.locator("#a-retry-merge").click()
        expect(page.locator(".detail-merge")).to_contain_text("等待预检")
        expect(page.locator("#a-retry-merge")).to_have_count(0)
        latest = app.state.engine.list_merge_jobs(tid)[0]
        assert latest["retry_of_id"] == job_id
        assert app.state.db.get_task(tid)["status"] == "in_review"
        assert not errors, errors
        return {"width": width, "card_overflow": overflow, "latest_contrast": contrast,
                "gate_approve_reject_complete": True, "merge_retry": latest["status"], "page_errors": errors}


def run(output):
    output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        results = [check(browser, output, width) for width in (1440, 390)]
        for result in results:
            result["lifecycle_feedback"] = check_feedback(browser, output, result["width"])
        browser.close()
    (output / "checks.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False))


def check_feedback(browser, output, width):
    with local_hub() as (app, url), browser.new_context(viewport={"width": width, "height": 1000}) as context:
        engine, db = app.state.engine, app.state.db
        draft = engine.create_task(TaskCreate(title="走查测试 · 草稿", repo="agent-todo", draft=True, notify_policy="never"))
        task = engine.create_task(TaskCreate(title="走查测试 · PR 闸门", repo="agent-todo", notify_policy="never"))
        tid = task["id"]
        engine.claim("feedback-worker", ["codex"])
        engine.github.compare_branches = lambda *args: BranchComparison(True, "a" * 40, "b" * 40)
        engine.submit_stage_result(tid, "合成报告", {"branch_name": f"agent/{tid}", "commit_sha": "b" * 40})
        page = context.new_page()
        errors, writes = [], []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("request", lambda request: writes.append({"url": request.url, "body": request.post_data_json})
                if request.method == "POST" and "/api/ui/tasks/" in request.url else None)
        page.goto(url)
        page.locator("#tok").fill("pagination-fixture")
        page.locator("#go").click()
        page.wait_for_function("live.connected")
        navigate(page, "board")
        expect(page.locator('[data-column-section="draft"] .column-heading h2')).to_have_text("草稿")
        expect(page.locator("#status-chip-draft")).to_contain_text("草稿")
        navigate(page, "list")
        expect(page.locator(f'.task-row[data-id="{draft["id"]}"] .status')).to_have_text("草稿")
        open_task(page, draft["id"])
        expect(page.locator(".detail-status .status")).to_have_text("草稿")
        expect(page.locator("#detail-tab-stages span")).to_have_count(0)
        open_task(page, tid)
        expect(page.locator("#detail-tab-stages span")).to_have_count(0)
        page.locator("#detail-tab-stages").click()
        expect(page.locator(".detail-result")).to_contain_text("合成报告")
        messages = []
        for state in ("open", "closed"):
            engine.set_task_pr(tid, 463, state)
            page.locator("#a-done").click()
            expected = ("PR 尚未合并，任务仍待验收。请先合并 PR，再确认完成。" if state == "open"
                        else "PR 已关闭，任务仍待验收。请重新打开并合并 PR，或打回重做。")
            expect(page.locator("#notice")).to_have_text(expected)
            expect(page.locator("#a-done")).to_be_enabled()
            assert db.get_task(tid)["status"] == "in_review"
            messages.append(expected)
            page.screenshot(path=str(output / f"feedback-{state}-{width}.png"))
        open_task(page, draft["id"])
        # A second operator cancels while approval is in flight. The actual HTTP
        # request reaches the real engine; neither its response nor UI data is mocked.
        def cancel_before_approve(route):
            engine.cancel_task(draft["id"], "另一个操作者取消")
            route.continue_()
        page.route(f"**/api/ui/tasks/{draft['id']}/approve?*", cancel_before_approve)
        page.locator("#a-approve").click()
        expect(page.locator("#notice")).to_have_text("任务当前为「已取消」，此操作需要「草稿」状态。请刷新任务后重试。")
        assert db.get_task(draft["id"])["status"] == "cancelled"
        assert writes[-1]["body"] == {} and "/approve?" in writes[-1]["url"]
        assert all(write["body"] == {"note": ""} for write in writes[:-1])
        page.screenshot(path=str(output / f"feedback-state-conflict-{width}.png"))
        assert not errors, errors
        engine.cancel_task(tid, "一次性测试收尾")
        return {"draft_label": "草稿", "pr_errors": messages, "conflict": "cancelled rejects approve",
                "removed_stage_count": True, "writes": writes, "page_errors": errors}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    run(parser.parse_args().output_dir)
