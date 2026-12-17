"""Behavioral coverage for frozen presets, trimmed bug_ui, and stage attempts."""
from __future__ import annotations

import base64
import copy
from datetime import timedelta

import pytest

from server.db import Database, iso, now_dt
from server.engine import EngineError, TaskEngine
from shared.models import (
    AttachmentUpload, StageCreateOverride, StageRouteOverride, TaskCreate, WorkerFinalizeRequest,
)
from shared.workflows import DEFAULT_CONFIG, StageDef, legacy_plan, load_catalog, task_stage


def names(task):
    return [s["name"] for s in task["plan"]["stages"]]


def finish_failure(engine, task, worker, report="executor failed"):
    ref = task["session_refs"][task["current_stage"]]
    return engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id=worker, stage=task["current_stage"], stage_attempt_id=ref["claim_id"],
        exit_code=1, summary=report,
        session_ref={"executor": task["stage_executor"], "thread_id": "failed-session"},
    ))


def test_config_edits_change_new_tasks_only_even_after_restart(stack, tmp_path):
    config = tmp_path / "presets.toml"
    config.write_text(DEFAULT_CONFIG.read_text())
    stack.settings.workflow_config_path = str(config)
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    old = engine.create_task(TaskCreate(title="frozen", workflow_type="dev_review"))
    frozen = copy.deepcopy(old["plan"])
    config.write_text(config.read_text().replace(
        '[roles.reviewer]\ndefault_executor = "antigravity"',
        '[roles.reviewer]\ndefault_executor = "codex"\nmodel = "gpt-6.2-astra"\nrequired_capabilities = ["macos"]',
    ))
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    new = engine.create_task(TaskCreate(title="new", workflow_type="dev_review", draft=True))
    assert new["plan"]["stages"][1]["default_executor"] == "codex"
    engine.claim("dev", ["codex"])
    engine.submit_stage_result(old["id"], "original development")
    assert engine.claim("new-review", ["codex", "macos"]) is None
    review = engine.claim("old-review", ["antigravity"])
    assert review["id"] == old["id"]
    assert review["model"] is None
    assert review["plan"] == frozen
    engine.submit_stage_result(old["id"], "original review", verdict="approved")
    assert stack.db.get_task(old["id"])["status"] == "in_review"


def test_default_ceiling_adds_push_only_to_new_undeclared_write_stages(stack, tmp_path):
    config = tmp_path / "permissions.toml"
    config.write_text(DEFAULT_CONFIG.read_text())
    catalog = load_catalog(config)
    for preset in catalog.workflows.values():
        for template in preset.stages:
            stage = catalog.resolve(template)
            assert ("code.push" in stage.session_permissions_max) == (
                stage.default_permission == "workspace-write"
            )
            assert "code.push" not in stage.required_permissions

    for declaration in (
        'required_permissions = ["code.read", "code.write"]',
        'session_permissions_max = ["task.claim", "task.submit", "code.read", "code.write", "project.view"]',
    ):
        # Loaded role defaults can explicitly restrict a writable session too.
        config.write_text(DEFAULT_CONFIG.read_text().replace(
            '[roles.dev]', f'[roles.dev]\n{declaration}',
        ))
        catalog = load_catalog(config)
        stage = catalog.resolve(catalog.workflows["simple"].stages[0])
        assert "code.push" not in stage.session_permissions_max

    # Parsing a saved contract never applies new-task publication defaults.
    for contract in ({}, {"required_permissions": ["code.read", "code.write"]}):
        stage = StageDef(name="execute", role="dev", default_permission="workspace-write",
                         **contract)
        assert "code.push" not in stage.session_permissions_max
    frozen = stack.engine.create_task(TaskCreate(title="frozen old ceiling", repo="agent-todo",
                                                stage_overrides={"execute": {
                                                    "required_permissions": ["code.read", "code.write"],
                                                }}))
    assert "code.push" not in task_stage(frozen).session_permissions_max
    assert stack.db.get_task(frozen["id"])["plan"] == frozen["plan"]


def test_configured_custom_role_and_preset_need_no_enum_or_engine_changes(stack, tmp_path):
    config = tmp_path / "custom.toml"
    config.write_text('''
[roles.investigator]
default_executor = "codex"
default_permission = "readonly"
model = "custom-model"
required_capabilities = ["macos"]
prompt_contract = "Investigate and report."
[[workflows.investigate.stages]]
name = "inspect"
role = "investigator"
''')
    stack.settings.workflow_config_path = str(config)
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    task = engine.create_task(TaskCreate(title="custom", workflow_type="investigate"))
    assert task_stage(task).role == "investigator"
    assert engine.claim("linux", ["codex"]) is None
    claimed = engine.claim("mac", ["codex", "macos"])
    assert claimed["model"] == "custom-model"
    engine.submit_stage_result(task["id"], "investigated")
    assert stack.db.get_task(task["id"])["status"] == "in_review"


def test_node_permission_declarations_are_frozen_and_pins_are_validated(stack):
    engine = stack.engine
    declared_permissions = ["task.claim", "code.read"]
    task = engine.create_task(TaskCreate(
        title="declared node contract", repo="agent-todo",
        stage_overrides={"execute": {
            "required_permissions": declared_permissions,
            "session_permissions_max": ["code.read", "task.claim"],
            "required_capabilities": ["server-ops"],
            "pinned_agent_id": "codex-osaka",
        }},
    ))

    stage = task["plan"]["stages"][0]
    assert stage["required_permissions"] == declared_permissions
    assert stage["session_permissions_max"] == ["code.read", "task.claim"]
    assert stage["required_capabilities"] == ["server-ops"]
    assert stage["pinned_agent_id"] == "codex-osaka"
    assert stack.db.get_task(task["id"])["plan"] == task["plan"]

    with pytest.raises(EngineError, match="lacks declared permission.*code.write"):
        engine.create_task(TaskCreate(
            title="permission pin rejection", repo="agent-todo",
            stage_overrides={"execute": {
                "required_permissions": ["code.write"],
                "pinned_agent_id": "cue",
            }},
        ))

    with pytest.raises(EngineError, match="included in session_permissions_max"):
        engine.create_task(TaskCreate(
            title="session permission ceiling rejection", repo="agent-todo",
            stage_overrides={"execute": {
                "required_permissions": ["code.read", "task.claim"],
                "session_permissions_max": ["code.read"],
            }},
        ))

    with pytest.raises(EngineError, match="lacks declared capability.*macos"):
        engine.create_task(TaskCreate(
            title="capability pin rejection", repo="agent-todo",
            stage_overrides={"execute": {
                "required_permissions": ["task.claim"],
                "required_capabilities": ["macos"],
                "pinned_agent_id": "codex-osaka",
            }},
        ))

    with pytest.raises(EngineError, match="lacks declared capability.*codex"):
        engine.create_task(TaskCreate(
            title="executor pin rejection", repo="agent-todo",
            stage_overrides={"execute": {
                "required_permissions": ["task.claim"],
                "pinned_agent_id": "cue",
            }},
        ))

    with pytest.raises(EngineError, match="is paused"):
        engine.create_task(TaskCreate(
            title="paused pin rejection", repo="agent-todo",
            stage_overrides={"execute": {
                "required_permissions": ["task.claim"],
                "pinned_agent_id": "agy",
            }},
        ))

    with pytest.raises(EngineError, match="explicit human gate"):
        engine.create_task(TaskCreate(
            title="sensitive permission pin rejection", repo="agent-todo",
            stage_overrides={"execute": {
                "required_permissions": ["pr.merge"],
                "pinned_agent_id": "codex-osaka",
            }},
        ))

    human_task = engine.create_task(TaskCreate(
        title="human-only sensitive pin", repo="agent-todo",
        stage_overrides={"execute": {
            "executor": "human",
            "required_permissions": ["deploy"],
            "pinned_agent_id": "human-ning",
        }},
    ))
    assert human_task["plan"]["stages"][0]["pinned_agent_id"] == "human-ning"


def test_old_node_plan_without_declaration_fields_keeps_executor_defaults(stack):
    task = {
        "workflow_type": "simple",
        "current_stage": "execute",
        "plan": {"stages": [{
            "name": "execute",
            "role": "dev",
            "default_executor": "codex",
            "default_permission": "workspace-write",
            "human_gate": False,
        }]},
        "stage_routes": {},
    }
    stage = task_stage(task)
    assert stage.required_permissions == [
        "task.claim", "task.submit", "code.read", "code.write", "project.view",
    ]
    assert stage.session_permissions_max == stage.required_permissions
    assert stage.required_capabilities == []
    assert stage.pinned_agent_id is None


def test_node_declaration_fields_are_create_time_only():
    assert "required_permissions" not in StageRouteOverride.model_fields
    assert "session_permissions_max" not in StageRouteOverride.model_fields
    assert "required_permissions" in StageCreateOverride.model_fields
    assert "session_permissions_max" in StageCreateOverride.model_fields
    task = TaskCreate(
        title="compatibility", stage_overrides={"execute": StageRouteOverride(executor="cue")},
    )
    assert task.stage_overrides["execute"].executor == "cue"


def test_first_human_gate_creation_audits_the_actual_initial_state(stack, tmp_path):
    config = tmp_path / "human.toml"
    config.write_text(DEFAULT_CONFIG.read_text() + '''
[[workflows.human_only.stages]]
name = "decision"
role = "human_gate"
''')
    stack.settings.workflow_config_path = str(config)
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    task = engine.create_task(TaskCreate(title="Human decision", workflow_type="human_only"))
    assert task["status"] == "in_review"
    created = stack.db.list_events(task["id"])[0]
    assert created["content"] == "in_review: Human decision"
    assert engine.claim("worker", ["codex", "human"]) is None
    draft = engine.create_task(TaskCreate(title="Draft gate", workflow_type="human_only", draft=True))
    assert draft["status"] == "draft"
    assert stack.db.list_events(draft["id"])[0]["content"] == "draft: Draft gate"


@pytest.mark.parametrize("change", [
    lambda c: c["workflows"]["simple"]["stages"][0].update(role="unknown"),
    lambda c: c["workflows"]["simple"]["stages"].append(c["workflows"]["simple"]["stages"][0]),
    lambda c: c["workflows"]["simple"]["stages"][0].update(on_reject="future"),
    lambda c: c["workflows"]["simple"]["stages"][0].update(default_enabled=False),
    lambda c: c["roles"]["dev"].update(human_gate=True),
    lambda c: c["roles"]["human_gate"].update(default_permission="workspace-write"),
])
def test_invalid_configuration_rejected(change):
    from shared.workflows import WorkflowCatalog
    config = load_catalog().model_dump(exclude_unset=True)
    change(config)
    with pytest.raises(ValueError):
        WorkflowCatalog.model_validate(config)


def test_draft_approval_keeps_frozen_plan_and_applies_machine_override(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="draft", workflow_type="dev_review", draft=True))
    frozen = copy.deepcopy(task["plan"])
    engine.catalog.workflows["dev_review"].stages[0].default_executor = "cue"
    # Mirrors MCP approve_proposal with null include_review and a machine pin.
    approved = engine.approve_proposal(task["id"], {
        "include_review": None, "workflow_type": None, "required_capabilities": ["macos"],
    })
    assert approved["plan"] == frozen
    assert approved["stage_executor"] == "codex"
    assert engine.claim("linux", ["codex"]) is None
    assert engine.claim("mac", ["codex", "macos"])["id"] == task["id"]
    engine.submit_stage_result(task["id"], "dev")
    assert engine.claim("review", ["antigravity"])["current_stage"] == "review"


@pytest.mark.parametrize("triage,expected", [
    ({"trivial": True}, "wally_trivial"),
    ({"user_screenshot": True, "code_verified": True}, "user_screenshot_and_wally_code_verified"),
])
def test_bug_ui_skip_rules_and_default_human_acceptance(stack, triage, expected):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="small bug", workflow_type="bug_ui", bug_ui_triage=triage))
    assert names(task) == ["dev", "qc_verify"]
    assert task["plan"]["skipped_stages"] == [{"name": "qc_repro", "reason": expected}]
    assert task["plan"]["stages"][-1]["role"] == "human_gate"
    engine.claim("dev", ["codex"])
    engine.submit_stage_result(task["id"], "fixed")
    assert engine.claim("cue", ["cue", "human"]) is None
    with pytest.raises(EngineError, match="approve_gate"):
        engine.complete_task(task["id"])
    approved = engine.approve_gate(task["id"], "Wally browser self-check passed", actor="admin")
    assert approved["status"] == "in_review"
    assert approved["stage_history"][-1]["executor"] == "human"
    assert approved["stage_history"][-1]["summary"] == "Wally browser self-check passed"
    engine.complete_task(task["id"])
    assert stack.db.get_task(task["id"])["status"] == "done"


@pytest.mark.parametrize("triage", [None, {"user_screenshot": True}, {"code_verified": True}])
def test_cannot_skip_preconfirmation_without_recorded_basis(stack, triage):
    with pytest.raises(EngineError, match="skipping qc_repro"):
        stack.engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui", bug_ui_triage=triage,
                                           stage_options={"qc_repro": False}))


@pytest.mark.parametrize("options", [{"dev": False}, {"qc_verify": False}, {"unknown": True}])
def test_only_preset_optional_nodes_can_be_toggled(stack, options):
    with pytest.raises(EngineError):
        stack.engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui", stage_options=options))


def test_bug_ui_full_flow_with_stage_routing_and_preconfirmation(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(
        title="important bug", workflow_type="bug_ui", acceptance_executor="cue",
        required_capabilities=["server-ops"],
        stage_overrides={"qc_repro": {"executor": "antigravity", "required_capabilities": ["macos"]},
                         "dev": {"model": "strong-dev"},
                         "qc_verify": {"executor": "codex", "model": "independent-qc", "required_capabilities": ["macos"]}},
    ))
    assert names(task) == ["qc_repro", "dev", "qc_verify"]
    assert engine.claim("server", ["codex", "server-ops"]) is None
    repro = engine.claim("mac", ["antigravity", "macos"])
    assert repro["permission_mode"] == "readonly"
    with pytest.raises(EngineError, match="verdict"):
        engine.submit_stage_result(task["id"], "reproduced")
    engine.submit_stage_result(task["id"], "reproduced", verdict="approved")
    assert engine.claim("unqualified", ["codex"]) is None
    dev = engine.claim("server", ["codex", "server-ops"])
    assert dev["model"] == "strong-dev" and dev["permission_mode"] == "workspace-write"
    engine.submit_stage_result(task["id"], "fixed", {"branch_name": "agent/T-1", "commit_sha": "abc"})
    assert engine.claim("cue", ["cue"]) is None
    qc = engine.claim("qc", ["codex", "macos"])
    assert qc["model"] == "independent-qc" and qc["permission_mode"] == "readonly"
    engine.submit_stage_result(task["id"], "verified", verdict="approved")
    done = stack.db.get_task(task["id"])
    assert done["status"] == "in_review"
    assert [h["summary"] for h in done["stage_history"]] == ["reproduced", "fixed", "verified"]


def test_preconfirmation_rejection_blocks_then_retries_same_stage(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui"))
    first = engine.claim("cue", ["cue"])
    engine.submit_stage_result(task["id"], "cannot reproduce", verdict="changes_requested")
    rejected = stack.db.get_task(task["id"])
    assert rejected["status"] == "blocked" and rejected["current_stage"] == "qc_repro"
    assert rejected["stage_history"][0]["outcome"] == "rejected"
    retried = engine.retry_stage(task["id"], "codex")
    assert retried["current_stage"] == "qc_repro" and retried["preferred_worker_id"] is None
    second = engine.claim("browser", ["codex"])
    assert second["session_refs"]["qc_repro"]["claim_id"] != first["session_refs"]["qc_repro"]["claim_id"]
    engine.submit_stage_result(task["id"], "reproduced now", verdict="approved")
    assert stack.db.get_task(task["id"])["current_stage"] == "dev"


@pytest.mark.parametrize("human", [True, False])
def test_acceptance_rejection_returns_to_dev_and_is_bounded(stack, human):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui", bug_ui_triage={"trivial": True},
                                         acceptance_executor="human" if human else "cue", max_review_rounds=1))
    for iteration in range(2):
        dev = engine.claim("dev", ["codex"])
        assert dev["current_stage"] == "dev"
        engine.submit_stage_result(task["id"], f"fix {iteration}")
        if human:
            engine.reject_gate(task["id"], f"browser failed {iteration}", actor="admin")
        else:
            engine.claim("cue", ["cue"])
            engine.submit_stage_result(task["id"], f"browser failed {iteration}", verdict="changes_requested")
    blocked = stack.db.get_task(task["id"])
    assert blocked["status"] == "blocked" and blocked["review_round"] == 1
    assert blocked["current_stage"] == "qc_verify"
    assert len(blocked["stage_history"]) == 4


@pytest.mark.parametrize("stage", ["qc_repro", "dev", "qc_verify"])
def test_each_bug_stage_can_fail_and_be_reassigned_with_complete_history(stack, stage):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui", acceptance_executor="cue", max_retries=0))
    tid = task["id"]
    for current, worker, caps in [("qc_repro", "cue-repro", ["cue"]), ("dev", "dev", ["codex"]), ("qc_verify", "cue-verify", ["cue"])]:
        claimed = engine.claim(worker, caps)
        if current == stage:
            break
        engine.submit_stage_result(tid, f"{current} passed", {"branch_name": f"agent/{tid}", "commit_sha": "dev-sha"} if current == "dev" else {},
                                   verdict="approved" if current == "qc_repro" else None)
    frozen = copy.deepcopy(claimed["plan"])
    artifacts = copy.deepcopy(claimed["artifacts"])
    report = "完整失败报告 🧪\n" * 10000
    failed = finish_failure(engine, claimed, worker, report)
    assert failed["status"] == "failed" and failed["current_stage"] == stage
    retried = engine.retry_stage(tid, routing=StageRouteOverride(
        executor="antigravity", model="new-model", required_capabilities=["macos"],
    ))
    assert retried["plan"] == frozen and retried["artifacts"] == artifacts
    assert stage not in retried["session_refs"] and retried["preferred_worker_id"] is None
    assert retried["retry_count"] == 0 and retried["review_round"] == claimed["review_round"]
    assert engine.claim("wrong-machine", ["antigravity"]) is None
    fresh = engine.claim("new-worker", ["antigravity", "macos"])
    assert fresh["current_stage"] == stage and fresh["model"] == "new-model"
    # Old finalizers (including ones without attempt IDs) cannot affect the new run.
    for attempt in [None, claimed["session_refs"][stage]["claim_id"]]:
        engine.finalize_from_worker(tid, WorkerFinalizeRequest(worker_id=worker, stage=stage,
                                   stage_attempt_id=attempt, exit_code=0, summary="stale",
                                   session_ref={"thread_id": "old"}, artifacts={"commit_sha": "stale"}))
        assert stack.db.get_task(tid) == fresh
    engine.submit_stage_result(tid, "reassigned stage passed", verdict="approved" if stage != "dev" else None)
    history = stack.db.get_task(tid)["stage_history"]
    assert history[-2]["summary"] == report
    assert history[-2]["outcome"] == "failed"
    assert history[-1]["executor"] == "antigravity" and history[-1]["model"] == "new-model"
    assert history[-1]["summary"] == "reassigned stage passed"
    assert len(engine.db.list_tasks(limit=100)) == 1


def test_acceptance_reassignment_between_human_and_worker_is_optional(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui", bug_ui_triage={"trivial": True}, max_retries=0))
    engine.claim("dev", ["codex"])
    engine.submit_stage_result(task["id"], "fixed")
    queued = engine.retry_stage(task["id"], "cue")
    assert queued["status"] == "queued"
    cue = engine.claim("cue", ["cue"])
    failed = finish_failure(engine, cue, "cue", "quota unavailable")
    assert failed["current_stage"] == "qc_verify"
    gate = engine.retry_stage(task["id"], "human")
    assert gate["status"] == "in_review" and gate["stage_executor"] == "human"
    assert engine.claim("any", ["human", "cue"]) is None
    engine.approve_gate(task["id"], "Wally verified", actor="admin")
    assert stack.db.get_task(task["id"])["status"] == "in_review"
    assert len(stack.db.get_task(task["id"])["stage_history"]) == 3


def test_qc_requires_mcp_verdict_even_when_reassigned_to_codex(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="bug", workflow_type="bug_ui", max_retries=0,
                                         stage_overrides={"qc_repro": {"executor": "codex"}}))
    claimed = engine.claim("codex", ["codex"])
    result = engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="codex", stage="qc_repro", stage_attempt_id=claimed["session_refs"]["qc_repro"]["claim_id"],
        exit_code=0, summary="process exit without verdict",
    ))
    assert result["status"] == "failed" and result["current_stage"] == "qc_repro"
    assert result["stage_history"][0]["summary"] == "process exit without verdict"


def test_history_captures_clarification_leases_attachments_and_published_artifacts(stack):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="history", max_retries=2))
    first = engine.claim("one", ["codex"])
    engine.request_clarification(task["id"], "question")
    engine.answer_clarification(task["id"], "answer")
    second = engine.claim("one", ["codex"])
    assert second["session_refs"]["execute"]["claim_id"] != first["session_refs"]["execute"]["claim_id"]
    engine.db.update_task(task["id"], lease_expires_at=iso(now_dt() - timedelta(seconds=1)))
    engine.reclaim_expired_leases()
    third = engine.claim("one", ["codex"])
    evidence = engine.upload_attachment(task["id"], AttachmentUpload(
        filename="evidence.txt", content_base64=base64.b64encode(b"evidence").decode(),
    ))
    engine.submit_stage_result(task["id"], "full report")
    engine.finalize_from_worker(task["id"], WorkerFinalizeRequest(
        worker_id="one", stage="execute", stage_attempt_id=third["session_refs"]["execute"]["claim_id"],
        artifacts={"branch_name": "agent/T-1", "pushed": True}, session_ref={"thread_id": "session"},
    ))
    history = stack.db.get_task(task["id"])["stage_history"]
    assert [h["outcome"] for h in history] == ["blocked", "failed", "completed"]
    assert history[-1]["attachment_ids"] == [evidence["id"]]
    assert history[-1]["artifacts"]["pushed"] is True
    assert history[-1]["summary"] == "full report"


@pytest.mark.parametrize("workflow,current,executor,include_review", [
    ("simple", "execute", "codex", False),
    ("research", "research", "antigravity", False),
    ("dev_review", "review", "antigravity", False),
    ("design_first", "develop", "codex", True),
])
def test_legacy_running_tasks_migrate_and_keep_original_routing(stack, tmp_path, workflow, current, executor, include_review):
    engine = stack.engine
    task = engine.create_task(TaskCreate(title="legacy", workflow_type=workflow, include_review=include_review,
                                         model="original-model", required_capabilities=["macos"]))
    # Recreate a task row as stored by the old schema while it was running.
    refs = {current: {"worker_id": "original", "claim_id": "legacy-claim", "executor": executor}}
    if workflow == "design_first":
        refs["design_review"] = {"approved_at": "previous"}
    stack.db.update_task(task["id"], plan={}, current_stage=current, stage_executor=executor,
                         permission_mode="workspace-write" if current in {"execute", "develop"} else "readonly",
                         status="running", locked_by_worker_id="original", session_refs=refs)
    db = Database(stack.settings.db_path)
    migrated = db.get_task(task["id"])
    assert migrated["plan"]["legacy"] is True
    assert migrated["status"] == "running" and migrated["locked_by_worker_id"] == "original"
    assert migrated["session_refs"] == refs and task_stage(migrated).model == "original-model"
    from server.notifier.dispatcher import NotificationDispatcher
    restart = TaskEngine(db, stack.settings, NotificationDispatcher(db, stack.settings, stack.provider))
    result = restart.submit_stage_result(task["id"], "legacy report", verdict="approved" if current == "review" else None,
                                         attempt_id="legacy-claim")
    if workflow == "design_first":
        assert result["current_stage"] == "review" and result["stage_executor"] == "antigravity"
        assert result["model"] == "original-model"
    else:
        assert result["status"] == "in_review"
    assert result["stage_history"][-1]["summary"] == "legacy report"
    frozen = copy.deepcopy(result["plan"])
    db.close()
    again = Database(stack.settings.db_path)
    assert again.get_task(task["id"])["plan"] == frozen
    again.close()


def test_legacy_plan_rederives_permission_contract_from_current_mode_and_executor():
    task = {
        "workflow_type": "simple",
        "include_review": False,
        "current_stage": "execute",
        "stage_executor": "cue",
        "permission_mode": "readonly",
        "required_capabilities": ["cue"],
        "session_refs": {},
        "stage_routes": {},
        "model": None,
        "effort": None,
    }

    plan = legacy_plan(task)
    task["plan"] = plan
    stage = task_stage(task)
    expected = {"task.claim", "task.submit", "code.read", "project.view"}
    assert set(plan["stages"][0]["required_permissions"]) == expected
    assert set(stage.required_permissions) == expected
    assert set(stage.session_permissions_max) == expected
    assert stage.permission_contract_status == "legacy_inferred"
    assert plan["legacy_permission_contracts"]["execute"]["status"] == "legacy_inferred"


def test_legacy_plan_applies_route_before_inferring_write_permissions_without_push():
    task = {
        "workflow_type": "simple",
        "include_review": False,
        "current_stage": "execute",
        "stage_executor": "codex",
        "permission_mode": "workspace-write",
        "required_capabilities": [],
        "session_refs": {},
        "stage_routes": {"execute": {"executor": "cue"}},
        "model": None,
        "effort": None,
    }

    stage = task_stage({**task, "plan": {}})
    assert stage.default_executor == "cue"
    assert "code.write" in stage.required_permissions
    assert "code.push" not in stage.required_permissions
    assert stage.session_permissions_max == stage.required_permissions


def test_legacy_plan_marks_unknown_permission_mode_for_review():
    task = {
        "workflow_type": "simple",
        "include_review": False,
        "current_stage": "execute",
        "stage_executor": "cue",
        "permission_mode": None,
        "required_capabilities": [],
        "session_refs": {},
        "stage_routes": {},
        "model": None,
        "effort": None,
    }

    stage = task_stage({**task, "plan": {}})
    assert stage.permission_contract_status == "needs_review"
    assert stage.default_permission == "workspace-write"
    assert "code.write" in stage.required_permissions
    assert "code.push" not in stage.required_permissions


def test_legacy_plan_marks_missing_current_executor_for_review():
    task = {
        "workflow_type": "simple",
        "include_review": False,
        "current_stage": "execute",
        "stage_executor": None,
        "permission_mode": "readonly",
        "required_capabilities": [],
        "session_refs": {},
        "stage_routes": {},
        "model": None,
        "effort": None,
    }

    stage = task_stage({**task, "plan": {}})
    assert stage.permission_contract_status == "needs_review"
