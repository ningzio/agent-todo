from __future__ import annotations

import base64
from contextlib import contextmanager
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from server.config import Settings
from server.db import iso, now_dt
from server.engine import EngineError
from server.main import create_app
from shared.requirement_graph import RequirementNodeSpec, graph_attempt_branch
from shared.models import AttachmentUpload, TaskCreate, WorkerHeartbeatRequest


ADMIN = {"Authorization": "Bearer adm"}
WORKER = {"Authorization": "Bearer work-tok"}
MCP_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}


@contextmanager
def _client(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        yield app, client


def _muse_call(client, tool: str, arguments: dict):
    response = client.post(
        "/mcp/muse",
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        },
        headers={**MCP_HEADERS, "Authorization": "Bearer muse-tok"},
    )
    assert response.status_code == 200, response.text
    return response.json()["result"]


def _create_canary_task(client) -> str:
    response = client.post("/api/ui/tasks", headers=ADMIN, json={
        "title": "[CANARY] T-588 read-only Requirement graph check",
        "description": (
            "Run a no-op read-only canary. Echo this task ID and its mapped template key. "
            "Do not modify any repository, task data, or external system."
        ),
        "acceptance_criteria": "Return the task ID and mapped template key only.",
        "workflow_type": "research",
        "stage_executor": "codex",
        "repo": "agent-todo",
        "draft": True,
        "notify_policy": "immediate",
        "required_capabilities": [],
    })
    assert response.status_code == 200, response.text
    task = response.json()
    assert task["status"] == "draft"
    return task["id"]


def _enable_canary(settings: Settings, task_id: str) -> None:
    # Runtime settings are immutable in production and loaded from the service
    # environment. Assignment here models the Wally-controlled test deployment.
    settings.requirement_graph_canary_enabled = True
    settings.requirement_graph_canary_task_id = task_id
    settings.requirement_graph_canary_recipient = "wally@example.test"


def test_requirement_graph_shadow_preview_is_pure_and_reports_template_parity(settings):
    with _client(settings) as (app, client):
        task = app.state.engine.create_task(TaskCreate(
            title="legacy design review task",
            workflow_type="dev_review",
            draft=False,
        ))
        before = app.state.db.get_task(task["id"])
        event_count = app.state.db.count_events(task["id"])
        graph_row_count = app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task["id"],),
        )["n"]

        preview_response = client.get(
            f"/api/admin/tasks/{task['id']}/requirement-graph/shadow",
            headers=ADMIN,
        )

        assert preview_response.status_code == 200, preview_response.text
        preview = preview_response.json()
        assert preview["workflow_type"] == "dev_review"
        assert preview["template_key"] == "feature"
        assert preview["template_revision"] == 1
        assert preview["parity_ok"] is True
        assert preview["read_only"] is True
        assert preview["persisted"] is False
        assert app.state.db.get_task(task["id"]) == before
        assert app.state.db.count_events(task["id"]) == event_count
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task["id"],),
        )["n"] == graph_row_count == 0

        app.state.settings.requirement_graph_shadow_enabled = False
        disabled = client.get(
            f"/api/admin/tasks/{task['id']}/requirement-graph/shadow",
            headers=ADMIN,
        )
        assert disabled.status_code == 400


def test_default_shadow_mode_blocks_graph_writes_and_keeps_legacy_claim_path(settings):
    assert settings.requirement_graph_shadow_enabled is True
    assert settings.requirement_graph_canary_enabled is False
    with _client(settings) as (app, client):
        task = app.state.engine.create_task(TaskCreate(
            title="[CANARY] T-588 disabled-by-default check",
            description="A no-op read-only canary. Do not modify repository or task data.",
            acceptance_criteria="Return the task ID only.",
            workflow_type="research",
            stage_executor="codex",
            repo="agent-todo",
            draft=True,
        ))
        blocked = _muse_call(client, "create_requirement_graph_draft", {
            "task_id": task["id"],
        })
        assert blocked["isError"] is True
        assert blocked["structuredContent"]["error"]["code"] == "graph_rollout_disabled"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task["id"],),
        )["n"] == 0

        approved = app.state.engine.approve_proposal(task["id"], {}, actor="admin")
        assert approved["status"] == "queued"
        app.state.engine.heartbeat(WorkerHeartbeatRequest(
            worker_id="osaka-a1-01",
            name="Osaka Codex canary",
            capabilities=["codex", "linux", "server-ops"],
            max_concurrency=1,
        ))
        legacy_claim = app.state.engine.claim(
            "osaka-a1-01", ["codex", "linux", "server-ops"],
            available_executors=["codex"],
        )
        assert legacy_claim["id"] == task["id"]


def test_muse_can_plan_custom_graph_before_approval_and_unlock_dependencies(settings):
    settings.requirement_graph_default_routing_enabled = True
    with _client(settings) as (app, client):
        task = app.state.engine.create_task(TaskCreate(
            title="custom design approval development and verification plan",
            description="Implement the approved design and verify the result.",
            acceptance_criteria="The planned nodes complete in dependency order.",
            workflow_type="design_first",
            repo="agent-todo",
            required_capabilities=["server-ops"],
            draft=True,
        ))

        created = _muse_call(client, "create_requirement_graph_draft", {
            "task_id": task["id"],
        })
        assert created["isError"] is not True, created
        draft = created["structuredContent"]
        assert draft["task_status"] == "draft"
        assert draft["active"] is False
        assert draft["revision"] == 0
        assert draft["graph"]["requirements"][0]["manifest"]["source"] == "orchestrator_plan"

        write_permissions = [
            "task.claim", "task.submit", "code.read", "code.write", "project.view",
        ]
        node_specs = [
            {
                "node_key": "design",
                "instruction": "Prepare the implementation design.",
                "code_input": "none",
                "acceptance": "The design is ready for human review.",
                "kind": "agent",
                "permission_mode": "workspace-write",
                "required_permissions": write_permissions,
                "session_permissions_max": write_permissions,
                "required_capabilities": ["server-ops"],
                "require_verdict": True,
                "on_reject": "needs_human",
            },
            {
                "node_key": "design_review",
                "instruction": "Review and approve the design.",
                "acceptance": "A human has approved the design.",
                "kind": "approval",
                "execution_mode": "interactive",
                "depends_on": ["design"],
                "permission_mode": "readonly",
                "required_permissions": ["task.review", "project.view"],
                "session_permissions_max": ["task.review", "project.view"],
                "required_gate": True,
            },
            {
                "node_key": "development",
                "instruction": "Implement the approved design.",
                "acceptance": "The implementation is complete.",
                "kind": "agent",
                "depends_on": ["design_review"],
                "permission_mode": "workspace-write",
                "required_permissions": write_permissions,
                "session_permissions_max": write_permissions,
                "required_capabilities": ["server-ops"],
                "require_code_delivery": True,
            },
            {
                "node_key": "verification",
                "instruction": "Verify the implementation.",
                "acceptance": "The implementation is verified.",
                "kind": "agent",
                "depends_on": ["development"],
                "permission_mode": "workspace-write",
                "required_permissions": write_permissions,
                "session_permissions_max": write_permissions,
                "required_capabilities": ["server-ops"],
                "require_code_delivery": True,
            },
        ]
        edited = _muse_call(client, "edit_requirement_graph_draft", {
            "task_id": task["id"],
            "expected_revision": 0,
            "nodes": node_specs,
        })
        assert edited["isError"] is not True, edited
        planned = edited["structuredContent"]
        assert planned["revision"] == 1
        by_key = {node["node_key"]: node for node in planned["graph"]["nodes"]}
        assert set(by_key) == {"design", "design_review", "development", "verification"}
        assert by_key["design"]["require_verdict"] is True
        assert by_key["design"]["on_reject"] == "needs_human"
        assert by_key["design_review"]["required_gate"] is True
        assert by_key["verification"]["require_code_delivery"] is True

        approved = _muse_call(client, "approve_proposal", {"task_id": task["id"]})
        assert approved["isError"] is not True, approved
        still_draft = _muse_call(client, "get_requirement_graph_state", {
            "task_id": task["id"],
        })["structuredContent"]
        assert still_draft["task_status"] == "queued"
        assert still_draft["active"] is False
        assert still_draft["root_status"] == "draft"

        app.state.engine.heartbeat(WorkerHeartbeatRequest(
            worker_id="osaka-a1-01",
            name="Osaka Codex",
            capabilities=["codex", "linux", "server-ops"],
            max_concurrency=1,
        ))
        assert app.state.engine.claim(
            "osaka-a1-01", ["codex", "linux", "server-ops"],
            available_executors=["codex"],
        ) is None
        with pytest.raises(EngineError) as unsealed:
            app.state.engine.claim_requirement_graph_node(
                task["id"], by_key["design"]["node_id"],
                "osaka-a1-01", executor="codex",
            )
        assert unsealed.value.code == "graph_not_active"

        sealed_result = _muse_call(client, "seal_requirement_graph", {
            "task_id": task["id"],
            "expected_revision": 1,
        })
        assert sealed_result["isError"] is not True, sealed_result
        sealed = sealed_result["structuredContent"]
        assert sealed["active"] is True
        by_key = {node["node_key"]: node for node in sealed["graph"]["nodes"]}
        assert by_key["design"]["status"] == "ready"
        assert by_key["design_review"]["status"] == "pending"
        assert by_key["development"]["status"] == "pending"
        assert by_key["verification"]["status"] == "pending"

        design = by_key["design"]
        design_claim = app.state.engine.claim_requirement_graph_node(
            task["id"], design["node_id"], "osaka-a1-01", executor="codex",
        )
        app.state.engine.finish_requirement_graph_node(
            task["id"], design["node_id"], design_claim["attempt_id"],
            design_claim["fence"], "osaka-a1-01",
            "Design is ready.\nAgentTodo acceptance: satisfied",
            verdict="approved",
        )
        approval = by_key["design_review"]
        assert app.state.db.query_one(
            "SELECT status FROM nodes WHERE node_id=?", (approval["node_id"],),
        )["status"] == "in_review"
        assert app.state.db.query_one(
            "SELECT status FROM nodes WHERE node_id=?", (by_key["development"]["node_id"],),
        )["status"] == "pending"

        decision = client.post(
            f"/api/ui/tasks/{task['id']}/nodes/{approval['node_id']}/approve",
            headers=ADMIN,
            json={"note": "Design approved"},
        )
        assert decision.status_code == 200, decision.text
        development = by_key["development"]
        development_claim = app.state.engine.claim_requirement_graph_node(
            task["id"], development["node_id"], "osaka-a1-01", executor="codex",
        )
        app.state.engine.finish_requirement_graph_node(
            task["id"], development["node_id"], development_claim["attempt_id"],
            development_claim["fence"], "osaka-a1-01",
            "Implementation is complete.\nAgentTodo acceptance: satisfied",
            session_ref={
                "published_branch": graph_attempt_branch(
                    task["id"], development["node_id"], development_claim["attempt_id"],
                ),
                "commit_sha": "a" * 40,
            },
        )
        assert app.state.db.query_one(
            "SELECT status FROM nodes WHERE node_id=?", (by_key["verification"]["node_id"],),
        )["status"] == "ready"

        # Read-only research remains legacy, and an unplanned simple proposal
        # still receives the existing default one-Node route on approval.
        research = app.state.engine.create_task(TaskCreate(
            title="ordinary read-only research proposal",
            workflow_type="research",
            stage_executor="codex",
            draft=True,
        ))
        research_graph = _muse_call(client, "create_requirement_graph_draft", {
            "task_id": research["id"],
        })
        assert research_graph["isError"] is True
        assert research_graph["structuredContent"]["error"]["code"] == "graph_rollout_disabled"
        app.state.engine.approve_proposal(research["id"])
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (research["id"],),
        )["n"] == 0

        unplanned = app.state.engine.create_task(TaskCreate(
            title="unplanned default route proposal",
            workflow_type="simple",
            repo="agent-todo",
            required_capabilities=["server-ops"],
            draft=True,
        ))
        app.state.engine.approve_proposal(unplanned["id"])
        default_state = app.state.engine.get_requirement_graph_state(unplanned["id"])
        assert default_state["active"] is True
        assert len(default_state["graph"]["nodes"]) == 1
        assert default_state["graph"]["nodes"][0]["node_key"] == "execute"


@pytest.mark.parametrize("legacy", [False, True], ids=["new-completion", "recover-held-attempt"])
def test_required_delivery_reaches_checkout_across_dot_verdict(settings, legacy, monkeypatch):
    settings.dot_enabled = True
    with _client(settings) as (app, client):
        engine = app.state.engine
        engine.register_dot_node()
        engine.grant_dot_project("agent-todo")
        engine.dot.subscribe("dot", "dot", "agent-todo", "task.assigned",
                             iso(now_dt() + timedelta(hours=1)))
        for worker, capabilities in [
            ("osaka-a1-01", ["codex", "linux", "server-ops"]), ("mac-local", ["cue", "macos"]),
        ]:
            engine.heartbeat(WorkerHeartbeatRequest(
                worker_id=worker, name=worker, capabilities=capabilities, max_concurrency=1,
            ))
        tid = engine.create_task(TaskCreate(
            title="Serial delivery with readonly review", repo="agent-todo", draft=True,
        ))["id"]
        engine.create_requirement_graph_draft(tid)
        read = ["task.claim", "task.submit", "code.read", "project.view"]
        write = [*read, "code.write"]
        plan = engine.edit_requirement_graph_draft(tid, 0, [
            dict(node_key="write_marker", permission_mode="workspace-write",
                 required_permissions=write, required_capabilities=["server-ops"],
                 require_code_delivery=True, acceptance="Attach evidence of the change."),
            dict(node_key="dot_review", depends_on=["write_marker"], require_verdict=True,
                 required_permissions=read, required_capabilities=["dot"],
                 legacy_stage_config={"default_executor": "dot"}, workspace_policy="none",
                 code_input="none"),
            dict(node_key="codex_test", depends_on=["dot_review"], permission_mode="workspace-write",
                 required_permissions=write, required_capabilities=["server-ops"],
                 workspace_policy="isolated_checkout", code_input={"from_node": "write_marker"}),
            dict(node_key="cue_qc", depends_on=["codex_test"], required_permissions=read,
                 required_capabilities=["cue"], legacy_stage_config={"default_executor": "cue"},
                 workspace_policy="none", code_input="none"),
        ])
        ids = {n["node_key"]: n["node_id"] for n in plan["graph"]["nodes"]}
        engine.approve_proposal(tid)
        engine.seal_requirement_graph(tid, 1)
        writer = engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
        assert writer["node_id"] == ids["write_marker"]
        args = (tid, writer["node_id"], writer["attempt_id"], writer["fence"], "osaka-a1-01")
        engine.upload_requirement_graph_node_evidence(*args, AttachmentUpload(
            filename="change.txt", content_base64=base64.b64encode(b"marker added").decode(),
        ))
        sha = "a" * 40
        branch = graph_attempt_branch(*args[:3])
        report = dict(exit_code=0, summary="Published the marker.\nAgentTodo acceptance: satisfied",
                      session_ref={"published_branch": branch, "commit_sha": sha, "changed_files": ["marker"]})
        with monkeypatch.context() as patch:
            if legacy:
                # Before the upgrade, completion saved the attempt but never registered proof.
                patch.setattr(engine, "_register_graph_delivery_locked", lambda *a, **kw: None)
            result = engine.report_requirement_graph_node_result(*args, **report)
        if legacy:
            from server.requirement_graph_schema import initialize_requirement_graph_schema

            assert result["node_status"] == "in_review"
            before = engine.get_requirement_graph_state(tid)["graph"]
            assert before["deliverables"] == []
            with app.state.db.transaction() as conn:
                conn.execute("ALTER TABLE deliverables DROP COLUMN code_attempt_id")
                initialize_requirement_graph_schema(conn)
                initialize_requirement_graph_schema(conn)
            assert engine.prepare_dot_dispatches() == 0
            recover = "recover_requirement_graph_delivery"
            target = dict(task_id=tid, node_id=writer["node_id"], attempt_id=writer["attempt_id"])
            stale = _muse_call(client, recover, {**target, "attempt_id": "superseded"})
            assert stale["structuredContent"]["error"]["code"] == "stale_attempt"
            assert _muse_call(client, recover, {**target, "commit_sha": sha})["isError"]
            assert engine.get_requirement_graph_state(tid)["graph"] == before
            response = _muse_call(client, recover, target)
            assert not response["isError"], response
            result = response["structuredContent"]
            assert _muse_call(client, recover, target)["structuredContent"]["idempotent_replay"]
            after = engine.get_requirement_graph_state(tid)["graph"]
            for key in ("attempt_history", "artifacts", "result_summaries"):
                assert after[key] == before[key]

        assert result["node_status"] == "succeeded"
        assert result["unlocked_nodes"] == 1
        assert engine.report_requirement_graph_node_result(*args, **report)["idempotent_replay"]
        state = engine.get_requirement_graph_state(tid)
        assert state["root_status"] == state["task_status"] == "running"
        assert [n["node_key"] for n in engine.list_ready_requirement_nodes(tid)] == ["dot_review"]
        delivery, = state["graph"]["deliverables"]
        assert delivery["status"] == "satisfied" and delivery["required"]
        assert delivery["node_id"] == writer["node_id"]
        assert delivery["code_delivery"] == {
            "repo": "agent-todo", "node_id": writer["node_id"], "attempt_id": writer["attempt_id"],
            "fence": writer["fence"], "branch_name": branch, "commit_sha": sha,
        }
        with pytest.raises(EngineError):
            engine.accept_requirement_graph(tid, actor="admin")
        assert engine.prepare_dot_dispatches() == 1
        dispatch = engine.dot.latest_dispatch(tid)["dispatch_id"]
        fetched = engine.claim_for_push_node(tid, dispatch, "dot")
        assert fetched["graph_node_id"] == ids["dot_review"]
        assert engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"]) is None
        review = engine.submit_dot_result(tid, dispatch, "dot", "Reviewed.", verdict="approved")
        assert review["node_status"] == "succeeded"
        check = engine.claim_next_requirement_graph_node("osaka-a1-01", available_executors=["codex"])
        assert check["node_id"] == ids["codex_test"]
        assert check["upstream_artifacts"] == [delivery["code_delivery"]]
        engine.finish_requirement_graph_node(
            tid, check["node_id"], check["attempt_id"], check["fence"], "osaka-a1-01",
            "Checked the marker.", session_ref={"observed_head": sha},
        )
        cue = engine.claim_next_requirement_graph_node("mac-local", available_executors=["cue"])
        assert cue["node_id"] == ids["cue_qc"]
        engine.finish_requirement_graph_node(
            tid, cue["node_id"], cue["attempt_id"], cue["fence"], "mac-local", "QC passed.",
        )
        state = engine.get_requirement_graph_state(tid)
        stored = next(a for a in state["graph"]["attempt_history"] if a["attempt_id"] == check["attempt_id"])
        assert stored["session_ref"]["upstream_artifacts"] == [delivery["code_delivery"]]
        assert state["root_acceptance"]["awaiting_human_acceptance"]
        assert state["task_status"] == "in_review"
        assert app.state.db.get_task(tid)["pr_state"] == "none"
        with pytest.raises(EngineError):
            engine.complete_task(tid, actor="muse")


def test_custom_graph_routes_cue_and_dot_readonly_nodes(settings):
    settings.requirement_graph_default_routing_enabled = True
    settings.dot_enabled = True
    settings.dot_mcp_token = "dot-tok"
    with _client(settings) as (app, client):
        permissions = ["task.claim", "task.submit", "code.read", "project.view"]

        write_permissions = [
            "task.claim", "task.submit", "code.read", "code.write", "project.view",
        ]

        def custom_task(
            title: str, executor: str, *, permission_mode: str = "readonly",
            node_permissions: list[str] | None = None,
            acceptance: str = "The QC report is complete.", seal: bool = True,
        ):
            task = app.state.engine.create_task(TaskCreate(
                title=title,
                description="Run the readonly QC step.",
                acceptance_criteria=acceptance,
                workflow_type="simple",
                repo="agent-todo",
                required_capabilities=["server-ops"],
                draft=True,
            ))
            app.state.engine.create_requirement_graph_draft(task["id"])
            edited = app.state.engine.edit_requirement_graph_draft(
                task["id"],
                0,
                [RequirementNodeSpec(
                    node_key="qc",
                    instruction="Run the readonly QC step.",
                    acceptance=acceptance,
                    permission_mode=permission_mode,
                    required_permissions=node_permissions or permissions,
                    required_capabilities=[executor],
                    session_permissions_max=node_permissions or permissions,
                    legacy_stage_config={"default_executor": executor},
                )],
            )
            app.state.engine.approve_proposal(task["id"])
            if seal:
                app.state.engine.seal_requirement_graph(task["id"], 1)
            return task, edited["graph"]["nodes"][0]

        cue_task, cue_node = custom_task("Cue graph QC", "cue")
        app.state.engine.heartbeat(WorkerHeartbeatRequest(
            worker_id="mac-local",
            name="Cue browser QC",
            capabilities=["cue", "macos", "local-dev"],
            max_concurrency=1,
        ))
        cue_candidates = app.state.engine.graph_authorized_candidates(
            cue_task["id"], cue_node["node_id"], executor="cue",
        )
        assert cue_candidates[0]["agent_id"] == "cue"
        assert cue_candidates[0]["worker_id"] == "mac-local"
        assert set(cue_candidates[0]["permissions"]) == set(permissions)
        cue_claim = app.state.engine.claim_next_requirement_graph_node(
            "mac-local", available_executors=["cue"],
        )
        assert cue_claim["task_id"] == cue_task["id"]
        assert cue_claim["node_id"] == cue_node["node_id"]
        proof = app.state.engine.upload_attachment(
            cue_task["id"],
            AttachmentUpload(
                filename="qc.txt", media_type="text/plain",
                content_base64=base64.b64encode(b"Cue checked the rendered page.").decode(),
            ),
            attempt_id=cue_claim["attempt_id"],
        )
        assert proof["node_id"] == cue_node["node_id"]
        assert proof["attempt_id"] == cue_claim["attempt_id"]
        app.state.engine.finish_requirement_graph_node(
            cue_task["id"], cue_node["node_id"], cue_claim["attempt_id"],
            cue_claim["fence"], "mac-local",
            "Cue browser QC complete.\nAgentTodo acceptance: satisfied",
        )
        assert app.state.engine.get_requirement_graph_state(cue_task["id"])["graph"]["nodes"][0]["status"] == "succeeded"
        cue_after = app.state.db.get_task(cue_task["id"])
        assert cue_after["status"] == "in_review"
        assert cue_after["needs_human"] is True

        dot_task, dot_node = custom_task(
            "Dot graph review", "dot", acceptance="The readonly QC review is complete.", seal=False,
        )
        app.state.engine.register_dot_node()
        dry_run = app.state.engine.dry_run_requirement_graph_reachability
        assert dry_run(dot_task["id"])["ok"] is False
        app.state.engine.grant_dot_project("agent-todo")
        offline = dry_run(dot_task["id"])
        assert offline["ok"] is True
        assert offline["temporarily_unavailable_nodes"][0]["node_id"] == dot_node["node_id"]
        app.state.engine.dot.subscribe(
            "dot", "dot", "agent-todo", "task.assigned",
            iso(now_dt() + timedelta(hours=1)),
        )
        online = dry_run(dot_task["id"])
        assert online["reachable"] is True
        assert online["nodes"][0]["candidates"][0]["worker_id"] == settings.dot_worker_id
        assert app.state.engine.dot.latest_dispatch(dot_task["id"]) is None
        app.state.engine.seal_requirement_graph(dot_task["id"], 1)
        assert app.state.engine.prepare_dot_dispatches() == 1
        dispatch = app.state.engine.dot.latest_dispatch(dot_task["id"])
        assert dispatch["node_id"] == dot_node["node_id"]
        fetched = app.state.engine.claim_for_push_node(
            dot_task["id"], dispatch["dispatch_id"], "dot",
        )
        assert fetched["graph_node_id"] == dot_node["node_id"]
        assert fetched["graph_fence"] == 1
        assert app.state.engine.report_requirement_graph_progress(
            dot_task["id"], dot_node["node_id"], fetched["graph_attempt_id"],
            fetched["graph_fence"], settings.dot_worker_id, "Review started.",
            actor="dot:dot", allow_push_node=True,
        )
        assert app.state.engine.touch_activity_lease(
            dot_task["id"], dispatch["dispatch_id"], "dot",
        )["status"] == "running"
        submitted = app.state.engine.submit_dot_result(
            dot_task["id"], dispatch["dispatch_id"], "dot",
            "Dot readonly review complete.\nAgentTodo acceptance: satisfied",
        )
        assert submitted["ok"] is True
        state = app.state.engine.get_requirement_graph_state(dot_task["id"])
        assert state["graph"]["nodes"][0]["status"] == "succeeded"
        dot_after = app.state.db.get_task(dot_task["id"])
        assert dot_after["status"] == "in_review"
        assert dot_after["needs_human"] is True

        # A text-only reply cannot satisfy an explicit attachment requirement.
        report_task, _ = custom_task("Dot QC report", "dot")
        assert app.state.engine.prepare_dot_dispatches() == 1
        report_dispatch = app.state.engine.dot.latest_dispatch(report_task["id"])
        report_args = (report_task["id"], report_dispatch["dispatch_id"], "dot")
        app.state.engine.claim_for_push_node(*report_args)
        held = app.state.engine.submit_dot_result(
            *report_args, "QC complete.\nAgentTodo acceptance: satisfied",
        )
        assert held["node_status"] == "in_review"
        assert not app.state.engine.list_attachments(report_task["id"])

        clarify_task, clarify_node = custom_task("Dot graph clarification", "dot")
        assert app.state.engine.prepare_dot_dispatches() == 1
        clarify_dispatch = app.state.engine.dot.latest_dispatch(clarify_task["id"])
        clarify_claim = app.state.engine.claim_for_push_node(
            clarify_task["id"], clarify_dispatch["dispatch_id"], "dot",
        )
        assert clarify_claim["graph_node_id"] == clarify_node["node_id"]
        clarified = app.state.engine.clarify_from_dot(
            clarify_task["id"], clarify_dispatch["dispatch_id"], "dot",
            "Please confirm the expected UI state before completing QC.",
        )
        assert clarified["ok"] is True
        clarify_state = app.state.engine.get_requirement_graph_state(clarify_task["id"])
        assert clarify_state["graph"]["nodes"][0]["status"] == "in_review"
        assert app.state.db.get_task(clarify_task["id"])["needs_human"] is True

        blocked_write_task, _ = custom_task(
            "Dot cannot claim a graph writer", "dot",
            permission_mode="workspace-write", node_permissions=write_permissions, seal=False,
        )
        with pytest.raises(EngineError) as blocked_write:
            app.state.engine.seal_requirement_graph(blocked_write_task["id"], 1)
        assert blocked_write.value.code == "graph_reachability_conflict"
        assert not app.state.engine.get_requirement_graph_state(blocked_write_task["id"])["active"]
        assert app.state.engine.prepare_dot_dispatches() == 0
        assert app.state.engine.dot.latest_dispatch(blocked_write_task["id"]) is None


def test_canary_runs_through_muse_worker_and_human_acceptance_with_isolated_email(settings):
    with _client(settings) as (app, client):
        task_id = _create_canary_task(client)
        _enable_canary(app.state.settings, task_id)

        # The preview is available before creating any persistent graph rows.
        shadow = client.get(
            f"/api/admin/tasks/{task_id}/requirement-graph/shadow",
            headers=ADMIN,
        )
        assert shadow.status_code == 200, shadow.text
        assert shadow.json()["template_key"] == "research"
        assert shadow.json()["parity_ok"] is True

        draft_result = _muse_call(client, "create_requirement_graph_draft", {"task_id": task_id})
        assert draft_result["isError"] is not True, draft_result
        draft = draft_result["structuredContent"]
        assert draft["active"] is False
        assert draft["task_status"] == "draft"
        assert draft["graph"]["requirements"][0]["template_key"] == "research"
        assert len(draft["graph"]["nodes"]) == 1
        assert draft["graph"]["nodes"][0]["permission_mode"] == "readonly"

        approved = client.post(f"/api/ui/tasks/{task_id}/approve", headers=ADMIN, json={})
        assert approved.status_code == 200, approved.text
        sealed_result = _muse_call(client, "seal_requirement_graph", {
            "task_id": task_id,
            "expected_revision": 0,
        })
        assert sealed_result["isError"] is not True, sealed_result
        sealed = sealed_result["structuredContent"]
        assert sealed["active"] is True
        node = sealed["graph"]["nodes"][0]

        heartbeat = client.post("/api/workers/heartbeat", headers=WORKER, json={
            "worker_id": "osaka-a1-01",
            "name": "Osaka Codex canary",
            "capabilities": ["codex", "linux", "server-ops"],
            "max_concurrency": 1,
        })
        assert heartbeat.status_code == 200, heartbeat.text
        claim_response = client.post("/api/workers/requirement-graph/claim", headers=WORKER, json={
            "worker_id": "osaka-a1-01",
            "available_executors": ["codex"],
        })
        assert claim_response.status_code == 200, claim_response.text
        claim = claim_response.json()["claim"]
        assert claim["task_id"] == task_id
        assert claim["node_id"] == node["node_id"]
        assert claim["permission_mode"] == "readonly"

        result_payload = {
            "worker_id": "osaka-a1-01",
            "attempt_id": claim["attempt_id"],
            "fence": claim["fence"],
            "exit_code": 0,
            "summary": (
                f"CANARY task={task_id} template=research read-only no-op\n"
                "AgentTodo acceptance: satisfied"
            ),
            "session_ref": {
                "executor": "codex",
                "thread_id": "codex-session-for-result-retry-test",
            },
        }
        result_url = (
            f"/api/workers/tasks/{task_id}/nodes/{node['node_id']}/result"
        )
        incomplete_payload = {**result_payload}
        incomplete_payload.pop("attempt_id")
        incomplete = client.post(result_url, headers=WORKER, json=incomplete_payload)
        assert incomplete.status_code == 422
        assert isinstance(incomplete.json().get("detail"), list)

        invalid_payload = {**result_payload, "verdict": "approved"}
        invalid = client.post(result_url, headers=WORKER, json=invalid_payload)
        assert invalid.status_code == 400
        assert invalid.json()["error"]["code"] == "invalid_arguments"

        result_response = client.post(
            result_url,
            headers=WORKER,
            json=result_payload,
        )
        assert result_response.status_code == 200, result_response.text
        assert result_response.json()["root_status"] == "awaiting_acceptance"
        assert result_response.json()["task_status"] == "in_review"

        # The worker retries a result when a response is lost. An exact replay
        # must acknowledge the already committed result without creating rows.
        replay = client.post(result_url, headers=WORKER, json=result_payload)
        assert replay.status_code == 200, replay.text
        assert replay.json()["idempotent_replay"] is True
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM result_summaries WHERE task_id=?", (task_id,),
        )["n"] == 1
        conflicting_payload = {**result_payload, "summary": "different result"}
        conflict = client.post(result_url, headers=WORKER, json=conflicting_payload)
        assert conflict.status_code == 400
        assert conflict.json()["error"]["code"] == "result_conflict"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM result_summaries WHERE task_id=?", (task_id,),
        )["n"] == 1

        outbox = app.state.db.query_one(
            "SELECT recipient,subject,body,status FROM notifications_outbox WHERE task_id=?",
            (task_id,),
        )
        assert outbox["recipient"] == "wally@example.test"
        assert f"[{task_id}]" in outbox["subject"]

        accepted = client.post(
            f"/api/ui/tasks/{task_id}/complete", headers=ADMIN, json={"note": "canary accepted"},
        )
        assert accepted.status_code == 200, accepted.text
        final_state = _muse_call(client, "get_requirement_graph_state", {"task_id": task_id})
        assert final_state["structuredContent"]["task_status"] == "done"
        assert final_state["structuredContent"]["root_acceptance"]["accepted"] is True
        task = app.state.db.get_task(task_id)
        assert task["repo"] == "agent-todo"
        assert task["status"] == "done"


def test_graph_result_internal_failure_is_structured_and_logs_attempt_context(
    settings, caplog, monkeypatch,
):
    with _client(settings) as (app, client):
        task_id = "T-602-error-test"
        node_id = f"node:{task_id}:research"
        attempt_id = "attempt-602-error-test"

        def fail_result(*args, **kwargs):
            raise RuntimeError("synthetic database failure")

        monkeypatch.setattr(app.state.engine, "report_requirement_graph_node_result", fail_result)
        caplog.set_level("ERROR", logger="agent_todo")
        response = client.post(
            f"/api/workers/tasks/{task_id}/nodes/{node_id}/result",
            headers=WORKER,
            json={
                "worker_id": "osaka-a1-01",
                "attempt_id": attempt_id,
                "fence": 1,
                "exit_code": 1,
                "summary": "safe test summary",
                "session_ref": {"executor": "codex"},
            },
        )

        assert response.status_code == 500
        assert response.json()["error"]["code"] == "graph_result_failed"
        assert "synthetic database failure" not in response.text
        assert task_id in caplog.text
        assert node_id in caplog.text
        assert attempt_id in caplog.text


def test_canary_kill_switch_leaves_legacy_tasks_claimable_and_cancels_only_canary(settings):
    with _client(settings) as (app, client):
        canary_task_id = _create_canary_task(client)
        _enable_canary(app.state.settings, canary_task_id)
        draft_result = _muse_call(client, "create_requirement_graph_draft", {
            "task_id": canary_task_id,
        })
        assert draft_result["isError"] is not True, draft_result
        assert client.post(
            f"/api/ui/tasks/{canary_task_id}/approve", headers=ADMIN, json={},
        ).status_code == 200
        sealed_result = _muse_call(client, "seal_requirement_graph", {
            "task_id": canary_task_id,
            "expected_revision": 0,
        })
        assert sealed_result["isError"] is not True, sealed_result

        legacy_task = app.state.engine.create_task(TaskCreate(
            title="legacy path remains available",
            workflow_type="simple",
            stage_executor="codex",
            required_capabilities=["server-ops"],
        ))
        app.state.engine.heartbeat(WorkerHeartbeatRequest(
            worker_id="osaka-a1-01",
            name="Osaka Codex canary",
            capabilities=["codex", "linux", "server-ops"],
            max_concurrency=2,
        ))

        # One switch stops graph claims for the allowlisted task. Legacy tasks
        # have no Requirement rows and continue through the old claim path.
        app.state.settings.requirement_graph_canary_enabled = False
        assert app.state.engine.claim_next_requirement_graph_node(
            "osaka-a1-01", available_executors=["codex"],
        ) is None
        legacy_claim = app.state.engine.claim(
            "osaka-a1-01", ["codex", "linux", "server-ops"],
            available_executors=["codex"],
        )
        assert legacy_claim["id"] == legacy_task["id"]
        assert legacy_claim["id"] != canary_task_id

        # A running/active canary remains under TaskEngine ownership and is
        # cancelled through its existing guarded transition, preserving graph history.
        cancelled = app.state.engine.cancel_task(
            canary_task_id, "T-588 canary rollback", actor="admin",
        )
        assert cancelled["status"] == "cancelled"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (canary_task_id,),
        )["n"] == 1


def test_canary_rejects_other_tasks_and_mutating_graph_edits(settings):
    with _client(settings) as (app, client):
        task_id = _create_canary_task(client)
        _enable_canary(app.state.settings, task_id)
        other_task = app.state.engine.create_task(TaskCreate(
            title="ordinary research task",
            workflow_type="research",
            stage_executor="codex",
        ))
        rejected = _muse_call(client, "create_requirement_graph_draft", {
            "task_id": other_task["id"],
        })
        assert rejected["isError"] is True
        assert rejected["structuredContent"]["error"]["code"] == "graph_canary_not_allowed"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (other_task["id"],),
        )["n"] == 0

        draft_result = _muse_call(client, "create_requirement_graph_draft", {"task_id": task_id})
        assert draft_result["isError"] is not True, draft_result
        edited = _muse_call(client, "edit_requirement_graph_draft", {
            "task_id": task_id,
            "expected_revision": 0,
            "nodes": [{
                "node_key": "research",
                "instruction": "write to a repository",
                "acceptance": "done",
                "permission_mode": "workspace-write",
                "required_permissions": ["code.write"],
                "session_permissions_max": ["code.write"],
            }],
        })
        assert edited["isError"] is True
        assert edited["structuredContent"]["error"]["code"] == "graph_canary_not_safe"


def test_queued_canary_cannot_be_migrated_after_legacy_claim_window_opens(settings):
    with _client(settings) as (app, client):
        response = client.post("/api/ui/tasks", headers=ADMIN, json={
            "title": "[CANARY] T-588 queued task is rejected",
            "description": "Run a no-op read-only canary. Do not modify task data.",
            "acceptance_criteria": "Return the task ID only.",
            "workflow_type": "research",
            "stage_executor": "codex",
            "repo": "agent-todo",
            "draft": False,
            "required_capabilities": [],
        })
        assert response.status_code == 200, response.text
        task_id = response.json()["id"]
        _enable_canary(app.state.settings, task_id)

        rejected = _muse_call(client, "create_requirement_graph_draft", {"task_id": task_id})
        assert rejected["isError"] is True
        assert rejected["structuredContent"]["error"]["code"] == "state_conflict"
        assert app.state.db.get_task(task_id)["status"] == "queued"
        assert app.state.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task_id,),
        )["n"] == 0


def test_canary_settings_require_single_task_and_recipient(tmp_path):
    common = {
        "db_path": str(tmp_path / "settings.db"),
        "_env_file": None,
        "requirement_graph_canary_enabled": True,
        "requirement_graph_canary_recipient": "wally@example.test",
    }
    try:
        Settings(**common)
        raise AssertionError("canary enabled without a task allowlist")
    except ValueError as exc:
        assert "CANARY_TASK_ID" in str(exc)

    with_task = {**common, "requirement_graph_canary_task_id": "T-588-canary"}
    try:
        Settings(**{**with_task, "requirement_graph_canary_recipient": "muse,wally"})
        raise AssertionError("invalid canary recipient was accepted")
    except ValueError as exc:
        assert "CANARY_RECIPIENT" in str(exc)
