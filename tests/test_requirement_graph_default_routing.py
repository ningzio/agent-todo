from __future__ import annotations

import pytest

import server.engine as engine_module
from server.config import Settings
from server.engine import EngineError
from shared.models import TaskCreate, WorkerHeartbeatRequest


def _task(engine, workflow_type: str, **overrides):
    fields = {
        "title": f"default route {workflow_type}",
        "description": "Complete the task within its frozen stage contract.",
        "acceptance_criteria": "Return the requested result.",
        "workflow_type": workflow_type,
        "repo": "agent-todo",
        "required_capabilities": ["server-ops"],
    }
    fields.update(overrides)
    return engine.create_task(TaskCreate(**fields))


def _heartbeat(engine):
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01",
        name="Osaka Codex",
        capabilities=["codex", "linux", "server-ops"],
        max_concurrency=4,
    ))


def test_default_routing_switch_is_enabled_by_default():
    assert Settings.model_fields["requirement_graph_default_routing_enabled"].default is True


def test_default_route_keeps_readonly_research_legacy_without_fallback_event(stack):
    stack.settings.requirement_graph_default_routing_enabled = True

    research = _task(stack.engine, "research", stage_executor="codex")
    assert research["status"] == "queued"
    assert research["permission_mode"] == "readonly"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (research["id"],),
    )["n"] == 0
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirement_graph_runtime WHERE task_id=?",
        (research["id"],),
    )["n"] == 0
    assert stack.db.query_one(
        "SELECT 1 FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_default_route_fallback'",
        (research["id"],),
    ) is None

    _heartbeat(stack.engine)
    legacy_claim = stack.engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"],
        available_executors=["codex"],
    )
    assert legacy_claim["id"] == research["id"]


def test_default_route_keeps_workspace_write_simple_on_osaka_graph(stack):
    stack.settings.requirement_graph_default_routing_enabled = True

    simple = _task(stack.engine, "simple")
    state = stack.engine.get_requirement_graph_state(simple["id"])
    assert state["active"] is True
    assert state["task_status"] == "queued"
    assert state["root_status"] == "sealed"
    manifest = stack.db.query_one(
        "SELECT manifest_json FROM requirements WHERE task_id=? AND depth=0",
        (simple["id"],),
    )
    assert '"rollout_mode":"default"' in manifest["manifest_json"]
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirement_graph_batch_tasks WHERE task_id=?",
        (simple["id"],),
    )["n"] == 0

    node = state["graph"]["nodes"][0]
    assert node["permission_mode"] == "workspace-write"
    with pytest.raises(EngineError) as denied:
        stack.engine.claim_requirement_graph_node(
            simple["id"], node["node_id"], "mac-worker", executor="codex",
        )
    assert denied.value.code == "forbidden"

    # Turning the routing switch off only affects new tasks. The existing graph
    # remains owned by the graph scheduler and remains Osaka-only.
    stack.settings.requirement_graph_default_routing_enabled = False
    legacy = _task(stack.engine, "simple")
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (legacy["id"],),
    )["n"] == 0
    _heartbeat(stack.engine)
    legacy_claim = stack.engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"],
        available_executors=["codex"],
    )
    assert legacy_claim["id"] == legacy["id"]
    claim = stack.engine.claim_requirement_graph_node(
        simple["id"], node["node_id"], "osaka-a1-01", executor="codex",
    )
    assert claim["task_id"] == simple["id"]


def test_default_route_switch_and_workflow_scope_leave_legacy_tasks_unchanged(stack):
    legacy_before_enable = _task(stack.engine, "simple")
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?",
        (legacy_before_enable["id"],),
    )["n"] == 0

    stack.settings.requirement_graph_default_routing_enabled = True
    standard_antigravity_research = _task(stack.engine, "research")
    complex_design = _task(stack.engine, "design_first")
    complex_review = _task(stack.engine, "dev_review")
    draft = _task(stack.engine, "simple", draft=True)
    other_worker = _task(
        stack.engine, "simple", preferred_worker_id="mac-worker",
    )

    for task in (
        legacy_before_enable,
        standard_antigravity_research,
        complex_design,
        complex_review,
        draft,
        other_worker,
    ):
        assert stack.db.query_one(
            "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?",
            (task["id"],),
        )["n"] == 0

    assert standard_antigravity_research["plan"]["stages"][0]["default_executor"] == "antigravity"
    assert len(complex_design["plan"]["stages"]) > 1
    assert len(complex_review["plan"]["stages"]) > 1

    # A parked proposal stays legacy until approval releases it to the queue.
    readonly_draft = _task(
        stack.engine, "research", stage_executor="codex", draft=True,
    )
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (readonly_draft["id"],),
    )["n"] == 0
    approved_readonly = stack.engine.approve_proposal(readonly_draft["id"])
    assert approved_readonly["status"] == "queued"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?",
        (readonly_draft["id"],),
    )["n"] == 0
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirement_graph_runtime WHERE task_id=?",
        (readonly_draft["id"],),
    )["n"] == 0
    assert stack.db.query_one(
        "SELECT 1 FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_default_route_fallback'",
        (readonly_draft["id"],),
    ) is None

    approved_draft = stack.engine.approve_proposal(draft["id"])
    assert approved_draft["status"] == "queued"
    assert stack.engine.get_requirement_graph_state(draft["id"])["active"] is True


def test_unsafe_graph_mapping_rolls_back_to_legacy_dispatch(stack, monkeypatch):
    stack.settings.requirement_graph_default_routing_enabled = True

    def invalid_mapping(_task):
        raise ValueError("synthetic unsupported mapping")

    monkeypatch.setattr(engine_module, "map_legacy_task_to_requirement_graph", invalid_mapping)
    task = _task(stack.engine, "simple")

    assert task["status"] == "queued"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task["id"],),
    )["n"] == 0
    event = stack.db.query_one(
        "SELECT event_type,payload_json FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_default_route_fallback'",
        (task["id"],),
    )
    assert event is not None
    assert '"fallback_reason": "invalid_graph"' in event["payload_json"]
    _heartbeat(stack.engine)
    legacy_claim = stack.engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"],
        available_executors=["codex"],
    )
    assert legacy_claim["id"] == task["id"]


def test_activation_validation_failure_rolls_back_graph_and_falls_back(stack, monkeypatch):
    stack.settings.requirement_graph_default_routing_enabled = True

    def invalid_activation(*_args, **_kwargs):
        raise EngineError("synthetic activation validation failure", code="invalid_graph")

    monkeypatch.setattr(stack.engine, "activate_requirement_graph", invalid_activation)
    task = _task(stack.engine, "simple")

    assert task["status"] == "queued"
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM requirements WHERE task_id=?", (task["id"],),
    )["n"] == 0
    assert stack.db.query_one(
        "SELECT COUNT(*) AS n FROM nodes WHERE task_id=?", (task["id"],),
    )["n"] == 0
    assert stack.db.query_one(
        "SELECT 1 FROM task_events WHERE task_id=? "
        "AND event_type='requirement_graph_default_route_fallback'",
        (task["id"],),
    ) is not None


def test_graph_cleanup_discovers_only_terminal_owner_and_keeps_cleaned_state(stack):
    stack.settings.requirement_graph_default_routing_enabled = True
    engine = stack.engine
    task = _task(engine, "simple")
    _heartbeat(engine)
    worker = "osaka-a1-01"
    tid = task["id"]
    node = engine.get_requirement_graph_state(tid)["graph"]["nodes"][0]
    engine.claim_requirement_graph_node(tid, node["node_id"], worker, executor="codex")
    assert not engine.cleanup.lifecycle_candidates(worker)["tasks"]
    # Simulate a graph workspace created before the lifecycle fix.
    with stack.db.transaction() as conn:
        conn.execute("DELETE FROM worker_workspaces WHERE task_id=?", (tid,))
    engine.cancel_task(tid)
    assert not engine.cleanup.lifecycle_candidates("other")["tasks"]
    assert [r["id"] for r in engine.cleanup.lifecycle_candidates(worker)["tasks"]] == [tid]
    with stack.db.transaction() as conn:
        conn.execute("UPDATE worker_workspaces SET status='cleaned' WHERE task_id=?", (tid,))
    assert not engine.cleanup.lifecycle_candidates(worker)["tasks"]
