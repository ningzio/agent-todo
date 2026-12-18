"""Session permission contracts from MCP creation through worker claim."""

import json

import pytest
from fastapi.testclient import TestClient

from server.main import create_app
from shared.models import TaskCreate, WorkerHeartbeatRequest

from test_mcp_and_api import call


@pytest.fixture
def client(settings):
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            yield client
    finally:
        app.state.db.close()


def _muse(client, tool, **arguments):
    return call(client, "/mcp/muse", "muse-tok", tool, arguments)


def _agent(client, tool, **arguments):
    return call(client, "/mcp/agent", "agent-tok", tool, arguments)


def _ready_worker(engine):
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="osaka-a1-01", capabilities=["codex", "linux", "server-ops"],
        max_concurrency=2,
    ))


def _claim(engine):
    return engine.claim(
        "osaka-a1-01", ["codex", "linux", "server-ops"],
        available_executors=["codex"], finalize_push_check=True,
    )


@pytest.mark.parametrize("creator", ["muse", "executor"])
@pytest.mark.parametrize("auto_assignment", [False, True])
def test_default_write_session_can_push_across_creation_and_claim_paths(
    client, creator, auto_assignment,
):
    engine = client.app.state.engine
    _ready_worker(engine)
    engine.db.auto_assignment.set_project_enabled("rss-pipeline", auto_assignment)
    if creator == "executor":
        # Follow-ups get a new default plan, not the source's restricted contract.
        source = _muse(client, "create_task", title="restricted source", draft=True,
                       repo="rss-pipeline", stage_overrides={"execute": {
                           "required_permissions": ["code.read"],
                       }})
        task = _agent(client, "propose_followup_task", source_task_id=source["id"],
                      title="executor follow-up", repo="rss-pipeline")
        assert task["status"] == "draft"
        assert task["source_task_id"] == source["id"]
        approved = client.post(
            f"/api/ui/tasks/{task['id']}/approve",
            headers={"Authorization": "Bearer adm"}, json={},
        )
        assert approved.status_code == 200
    else:
        task = _muse(client, "create_task", title="orchestrator task", repo="rss-pipeline",
                     stage_overrides={"execute": {"required_capabilities": ["server-ops"]}})

    engine.auto_assign_queued()
    assignment = engine.db.auto_assignment.get_assignment(task["id"], "execute")
    if auto_assignment:
        assert assignment["status"] == "assigned"
        selected = next(candidate for candidate in assignment["candidates"]
                        if candidate.get("agent_id") == assignment["agent_id"]
                        and candidate.get("allowed"))
        assert "code.push" in selected["effective_session_permissions"]
    else:
        assert assignment is None

    claimed = _claim(engine)
    assert claimed["id"] == task["id"]
    assert claimed["created_by"] == creator
    assert claimed["session_refs"]["execute"]["push_check_required"] is True
    context = _agent(client, "get_my_task", task_id=task["id"])
    attempt = context["stage_history"][-1]
    assert attempt == claimed["stage_history"][-1]
    assert "code.push" in context["stage_config"]["session_permissions_max"]
    assert set(attempt["session_permissions_max"]) == set(
        context["stage_config"]["session_permissions_max"]
    )
    assert "code.push" in attempt["session_permissions_max"]
    assert "code.push" in attempt["effective_session_permissions"]
    assert set(attempt["effective_session_permissions"]) == (
        set(attempt["agent_permissions_snapshot"])
        & set(attempt["project_permissions_snapshot"])
        & set(attempt["session_permissions_max"])
    )
    assert not {"pr.merge", "deploy"} & set(attempt["effective_session_permissions"])
    if auto_assignment:
        assert selected["effective_session_permissions"] == attempt["effective_session_permissions"]


@pytest.mark.parametrize("limited_layer", ["agent", "project"])
def test_push_stays_out_of_session_when_either_grant_lacks_it(stack, limited_layer):
    engine = stack.engine
    _ready_worker(engine)
    engine.db.auto_assignment.set_project_enabled("rss-pipeline", True)
    registry = stack.db.agent_registry.snapshot()
    agent = next(agent for agent in registry["agents"] if agent["id"] == "codex-osaka")
    restricted = [permission for permission in agent["permissions"] if permission != "code.push"]
    with stack.db.transaction() as connection:
        if limited_layer == "agent":
            connection.execute("UPDATE agents SET permissions_json=? WHERE id=?",
                               (json.dumps(restricted), "codex-osaka"))
        else:
            connection.execute(
                "UPDATE project_agent_grants SET permissions_json=? WHERE project_id=? AND agent_id=?",
                (json.dumps(restricted), "rss-pipeline", "codex-osaka"),
            )
    task = engine.create_task(TaskCreate(title="no push grant", repo="rss-pipeline"))
    engine.auto_assign_queued()
    assignment = stack.db.auto_assignment.get_assignment(task["id"], "execute")
    assert assignment["status"] == "assigned"
    claimed = _claim(engine)
    assert claimed["id"] == task["id"]
    attempt = engine.my_task_context(task["id"])["stage_history"][-1]
    assert "code.push" in attempt["session_permissions_max"]
    assert "code.push" not in attempt["effective_session_permissions"]
    assert set(attempt["effective_session_permissions"]) <= set(restricted)
    selected = next(candidate for candidate in assignment["candidates"]
                    if candidate.get("agent_id") == "codex-osaka" and candidate.get("allowed"))
    assert selected["effective_session_permissions"] == attempt["effective_session_permissions"]


@pytest.mark.parametrize("override", [
    {"required_permissions": ["code.read", "code.write"]},
    {"session_permissions_max": ["task.claim", "task.submit", "code.read", "code.write", "project.view"]},
])
def test_explicit_write_declarations_are_not_expanded(stack, override):
    engine = stack.engine
    _ready_worker(engine)
    engine.db.auto_assignment.set_project_enabled("rss-pipeline", True)
    task = engine.create_task(TaskCreate(
        title="restricted write declaration", repo="rss-pipeline",
        stage_overrides={"execute": override},
    ))
    engine.auto_assign_queued()
    claimed = _claim(engine)
    assert claimed["id"] == task["id"]
    attempt = claimed["stage_history"][-1]
    assert "code.push" not in attempt["session_permissions_max"]
    assert "code.push" not in attempt["effective_session_permissions"]


def test_paused_agy_cannot_claim_default_write_session_with_push(stack):
    engine = stack.engine
    engine.heartbeat(WorkerHeartbeatRequest(
        worker_id="mac-local", capabilities=["antigravity", "macos"], max_concurrency=2,
    ))
    engine.db.auto_assignment.set_project_enabled("rss-pipeline", True)
    task = engine.create_task(TaskCreate(
        title="paused write executor", repo="rss-pipeline", stage_executor="antigravity",
    ))
    assert "code.push" in task["plan"]["stages"][0]["session_permissions_max"]
    engine.auto_assign_queued()
    assignment = stack.db.auto_assignment.get_assignment(task["id"], "execute")
    assert assignment["status"] == "refused"
    assert assignment["decision_reason"] == "all_candidates_paused"
    assert any(candidate.get("agent_id") == "agy"
               and candidate.get("reason") == "agent_paused"
               for candidate in assignment["candidates"])
    assert engine.claim("mac-local", ["antigravity", "macos"],
                        available_executors=["antigravity"]) is None


@pytest.mark.parametrize("executor,worker", [("cue", "mac-local"), ("dot", "dot")])
def test_readonly_agents_do_not_gain_push_even_with_a_push_ceiling(stack, executor, worker):
    # A ceiling is not a grant. Exercise the audit intersection with the real seeds.
    audit = stack.db.agent_registry.attempt_audit_fields(
        worker_id=worker, executor=executor, project_id="rss-pipeline",
        required_permissions=["code.read"], session_permissions_max=["code.read", "code.push"],
        required_capabilities=[],
    )
    assert audit["effective_session_permissions"] == ["code.read"]
    assert "code.push" not in audit["agent_permissions_snapshot"]
    assert "code.push" not in audit["project_permissions_snapshot"]


@pytest.mark.parametrize("permission", ["pr.merge", "deploy"])
def test_sensitive_permissions_still_require_human_even_if_codex_has_grants(stack, permission):
    engine = stack.engine
    _ready_worker(engine)
    engine.db.auto_assignment.set_project_enabled("rss-pipeline", True)
    with stack.db.transaction() as connection:
        connection.execute("UPDATE agents SET permissions_json=? WHERE id=?",
                           (json.dumps([permission]), "codex-osaka"))
        connection.execute(
            "UPDATE project_agent_grants SET permissions_json=? WHERE project_id=? AND agent_id=?",
            (json.dumps([permission]), "rss-pipeline", "codex-osaka"),
        )
    task = engine.create_task(TaskCreate(
        title="human operation", repo="rss-pipeline",
        stage_overrides={"execute": {"required_permissions": [permission]}},
    ))
    engine.auto_assign_queued()
    assignment = stack.db.auto_assignment.get_assignment(task["id"], "execute")
    assert assignment["status"] == "assigned_human"
    assert assignment["agent_id"] == "human-ning"
    assert assignment["executor"] == "human"
    assert any(candidate.get("agent_id") == "codex-osaka"
               and candidate.get("reason") == "sensitive_permission_requires_human_agent"
               for candidate in assignment["candidates"])
    assert _claim(engine) is None
