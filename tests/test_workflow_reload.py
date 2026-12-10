"""Live Hub catalog changes must not rewrite persisted task plans."""
from __future__ import annotations

import copy
import logging
import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from server.config import Settings
from server.engine import EngineError, TaskEngine
from server.main import create_app
from shared.models import TaskCreate
from shared.workflows import DEFAULT_CONFIG, load_catalog


PROBE = '''
[[workflows.reload_probe.stages]]
name = "inspect"
role = "researcher"
default_executor = "codex"
'''


def mcp_call(client, name, arguments=None):
    response = client.post("/mcp/muse", headers={
        "Authorization": "Bearer muse-tok",
        "Accept": "application/json, text/event-stream",
    }, json={
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": name, "arguments": arguments or {}},
    })
    assert response.status_code == 200, response.text
    result = response.json()["result"]
    assert not result.get("isError"), result
    return result["structuredContent"]


def test_mcp_and_dashboard_reload_add_delete_and_recreate(settings, tmp_path):
    config = tmp_path / "config" / "workflows.toml"
    settings.workflow_config_path = str(config)
    app = create_app(settings)
    with TestClient(app) as client:
        original = mcp_call(client, "list_workflow_presets")
        assert original["workflows"] == load_catalog().model_dump()["workflows"]
        assert original["config_status"]["using_template"] is True
        assert not config.exists()  # Reading presets never writes server configuration.

        config.parent.mkdir()
        config.write_text(DEFAULT_CONFIG.read_text() + PROBE)
        live = mcp_call(client, "list_workflow_presets")
        assert "reload_probe" in live["workflows"]
        assert live["config_status"] == {
            "configured_path": str(config), "active_path": str(config),
            "using_template": False, "last_error": None,
        }
        dashboard = client.get("/api/ui/workflows", headers={"Authorization": "Bearer adm"})
        assert dashboard.json() == live
        task = mcp_call(client, "create_task", {
            "title": "live probe", "workflow_type": "reload_probe",
        })
        assert task["stage"] == "inspect" and task["executor"] == "codex"
        frozen = copy.deepcopy(app.state.db.get_task(task["id"])["plan"])

        config.unlink()
        fallback = mcp_call(client, "list_workflow_presets")
        assert "reload_probe" not in fallback["workflows"]
        assert fallback["config_status"]["using_template"] is True
        assert fallback["config_status"]["last_error"] is None
        assert app.state.db.get_task(task["id"])["plan"] == frozen
        assert mcp_call(client, "create_task", {"title": "template"})["executor"] == "codex"
        with pytest.raises(EngineError, match="unknown workflow"):
            app.state.engine.create_task(TaskCreate(title="removed", workflow_type="reload_probe"))

        config.write_text(DEFAULT_CONFIG.read_text() + PROBE)
        # Creation itself checks for updates; listing first is unnecessary.
        restored = mcp_call(client, "create_task", {
            "title": "restored", "workflow_type": "reload_probe",
        })
        assert restored["stage"] == "inspect"
    app.state.db.close()


@pytest.mark.parametrize("bad_config", [
    "[broken TOML", "[roles]\n[workflows]\n",
    '[[workflows.bad.stages]]\nname = "bad"\nrole = "missing"\n',
    DEFAULT_CONFIG.read_text().replace('role = "dev"', 'role = "unknown"'),
    DEFAULT_CONFIG.read_text().replace('default_executor = "codex"', 'default_executor = "dot"', 1),
])
def test_invalid_reload_retains_last_good_reports_error_and_recovers(stack, tmp_path, caplog, bad_config):
    config = tmp_path / "workflows.toml"
    config.write_text(DEFAULT_CONFIG.read_text() + PROBE)
    stack.settings.workflow_config_path = str(config)
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    good = engine.create_task(TaskCreate(title="before error", workflow_type="reload_probe"))
    config.write_text(bad_config)
    with caplog.at_level(logging.ERROR, logger="agent_todo.workflows"):
        presets = engine.workflow_presets()
        assert "reload_probe" in presets["workflows"]
        error = presets["config_status"]["last_error"]
        assert error and str(config) in caplog.text
        assert "retaining" in caplog.text
        retained = engine.create_task(TaskCreate(title="last good", workflow_type="reload_probe"))
        assert retained["plan"] == good["plan"]
        assert engine.workflow_presets() == presets
        # One log per rejected file version, even across requests.
        assert len(caplog.records) == 1
    created_event = stack.db.list_events(retained["id"])[0]
    assert created_event["payload"]["workflow_config"] == presets["config_status"]

    config.write_text(DEFAULT_CONFIG.read_text())
    recovered = engine.workflow_presets()
    assert recovered["config_status"]["last_error"] is None
    assert "reload_probe" not in recovered["workflows"]


def test_invalid_file_at_startup_uses_template_with_visible_error(settings, tmp_path, caplog):
    config = tmp_path / "bad.toml"
    config.write_text("invalid = [")
    settings.workflow_config_path = str(config)
    with caplog.at_level(logging.ERROR, logger="agent_todo.workflows"):
        app = create_app(settings)
    assert "retaining" in caplog.text
    with TestClient(app) as client:
        assert client.get("/health").json()["ok"] is True
        presets = mcp_call(client, "list_workflow_presets")
        assert presets["config_status"]["using_template"] is True
        assert presets["config_status"]["last_error"]
        assert mcp_call(client, "create_task", {"title": "startup fallback"})["executor"] == "codex"
        config.unlink()
        assert mcp_call(client, "list_workflow_presets")["config_status"]["last_error"] is None
    app.state.db.close()


def test_hot_reload_keeps_drafts_and_running_plans_but_updates_explicit_workflow_change(stack, tmp_path):
    config = tmp_path / "workflows.toml"
    original = DEFAULT_CONFIG.read_text()
    config.write_text(original)
    stack.settings.workflow_config_path = str(config)
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    old = engine.create_task(TaskCreate(title="running", workflow_type="dev_review"))
    draft = engine.create_task(TaskCreate(title="draft", workflow_type="dev_review", draft=True))
    change = engine.create_task(TaskCreate(title="change", draft=True))
    frozen = copy.deepcopy(old["plan"])
    engine.claim("dev", ["codex"])
    config.write_text(original.replace(
        '[roles.reviewer]\ndefault_executor = "antigravity"',
        '[roles.reviewer]\ndefault_executor = "cue"',
    ) + PROBE)
    new = engine.create_task(TaskCreate(title="new", workflow_type="dev_review", draft=True))
    assert new["plan"]["stages"][1]["default_executor"] == "cue"
    assert engine.approve_proposal(draft["id"], {})["plan"] == frozen
    changed = engine.approve_proposal(change["id"], {"workflow_type": "reload_probe"})
    assert changed["current_stage"] == "inspect"
    engine.submit_stage_result(old["id"], "dev complete")
    review = engine.claim("review", ["antigravity"])
    assert review["id"] == old["id"] and review["plan"] == frozen
    engine.submit_stage_result(old["id"], "review complete", verdict="approved")
    assert stack.db.get_task(old["id"])["plan"] == frozen


@pytest.mark.parametrize("atomic", [False, True])
def test_same_mtime_and_size_edits_are_detected(stack, tmp_path, atomic):
    config = tmp_path / "workflows.toml"
    config.write_text(DEFAULT_CONFIG.read_text() + PROBE)
    stack.settings.workflow_config_path = str(config)
    engine = TaskEngine(stack.db, stack.settings, stack.notifier)
    before = config.stat()
    replacement = config.with_suffix(".new") if atomic else config
    replacement.write_text(config.read_text().replace('name = "inspect"', 'name = "examine"'))
    os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
    if atomic:
        replacement.replace(config)
    assert config.stat().st_mtime_ns == before.st_mtime_ns
    assert config.stat().st_size == before.st_size
    task = engine.create_task(TaskCreate(title="edited", workflow_type="reload_probe"))
    assert task["current_stage"] == "examine"


def test_default_directory_and_environment_override(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("WORKFLOW_CONFIG_PATH", raising=False)
    assert Path(Settings(_env_file=None).workflow_config_path) == Path("config/workflows.toml")
    custom = tmp_path / "elsewhere.toml"
    monkeypatch.setenv("WORKFLOW_CONFIG_PATH", str(custom))
    assert Settings(_env_file=None).workflow_config_path == str(custom)
