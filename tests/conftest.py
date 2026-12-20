"""Shared fixtures."""

from __future__ import annotations

import pytest

from server.config import Settings
from server.db import Database
from server.engine import TaskEngine
from server.github import GitHubClient, GitHubError
from server.notifier.console import ConsoleEmailProvider
from server.notifier.dispatcher import NotificationDispatcher


@pytest.fixture(autouse=True)
def offline_git_diff(monkeypatch):
    # Tests that exercise remote Git evidence install an explicit transport.
    # All other tests keep the PR gate closed without making live API requests.
    def unavailable(*args, **kwargs):
        raise GitHubError("remote Git evidence unavailable in offline fixture")

    monkeypatch.setattr(GitHubClient, "compare_branches", unavailable)


@pytest.fixture
def settings(tmp_path):
    return Settings(
        db_path=str(tmp_path / "t.db"),
        attachment_root=str(tmp_path / "attachments"),
        workflow_config_path=str(tmp_path / "config" / "workflows.toml"),
        requirement_graph_default_routing_enabled=False,
        admin_token="adm",
        muse_mcp_token="muse-tok",
        agent_mcp_token="agent-tok",
        worker_token="work-tok",
        muse_email="muse@test.dev",
        email_domain="todo.test",
        run_background_loop=False,
        github_token="",
        github_repos={"agent-todo": "ningzio/agent-todo"},
        _env_file=None,
    )


@pytest.fixture
def stack(settings):
    db = Database(settings.db_path)
    provider = ConsoleEmailProvider()
    notifier = NotificationDispatcher(db, settings, provider)
    engine = TaskEngine(db, settings, notifier)
    yield type("Stack", (), {"db": db, "provider": provider, "notifier": notifier, "engine": engine, "settings": settings})
    db.close()
