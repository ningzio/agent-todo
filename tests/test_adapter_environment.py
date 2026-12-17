from __future__ import annotations

import pytest

from worker.adapters.environment import build_adapter_environment
from worker.config import WorkerConfig


def test_adapter_environment_filters_secrets_and_adds_task_token():
    source = {
        "PATH": "/bin",
        "HOME": "/home/worker",
        "LANG": "en_US.UTF-8",
        "XDG_CACHE_HOME": "/home/worker/.cache",
        "AWS_SECRET_ACCESS_KEY": "secret-sentinel",
        "HTTP_PROXY": "http://user:secret@proxy.invalid",
        "SSH_AUTH_SOCK": "/tmp/ssh-agent.sock",
        "TASK_NON_SECRET": "explicit-sentinel",
    }

    env = build_adapter_environment(
        source,
        injected={"AGENT_TODO_MCP_TOKEN": "task-token"},
        passthrough=["TASK_NON_SECRET"],
    )

    assert env["PATH"] == "/bin"
    assert env["HOME"] == "/home/worker"
    assert env["LANG"] == "en_US.UTF-8"
    assert env["XDG_CACHE_HOME"] == "/home/worker/.cache"
    assert env["TASK_NON_SECRET"] == "explicit-sentinel"
    assert env["AGENT_TODO_MCP_TOKEN"] == "task-token"
    assert "AWS_SECRET_ACCESS_KEY" not in env
    assert "HTTP_PROXY" not in env
    assert "SSH_AUTH_SOCK" not in env


def test_worker_config_pass_through_defaults_empty_and_rejects_patterns():
    config = WorkerConfig(
        worker_id="w",
        hub_url="http://hub.test",
        worker_token="worker-token",
        capabilities=[],
    )
    assert config.adapter_env_passthrough == {"codex": [], "antigravity": []}

    configured = WorkerConfig(
        worker_id="w",
        hub_url="http://hub.test",
        worker_token="worker-token",
        capabilities=[],
        adapter_env_passthrough={"codex": ["EXACT_AUTH_VAR"]},
    )
    assert configured.adapter_env_passthrough["codex"] == ["EXACT_AUTH_VAR"]

    with pytest.raises(ValueError):
        WorkerConfig(
            worker_id="w",
            hub_url="http://hub.test",
            worker_token="worker-token",
            capabilities=[],
            adapter_env_passthrough={"codex": ["*_API_KEY"]},
        )

