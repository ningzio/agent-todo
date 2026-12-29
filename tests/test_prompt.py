from __future__ import annotations

import re

import pytest

from worker.prompt import build_graph_prompt, build_prompt
from worker.worktree import WorktreeHandle


@pytest.mark.parametrize(
    "stage,repo,permission,has_output,expected",
    [
        ("dev", "app", "workspace-write", True, "First check `git status`"),
        ("execute", "app", "workspace-write", True, "Commit only clean code changes"),
        ("review", "app", "readonly", False, 'verdict="approved"'),
        ("research", "app", "readonly", True, "without modifying repository files"),
        ("execute", None, "readonly", True, "Submit the complete report"),
        ("execute", "app", "readonly", False, "Stay strictly read-only"),
    ],
)
def test_first_prompt_includes_protocol_and_matching_stage_contract(
    tmp_path, stage, repo, permission, has_output, expected
):
    workdir = tmp_path / "repo" if repo else tmp_path / "scratch" / "T-1"
    output_dir = (tmp_path / "scratch" / "T-1") if has_output else None
    handle = WorktreeHandle(
        workdir=workdir, repo_path=tmp_path / "app" if repo else None,
        branch_name="agent/T-1" if repo else None, is_git=bool(repo), output_dir=output_dir,
    )
    task = {
        "id": "T-1", "title": "test", "workflow_type": "simple",
        "current_stage": stage, "repo": repo, "permission_mode": permission,
        "base_branch": "release",
    }

    prompt = build_prompt(task, handle, is_resume=False)

    assert re.findall(r"^\d+\.", prompt, re.MULTILINE) == [f"{n}." for n in range(1, 7)]
    for requirement in (
        'get_my_task(task_id="T-1")', "report_progress", "only when meaningful",
        "When the brief references other task IDs", "agent_todo.get_task_detail", "agent_todo.search_tasks",
        "result.next_offset as result_offset", "until null for the full result",
        "secret/redaction/security", "unauthorized destructive", "baseline conflicts",
        "request_clarification", "STOP immediately", "Never bypass boundaries or guess",
        "submit_stage_result.summary", "output_files", "upload_attachment",
        "review notes or temporary artifacts", "explicitly requires repository documentation",
        "agent/T-1", "main/master", "never force-push", "tracked repository files",
        "propose_followup_task", "draft", expected,
    ):
        assert requirement in prompt
    if output_dir and output_dir != workdir:
        assert f"Writable output directory: {output_dir}" in prompt
    if stage == "review":
        assert "Review against `release` (`git diff`)" in prompt
        assert "no stray reports/screenshots in git" in prompt
        assert 'verdict="changes_requested"' in prompt
    if stage in {"dev", "execute"} and permission == "workspace-write":
        assert "Submit the complete report" not in prompt
        assert "`branch_name`, `commit_sha`, `changed_files`" in prompt


def test_resume_retains_output_path_and_delivery_and_stop_rules(tmp_path):
    output_dir = tmp_path / "scratch" / "T-1"
    handle = WorktreeHandle(
        workdir=tmp_path / "repo", repo_path=tmp_path / "app",
        branch_name="agent/T-1", is_git=True, output_dir=output_dir,
    )
    prompt = build_prompt({"id": "T-1", "current_stage": "dev"}, handle, is_resume=True)
    assert str(output_dir) in prompt
    assert "get_my_task" in prompt and "output_files" in prompt
    assert "When the brief references other task IDs" in prompt
    assert "agent_todo.get_task_detail" in prompt and "agent_todo.search_tasks" in prompt
    assert "result.next_offset as result_offset" in prompt
    assert "reports/verification notes in summary" in prompt and "attachments" in prompt
    assert "request_clarification" in prompt and "STOP immediately" in prompt
    assert "baseline conflicts" in prompt and "never bypass boundaries or guess" in prompt


def test_graph_prompt_prioritizes_rework_feedback_and_acceptance_marker(tmp_path):
    handle = WorktreeHandle(
        workdir=tmp_path / "repo", repo_path=tmp_path / "repo",
        branch_name=None, is_git=True, output_dir=tmp_path / "scratch" / "T-641",
    )
    acceptance = "Return six findings with source evidence and a scope note."
    feedback = "Address the six specified findings and include the acceptance confirmation."
    prompt = build_graph_prompt(
        {
            "id": "T-641", "title": "Graph rework test", "permission_mode": "readonly",
            "workflow_type": "research",
            "_graph_execution": {"node_id": "node:T-641:research", "attempt_id": "attempt-6"},
        },
        {
            "node_id": "node:T-641:research", "node_key": "research",
            "instruction": "Audit the runbook.", "acceptance": acceptance,
            "rework_feedback": {
                "reason": feedback, "previous_attempt_id": "attempt-5",
                "previous_fence": 5, "previous_outcome": "blocked",
                "previous_status": "in_review", "previous_reason": "acceptance_unconfirmed",
            },
        },
        handle,
        attempt_id="attempt-6", fence=6, worker_id="osaka-a1-01",
    )

    assert f"Read-only repository working tree {handle.workdir}" in prompt
    assert f"Writable output directory {handle.output_dir}" in prompt
    assert "Do not modify repository files" in prompt
    assert "Do not read .env or credential files" in prompt
    assert "Do not scan the filesystem" in prompt
    assert "No host operations" in prompt
    assert "Orchestrator rework feedback" in prompt
    assert "previous attempt attempt-5 (fence 5) ended with outcome `blocked`" in prompt
    assert "Node status `in_review`" in prompt
    assert "Previous attempt outcome reason\nacceptance_unconfirmed" in prompt
    assert feedback in prompt
    assert "MANDATORY NODE ACCEPTANCE CHECK" in prompt
    assert f"Node acceptance criteria (verbatim)\n{acceptance}" in prompt
    assert "upload_requirement_graph_node_evidence" in prompt
    assert "structured evidence attachment is present" in prompt
    assert "end with exactly `AgentTodo acceptance: satisfied`" in prompt
    assert "ending with exactly `AgentTodo acceptance: incomplete`" in prompt
    assert prompt.rstrip().endswith(
        "Use exactly one acceptance marker. The marker must be the final line, with no text after it."
    )


def test_graph_prompt_shows_upstream_approval_condition(tmp_path):
    note = "六视图统一加本地今天，通知不例外"
    prompt = build_graph_prompt(
        {
            "id": "T-714", "title": "Delegated approval condition", "permission_mode": "readonly",
            "_graph_execution": {"upstream_approval_conditions": [{
                "node_id": "node:T-714:approval", "node_key": "approval",
                "attempt_id": "approval-attempt", "note": note, "delegated": True,
            }]},
        },
        {"node_id": "node:T-714:develop", "node_key": "develop",
         "instruction": "Implement the approved feature."},
        WorktreeHandle(workdir=tmp_path / "wt", repo_path=tmp_path / "app",
                       branch_name=None, is_git=True),
        attempt_id="develop-attempt", fence=1, worker_id="osaka-a1-01",
    )
    assert "UPSTREAM APPROVAL CONDITIONS" in prompt
    assert "Condition from approved Node approval (attempt approval-attempt):" in prompt
    assert note in prompt


def test_graph_prompt_makes_current_delivery_authoritative_over_full_and_short_sha_prose(tmp_path):
    previous_sha = "a" * 40
    previous_short_sha = previous_sha[:12]
    current_sha = "b" * 40
    delivery = {
        "repo": "agent-todo",
        "commit_sha": current_sha,
        "source_attempts": [{
            "node_id": "node:T-793:writer", "attempt_id": "writer-attempt-2", "fence": 2,
        }],
    }
    upstream_artifacts = [{
        "repo": "agent-todo", "node_id": "node:T-793:writer",
        "attempt_id": "writer-attempt-2", "fence": 2,
        "branch_name": "agent/T-793/nodes/writer/writer-attempt-2",
        "commit_sha": current_sha,
    }]
    feedback = f"Previous test used {previous_sha}; rerun against the current delivery."
    approval_note = f"Prior authorization mentioned {previous_short_sha} as its review baseline."
    task = {
        "id": "T-793", "title": "Downstream delivery binding", "repo": "agent-todo",
        "description": f"Earlier handoff recorded {previous_sha} ({previous_short_sha}).",
        "permission_mode": "readonly", "current_stage": "independent_test",
        "_graph_execution": {
            "current_delivery": delivery,
            "upstream_artifacts": upstream_artifacts,
            "upstream_approval_conditions": [{
                "node_id": "node:T-793:approval", "node_key": "approval",
                "attempt_id": "approval-attempt", "note": approval_note, "delegated": True,
            }],
        },
    }
    node = {
        "node_id": "node:T-793:independent_test", "node_key": "independent_test",
        "instruction": f"Rerun the current source. Previous run used {previous_sha}.",
        "acceptance": f"Report the current delivery and keep {previous_short_sha} as prior context.",
        "rework_feedback": {
            "reason": feedback, "previous_reason": f"Historical reference {previous_short_sha}.",
            "previous_attempt_id": "previous-attempt", "previous_fence": 1,
            "previous_outcome": "rejected", "previous_status": "pending",
            "reset_reviews": [{"node_id": "review", "reason": feedback}],
        },
    }
    prompt = build_graph_prompt(
        task, node,
        WorktreeHandle(
            workdir=tmp_path / "wt", repo_path=tmp_path / "app",
            branch_name=None, is_git=True,
        ),
        attempt_id="current-attempt", fence=2, worker_id="worker",
    )

    assert "CURRENT CODE INPUT (authoritative for this attempt)" in prompt
    assert f"Repository agent-todo | Checkout commit {current_sha}" in prompt
    assert "SHA strings in that prose, including abbreviated SHAs, do not select a checkout." in prompt
    assert "If any prose requires a different checkout than this binding, stop and request clarification." in prompt
    assert previous_sha in prompt and previous_short_sha in prompt
    assert approval_note in prompt and feedback in prompt
    assert prompt.index("CURRENT CODE INPUT") < prompt.index("REWORK REQUIRED")
    assert prompt.index("CURRENT CODE INPUT") < prompt.index("Task context")
    assert prompt.index("CURRENT CODE INPUT") < prompt.index("UPSTREAM APPROVAL CONDITIONS")


@pytest.mark.parametrize("server_ops", [True, False])
def test_graph_prompt_limits_host_git_network_and_credentials(tmp_path, server_ops):
    prompt = build_graph_prompt(
        {"id": "T-658", "repo": "app", "permission_mode": "workspace-write",
         "_graph_execution": {"server_ops": server_ops}},
        {"node_id": "n", "node_key": "execute"},
        WorktreeHandle(workdir=tmp_path / "wt", repo_path=tmp_path / "app",
                       branch_name="agent/T-658/nodes/n/a", is_git=True),
        attempt_id="a", fence=1, worker_id="worker",
    )
    assert "Do not read .env or credential files" in prompt
    assert "credential endpoints" in prompt and "internal networks" in prompt
    if server_ops:
        assert "configured origin" in prompt and "push only the assigned attempt branch" in prompt
        assert "public network access only for fetches and smoke checks" in prompt
        assert "Never force-push" in prompt
    else:
        assert "No host operations" in prompt
        assert "Use host commands" not in prompt


@pytest.mark.parametrize("stage", ["design", "develop"])
@pytest.mark.parametrize("resume", [False, True])
def test_design_first_stage_contracts_apply_on_first_run_and_resume(tmp_path, stage, resume):
    handle = WorktreeHandle(
        workdir=tmp_path / "repo", repo_path=tmp_path / "app", branch_name=None if stage == "design" else "agent/T-1",
        is_git=True, output_dir=tmp_path / "scratch" / "T-1" / stage,
    )
    prompt = build_prompt({
        "id": "T-1", "title": "UI task", "workflow_type": "design_first", "current_stage": stage,
        "permission_mode": "readonly" if stage == "design" else "workspace-write",
    }, handle, is_resume=resume)
    if stage == "design":
        assert "without modifying repository files" in prompt
        assert "human approval is required before development" in prompt
        assert "Upload the design previews as task attachments" in prompt
    else:
        assert "Implement the approved design" in prompt
        assert "agent_todo.get_attachment" in prompt
