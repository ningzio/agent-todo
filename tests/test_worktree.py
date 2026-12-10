from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from worker.worktree import FinalizePushError, WorktreeError, WorktreeManager


def _git(cwd: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


@pytest.fixture
def git_env(tmp_path):
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)

    repo = tmp_path / "app"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-m", "init")
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-u", "origin", "main")

    mgr = WorktreeManager(
        repos={"app": str(repo)},
        worktree_root=tmp_path / "worktrees",
        scratch_root=tmp_path / "scratch",
        auto_push=True,
    )
    return type("GitEnv", (), {"origin": origin, "repo": repo, "mgr": mgr, "tmp": tmp_path})


@pytest.mark.parametrize("stage", ["dev", "execute"])
async def test_dev_worktree_creates_branch_publishes_and_reuses_on_resume(git_env, stage):
    task = {
        "id": "T-1",
        "repo": "app",
        "base_branch": "main",
        "current_stage": stage,
        "permission_mode": "workspace-write",
    }
    h1 = await git_env.mgr.prepare(task)
    assert h1.is_git and h1.branch_name == "agent/T-1"
    assert _git(h1.workdir, "rev-parse", "--abbrev-ref", "HEAD") == "agent/T-1"
    assert _git(git_env.repo, "rev-parse", "--abbrev-ref", "HEAD") == "main"

    (h1.workdir / "feature.py").write_text("print('hi')\n", encoding="utf-8")
    _git(h1.workdir, "add", "feature.py")
    _git(h1.workdir, "commit", "-m", "add feature")

    assert h1.output_dir == git_env.tmp / "scratch" / task["id"]
    assert h1.output_dir.is_dir() and not h1.output_dir.is_relative_to(h1.workdir)
    screenshot = h1.output_dir / "screenshot.png"
    screenshot.write_bytes(b"image")
    report = h1.output_dir / "report.md"
    report.write_text("Verification notes\n", encoding="utf-8")
    from worker.adapters.antigravity import AntigravityCliAdapter
    from worker.adapters.codex import CodexAdapter
    from worker.prompt import build_prompt

    prompt_task = {**task, "title": "feature", "workflow_type": "simple"}
    codex = CodexAdapter(
        hub_url="http://hub.test", agent_mcp_token="test", write_sandbox="workspace-write"
    )
    agy = AntigravityCliAdapter(hub_url="http://hub.test", agent_mcp_token="test")
    for resume in (False, True):
        prompt = build_prompt(prompt_task, h1, is_resume=resume)
        assert str(h1.output_dir) in prompt
        codex_cmd = codex.build_command(
            task, h1, prompt, out_file=git_env.tmp / "last.txt",
            is_resume=resume, thread_id="thread" if resume else None,
        )
        if resume:
            assert "--add-dir" not in codex_cmd and str(h1.output_dir) in codex_cmd[-1]
        else:
            assert str(h1.output_dir) in [
                codex_cmd[i + 1] for i, arg in enumerate(codex_cmd) if arg == "--add-dir"
            ]
        agy_cmd = agy.build_command(
            task, prompt, is_resume=resume, session_id="session" if resume else None, handle=h1
        )
        assert agy_cmd[agy_cmd.index("--add-dir") + 1] == str(h1.output_dir)
    artifacts = await git_env.mgr.publish(h1, task)
    assert artifacts["branch_name"] == "agent/T-1"
    assert artifacts["auto_committed"] is False
    assert artifacts["pushed"] is True
    assert artifacts["changed_files"] == ["feature.py"]
    assert artifacts["commit_sha"]
    assert artifacts["output_dir"] == str(h1.output_dir)
    assert artifacts["output_files"] == [str(report), str(screenshot)]
    assert "auto_commit_warnings" not in artifacts
    assert _git(h1.workdir, "diff", "--name-only", "main...HEAD") == "feature.py"

    # Remote origin now has agent/T-1
    remote_refs = _git(git_env.origin, "branch")
    assert "agent/T-1" in remote_refs

    # Re-preparing for resume/rework reuses the existing worktree in place
    (h1.workdir / "wip.txt").write_text("wip\n", encoding="utf-8")
    h2 = await git_env.mgr.prepare(task)
    assert h2.workdir == h1.workdir
    assert h2.output_dir == h1.output_dir and report.exists() and screenshot.exists()
    assert (h2.workdir / "wip.txt").exists()


async def test_review_worktree_is_detached_and_does_not_collide_with_dev(git_env):
    dev_task = {
        "id": "T-2",
        "repo": "app",
        "base_branch": "main",
        "current_stage": "dev",
        "permission_mode": "workspace-write",
    }
    h_dev = await git_env.mgr.prepare(dev_task)
    (h_dev.workdir / "mod.py").write_text("x = 1\n", encoding="utf-8")
    _git(h_dev.workdir, "add", "mod.py")
    _git(h_dev.workdir, "commit", "-m", "feat")
    await git_env.mgr.publish(h_dev, dev_task)

    # Review runs on the SAME machine while dev worktree still holds agent/T-2!
    rev_task = {
        "id": "T-2",
        "repo": "app",
        "base_branch": "main",
        "current_stage": "review",
        "permission_mode": "readonly",
    }
    h_rev = await git_env.mgr.prepare(rev_task)
    assert h_rev.workdir != h_dev.workdir
    assert h_rev.workdir.name == "T-2-review"
    assert (h_rev.workdir / "mod.py").read_text() == "x = 1\n"
    assert _git(h_rev.workdir, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"  # detached

    rev_artifacts = await git_env.mgr.publish(h_rev, rev_task)
    assert rev_artifacts == {"branch_name": "agent/T-2"}


@pytest.mark.parametrize("branch_state", ["missing", "local_only", "stale_remote", "no_origin"])
async def test_review_requires_a_published_branch(git_env, branch_state):
    branch = "agent/T-30"
    if branch_state != "missing":
        _git(git_env.repo, "branch", branch)
    if branch_state == "stale_remote":
        _git(git_env.repo, "push", "origin", branch)
        _git(git_env.repo, "push", "origin", "--delete", branch)
        _git(git_env.repo, "update-ref", f"refs/remotes/origin/{branch}", "HEAD")
    elif branch_state == "no_origin":
        _git(git_env.repo, "remote", "remove", "origin")
    task = {"id": "T-30", "repo": "app", "current_stage": "review",
            "permission_mode": "readonly"}
    with pytest.raises(WorktreeError, match="origin/agent/T-30"):
        await git_env.mgr.prepare(task)
    assert not (git_env.tmp / "worktrees/app/T-30-review").exists()


async def test_review_fetch_failure_preserves_existing_checkout(git_env, monkeypatch):
    branch = "agent/T-31"
    _git(git_env.repo, "branch", branch)
    _git(git_env.repo, "push", "origin", branch)
    task = {"id": "T-31", "repo": "app", "current_stage": "review",
            "permission_mode": "readonly"}
    review = await git_env.mgr.prepare(task)
    evidence = review.workdir / "existing.txt"
    evidence.write_text("preserve until a new checkout can be verified")
    real_git = git_env.mgr._git

    async def fail_fetch(cwd, *args, **kwargs):
        if args[0] == "fetch":
            return 128, "", "origin unavailable"
        return await real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(git_env.mgr, "_git", fail_fetch)
    with pytest.raises(WorktreeError, match="origin/agent/T-31"):
        await git_env.mgr.prepare(task)
    assert evidence.exists()


@pytest.mark.parametrize("source", ["artifacts", "session_refs"])
@pytest.mark.parametrize("expected_kind", ["unpublished", "missing"])
async def test_review_rejects_unpublished_expected_commit(git_env, source, expected_kind):
    task = {"id": "T-32", "repo": "app", "current_stage": "dev",
            "permission_mode": "workspace-write"}
    dev = await git_env.mgr.prepare(task)
    await git_env.mgr.publish(dev, task)
    (dev.workdir / "feature.py").write_text("unpublished = True\n")
    _git(dev.workdir, "add", "feature.py")
    _git(dev.workdir, "commit", "-m", "unpublished feature")
    expected_sha = _git(dev.workdir, "rev-parse", "HEAD") if expected_kind == "unpublished" else "0" * 40
    task.update(current_stage="review", permission_mode="readonly")
    if source == "artifacts":
        task["artifacts"] = {"commit_sha": expected_sha}
    else:
        task["session_refs"] = {"dev": {"commit_sha": expected_sha}}
    with pytest.raises(WorktreeError, match=f"expected commit {expected_sha}"):
        await git_env.mgr.prepare(task)
    assert not (git_env.tmp / "worktrees/app/T-32-review").exists()


@pytest.mark.parametrize("workflow,dev_stage,review_stage", [
    ("dev_review", "dev", "review"),
    ("design_first", "develop", "review"),
    ("bug_ui", "dev", "qc_verify"),
])
@pytest.mark.parametrize("source", ["artifacts", "session_refs"])
async def test_task_branch_checkout_verifies_commit_with_restricted_fetch_refspec(
    git_env, workflow, dev_stage, review_stage, source,
):
    from shared.models import TaskCreate
    from shared.workflows import build_plan

    plan = build_plan(TaskCreate(title="published code", workflow_type=workflow, include_review=True))
    task = {"id": "T-33", "repo": "app", "workflow_type": workflow, "plan": plan,
            "current_stage": dev_stage, "permission_mode": "workspace-write"}
    dev = await git_env.mgr.prepare(task)
    (dev.workdir / "feature.py").write_text("published = True\n")
    artifacts = await git_env.mgr.publish(dev, task)
    expected = artifacts["commit_sha"]
    # A local branch can contain newer unpublished work; review must use origin.
    (dev.workdir / "feature.py").write_text("unpublished = True\n")
    _git(dev.workdir, "add", "feature.py")
    _git(dev.workdir, "commit", "-m", "local work")
    _git(git_env.repo, "config", "remote.origin.fetch", "+refs/heads/main:refs/remotes/origin/main")
    _git(git_env.repo, "update-ref", "-d", "refs/remotes/origin/agent/T-33")
    # Refresh the comparison base as well as the task branch during prepare.
    old_base = _git(git_env.repo, "rev-parse", "main")
    (git_env.repo / "README.md").write_text("updated main\n")
    _git(git_env.repo, "add", "README.md")
    _git(git_env.repo, "commit", "-m", "advance base")
    _git(git_env.repo, "push", "origin", "main")
    _git(git_env.repo, "update-ref", "refs/remotes/origin/main", old_base)
    task.update(current_stage=review_stage, permission_mode="readonly")
    if source == "artifacts":
        task["artifacts"] = artifacts
    else:
        task["session_refs"] = {dev_stage: {"commit_sha": expected}}
    review = await git_env.mgr.prepare(task)
    assert _git(review.workdir, "rev-parse", "HEAD") == expected
    assert _git(review.workdir, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"
    assert (review.workdir / "feature.py").read_text() == "published = True\n"
    assert _git(git_env.repo, "rev-parse", "origin/main") == _git(git_env.repo, "rev-parse", "main")


async def test_research_worktree_readonly_never_pushes(git_env):
    task = {
        "id": "T-3",
        "repo": "app",
        "base_branch": "main",
        "current_stage": "research",
        "permission_mode": "readonly",
    }
    h = await git_env.mgr.prepare(task)
    assert h.workdir.name == "T-3-research"
    assert (h.workdir / "README.md").exists()
    assert await git_env.mgr.publish(h, task, require_remote=True) == {}


async def test_non_git_task_uses_scratch_dir(git_env):
    task = {"id": "T-4", "repo": None, "current_stage": "execute", "permission_mode": "workspace-write"}
    h = await git_env.mgr.prepare(task)
    assert not h.is_git and h.workdir.exists() and h.workdir.name == "T-4"
    assert await git_env.mgr.publish(h, task, require_remote=True) == {}


async def test_unlisted_repo_raises(git_env):
    with pytest.raises(WorktreeError, match="allowlist"):
        await git_env.mgr.prepare({"id": "T-5", "repo": "secret", "permission_mode": "workspace-write"})


@pytest.mark.parametrize("remote_state", ["missing", "behind", "matches"])
async def test_finalize_checkpoint_repairs_remote_then_reads_back(git_env, monkeypatch, remote_state):
    task = {"id": "T-20", "repo": "app", "current_stage": "execute",
            "permission_mode": "workspace-write"}
    handle = await git_env.mgr.prepare(task)
    ref = f"refs/heads/{handle.branch_name}"
    if remote_state == "behind":
        _git(handle.workdir, "push", "origin", f"HEAD:{ref}")
    (handle.workdir / "feature.py").write_text("x = 1\n")
    _git(handle.workdir, "add", "feature.py")
    _git(handle.workdir, "commit", "-m", "feature")
    sha = _git(handle.workdir, "rev-parse", "HEAD")
    if remote_state == "matches":
        _git(handle.workdir, "push", "origin", f"HEAD:{ref}")
    else:
        assert not _git(handle.workdir, "ls-remote", "origin", ref).startswith(sha)
    # The mandatory checkpoint must heal even with optional auto-push disabled.
    git_env.mgr.auto_push = False
    calls = []
    real_git = git_env.mgr._git

    async def record_git(cwd, *args, **kw):
        if args[0] in {"push", "ls-remote"}:
            calls.append(args[0])
        return await real_git(cwd, *args, **kw)

    monkeypatch.setattr(git_env.mgr, "_git", record_git)
    artifacts = await git_env.mgr.publish(handle, task, require_remote=True)
    assert calls == (["ls-remote"] if remote_state == "matches" else ["ls-remote", "push", "ls-remote"])
    assert artifacts["pushed"] is True
    assert artifacts["commit_sha"] == sha
    assert artifacts["push_checkpoint"] == {
        "branch_name": handle.branch_name, "local_sha": sha, "remote_sha": sha, "error": None,
    }
    assert _git(handle.workdir, "rev-parse", "--abbrev-ref", "@{upstream}") == f"origin/{handle.branch_name}"
    assert _git(git_env.repo, "ls-remote", "origin", ref).split()[0] == sha


@pytest.mark.parametrize("failure", ["reject", "no_origin", "non_fast_forward"])
async def test_finalize_checkpoint_reports_push_failure_without_force(git_env, failure):
    task = {"id": "T-21", "repo": "app", "current_stage": "execute",
            "permission_mode": "workspace-write"}
    handle = await git_env.mgr.prepare(task)
    ref = f"refs/heads/{handle.branch_name}"
    if failure == "non_fast_forward":
        _git(handle.workdir, "push", "origin", f"HEAD:{ref}")
        (handle.workdir / "remote.py").write_text("remote\n")
        _git(handle.workdir, "add", "remote.py")
        _git(handle.workdir, "commit", "-m", "remote commit")
        _git(handle.workdir, "push", "origin", f"HEAD:{ref}")
        # Move only this temporary fixture's local ref behind the remote.
        _git(handle.workdir, "reset", "--hard", "HEAD~1")
    elif failure == "reject":
        hook = git_env.origin / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o755)
    else:
        _git(handle.workdir, "remote", "remove", "origin")
    sha = _git(handle.workdir, "rev-parse", "HEAD")
    with pytest.raises(FinalizePushError, match="finalize_push_failed") as error:
        await git_env.mgr.publish(handle, task, require_remote=True)
    checkpoint = error.value.checkpoint
    assert checkpoint.branch_name == handle.branch_name
    assert checkpoint.local_sha == sha
    assert "git push failed" in checkpoint.error
    assert error.value.artifacts["pushed"] is False
    assert error.value.artifacts["commit_sha"] == sha
    if failure == "non_fast_forward":
        assert _git(git_env.origin, "rev-parse", ref) != sha


@pytest.mark.parametrize("readback", ["missing", "different", "error"])
async def test_finalize_checkpoint_requires_readback_after_successful_push(git_env, monkeypatch, readback):
    task = {"id": "T-22", "repo": "app", "current_stage": "dev",
            "permission_mode": "workspace-write"}
    handle = await git_env.mgr.prepare(task)
    real_git = git_env.mgr._git
    reads = 0

    async def change_readback(cwd, *args, **kw):
        nonlocal reads
        if args[0] == "ls-remote":
            reads += 1
            if reads == 2:
                if readback == "error":
                    return 128, "", "unavailable"
                return 0, (f"{'0' * 40}\trefs/heads/{handle.branch_name}" if readback == "different" else ""), ""
        return await real_git(cwd, *args, **kw)

    monkeypatch.setattr(git_env.mgr, "_git", change_readback)
    with pytest.raises(FinalizePushError) as error:
        await git_env.mgr.publish(handle, task, require_remote=True)
    assert reads == 2
    assert error.value.checkpoint.error
    assert error.value.artifacts["pushed"] is False


async def test_publish_auto_commits_uncommitted_files_without_git_identity(git_env):
    # Simulate a bare server with no local git user.name / user.email configured.
    _git(git_env.repo, "config", "--unset", "user.name")
    _git(git_env.repo, "config", "--unset", "user.email")

    task = {
        "id": "T-6",
        "repo": "app",
        "base_branch": "main",
        "current_stage": "dev",
        "permission_mode": "workspace-write",
    }
    h = await git_env.mgr.prepare(task)
    # Agent creates HELLO.md but does not run git add / git commit
    (h.workdir / "HELLO.md").write_text("hello agent\n", encoding="utf-8")

    artifacts = await git_env.mgr.publish(h, task)
    assert artifacts["auto_committed"] is True
    assert artifacts["pushed"] is True
    assert artifacts["changed_files"] == ["HELLO.md"]
    assert _git(h.workdir, "status", "--porcelain") == ""
    assert "HELLO.md" in _git(git_env.origin, "ls-tree", "--name-only", "-r", "agent/T-6")


async def test_auto_commit_warns_for_stray_artifacts_except_existing_static_dirs(git_env):
    for filename in ("web/static/site.css", "assets/logo.svg", "existing_report.md"):
        path = git_env.repo / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("baseline\n")
    _git(git_env.repo, "add", ".")
    _git(git_env.repo, "commit", "-m", "existing assets")
    _git(git_env.repo, "push", "origin", "main")
    task = {
        "id": "T-9", "repo": "app", "base_branch": "main",
        "current_stage": "dev", "permission_mode": "workspace-write",
    }
    h = await git_env.mgr.prepare(task)
    suspect = [
        "REPORT.md", "evidence/验证 screen.png", "evidence/photo.JPG",
        "evidence/shot.jpeg", "evidence/screenshot.txt", "new/images/shot.png",
        "evidence/multi\nline report.md",
    ]
    legitimate = [
        "feature.py", "report.py", "docs/design.md", "existing_report.md",
        "web/static/new/icon.png", "assets/new-logo.jpg",
    ]
    for filename in suspect + legitimate:
        path = h.workdir / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("new content\n")

    artifacts = await git_env.mgr.publish(h, task)

    warnings = artifacts["auto_commit_warnings"]
    assert len(warnings) == len(suspect)
    for filename in suspect:
        assert any(repr(filename) in warning for warning in warnings)
    for filename in legitimate:
        assert not any(repr(filename) in warning for warning in warnings)
    assert all(str(h.output_dir) in warning for warning in warnings)
    assert artifacts["auto_committed"] and artifacts["pushed"]
    assert _git(h.workdir, "status", "--porcelain") == ""


async def test_research_and_non_git_publish_collects_output_files(git_env):
    # 1) Non-repo research task gets writable scratch output_dir and collects created files
    non_repo = {
        "id": "T-7",
        "repo": None,
        "current_stage": "research",
        "permission_mode": "readonly",
    }
    h1 = await git_env.mgr.prepare(non_repo)
    assert not h1.is_git
    assert h1.output_dir == h1.workdir
    report = h1.workdir / "report.md"
    report.write_text("# Report\ncontent\n", encoding="utf-8")
    # Hidden files (like .agents/mcp_config.json or .DS_Store) are ignored
    (h1.workdir / ".agents").mkdir()
    (h1.workdir / ".agents" / "mcp_config.json").write_text("{}", encoding="utf-8")
    (h1.workdir / ".DS_Store").write_text("x", encoding="utf-8")

    art1 = await git_env.mgr.publish(h1, non_repo)
    assert art1["output_dir"] == str(h1.workdir.resolve())
    assert art1["output_files"] == [str(report.resolve())]

    # 2) Repo-attached research task has detached git worktree + writable scratch output_dir
    repo_res = {
        "id": "T-8",
        "repo": "app",
        "base_branch": "main",
        "current_stage": "research",
        "permission_mode": "readonly",
    }
    h2 = await git_env.mgr.prepare(repo_res)
    assert h2.is_git and h2.workdir.name == "T-8-research"
    assert h2.output_dir is not None and h2.output_dir.exists()
    assert h2.output_dir != h2.workdir
    out_file = h2.output_dir / "notes.md"
    out_file.write_text("findings\n", encoding="utf-8")

    art2 = await git_env.mgr.publish(h2, repo_res)
    assert art2["output_dir"] == str(h2.output_dir.resolve())
    assert art2["output_files"] == [str(out_file.resolve())]
    assert "pushed" not in art2


async def test_design_worktree_and_outputs_are_isolated_from_development(git_env):
    task = {
        "id": "T-10", "repo": "app", "workflow_type": "design_first", "base_branch": "main",
        "current_stage": "design", "permission_mode": "readonly",
    }
    design = await git_env.mgr.prepare(task)
    assert design.workdir.name == "T-10-design" and design.branch_name is None
    assert _git(design.workdir, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"
    assert design.output_dir == git_env.tmp / "scratch" / "T-10" / "design"
    preview = design.output_dir / "preview.html"
    preview.write_text("<h1>Design preview</h1>")
    # Even a stray repo edit in the design checkout can never be auto-committed
    # or carried into the feature branch by publish/prepare.
    (design.workdir / "stray-design.txt").write_text("do not publish")
    artifacts = await git_env.mgr.publish(design, task)
    assert artifacts == {"output_dir": str(design.output_dir), "output_files": [str(preview)]}
    assert "agent/T-10" not in _git(git_env.origin, "branch")
    develop_task = {**task, "current_stage": "develop", "permission_mode": "workspace-write"}
    develop = await git_env.mgr.prepare(develop_task)
    assert develop.workdir.name == "T-10" and develop.branch_name == "agent/T-10"
    assert develop.output_dir == git_env.tmp / "scratch" / "T-10" / "develop"
    assert not (develop.workdir / "stray-design.txt").exists()
    assert await git_env.mgr.publish(develop, develop_task)
    assert "output_files" not in await git_env.mgr.publish(develop, develop_task)
    reworked = await git_env.mgr.prepare(task)
    assert not (reworked.workdir / "stray-design.txt").exists()
    assert preview.exists()
    assert _git(develop.workdir, "status", "--porcelain") == ""


async def test_non_repo_design_first_stage_outputs_are_separate(git_env):
    task = {"id": "T-11", "workflow_type": "design_first", "permission_mode": "readonly", "current_stage": "design"}
    design = await git_env.mgr.prepare(task)
    develop = await git_env.mgr.prepare({**task, "current_stage": "develop", "permission_mode": "workspace-write"})
    assert design.workdir == git_env.tmp / "scratch" / "T-11" / "design"
    assert develop.workdir == git_env.tmp / "scratch" / "T-11" / "develop"


async def test_frozen_qc_policy_uses_task_branch_and_stage_scratch_without_publish(git_env):
    from shared.models import TaskCreate
    from shared.workflows import build_plan
    from worker.prompt import build_prompt
    from worker.adapters.cue_webhook import build_cloudevents_payload

    plan = build_plan(TaskCreate(title="UI bug", workflow_type="bug_ui", acceptance_executor="codex"))
    task = {"id": "T-90", "title": "UI bug", "repo": "app", "base_branch": "main",
            "workflow_type": "bug_ui", "plan": plan, "stage_routes": {},
            "current_stage": "dev", "permission_mode": "workspace-write"}
    dev = await git_env.mgr.prepare(task)
    (dev.workdir / "fix.py").write_text("fixed = True\n")
    published = await git_env.mgr.publish(dev, task)
    before = _git(dev.workdir, "rev-parse", "HEAD")
    task.update(current_stage="qc_verify", permission_mode="readonly", artifacts=published)
    qc = await git_env.mgr.prepare(task)
    assert qc.workdir != dev.workdir and qc.workdir.name == "T-90-qc_verify"
    assert (qc.workdir / "fix.py").read_text() == "fixed = True\n"
    assert _git(qc.workdir, "rev-parse", "HEAD") == before
    assert _git(qc.workdir, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"
    assert qc.output_dir == git_env.tmp / "scratch" / "T-90" / "qc_verify"
    (qc.output_dir / "evidence.txt").write_text("browser passed")
    for resume in (False, True):
        prompt = build_prompt(task, qc, is_resume=resume)
        assert "Role: qc" in prompt and "verdict=approved or changes_requested" in prompt
        assert "stage_history" in prompt and str(qc.output_dir) in prompt
    payload, _ = build_cloudevents_payload(task, stage="qc_verify", claim_id="attempt", dispatch_id="dispatch", handle=qc)
    assert payload["data"]["stage_config"]["requires_verdict"] is True
    assert payload["data"]["upstream_artifacts"]["commit_sha"] == published["commit_sha"]
    assert "get_my_task" in payload["data"]["instructions"]
    evidence = await git_env.mgr.publish(qc, task)
    assert evidence["output_files"] == [str(qc.output_dir / "evidence.txt")]
    assert "auto_committed" not in evidence and "pushed" not in evidence
    assert _git(dev.workdir, "rev-parse", "HEAD") == before
    task.update(current_stage="qc_repro")
    repro = await git_env.mgr.prepare(task)
    assert not (repro.workdir / "fix.py").exists()  # pre-confirmation uses the base
    assert repro.output_dir == git_env.tmp / "scratch" / "T-90" / "qc_repro"
