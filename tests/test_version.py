from __future__ import annotations

from importlib import metadata
from pathlib import Path
import sqlite3
import subprocess

import pytest

from server.db import Database
from shared import version
from shared.version import VersionInfo, get_runtime_version, resolve_version, versions_differ


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(root), *args], check=True, capture_output=True, text=True,
    ).stdout.strip()


def checkout(root: Path) -> str:
    root.mkdir()
    git(root, "init", "-b", "main")
    git(root, "-c", "user.name=Test", "-c", "user.email=test@example.com",
        "commit", "--allow-empty", "-m", root.name)
    return git(root, "rev-parse", "HEAD")[:12]


@pytest.fixture
def roots(tmp_path, monkeypatch):
    code, work = tmp_path / "code", tmp_path / "work"
    code.mkdir()
    work.mkdir()
    monkeypatch.setattr(version.metadata, "version", lambda name: "0.1.0")
    return code, work


def test_git_checkout_wins_over_version_file_and_unrelated_cwd(tmp_path, monkeypatch):
    code, work = tmp_path / "code", tmp_path / "work"
    sha = checkout(code)
    checkout(work)
    (code / "VERSION").write_text("abcdef123456\n")
    monkeypatch.setattr(version.metadata, "version", lambda name: "0.1.0")
    assert resolve_version(code_dir=code, work_dir=work) == VersionInfo(
        sha=sha, package_version="0.1.0",
    )


def test_git_worktree_file_and_working_directory_fallback(tmp_path):
    source = tmp_path / "source"
    sha = checkout(source)
    worktree = tmp_path / "worktree"
    git(source, "worktree", "add", "--detach", str(worktree))
    assert (worktree / ".git").is_file()
    assert resolve_version(code_dir=worktree, work_dir=tmp_path).sha == sha
    assert resolve_version(code_dir=tmp_path, work_dir=worktree).sha == sha


@pytest.mark.parametrize("location", ["code", "work"])
def test_version_file_without_git(roots, location):
    code, work = roots
    target = code if location == "code" else work
    (target / "VERSION").write_text("ABCDEF1234567890ABCDEF1234567890ABCDEF12AA\n")
    assert resolve_version(code_dir=code, work_dir=work) == VersionInfo(
        sha="abcdef123456", package_version="0.1.0",
    )


def test_no_git_or_version_and_no_installed_package(roots, monkeypatch):
    def not_installed(name):
        raise metadata.PackageNotFoundError(name)

    monkeypatch.setattr(version.metadata, "version", not_installed)
    assert resolve_version(code_dir=roots[0], work_dir=roots[1]) == VersionInfo()


@pytest.mark.parametrize("error", [FileNotFoundError(), subprocess.TimeoutExpired("git", 3),
                                      subprocess.CalledProcessError(128, "git")])
def test_unavailable_or_broken_git_falls_back_to_version(roots, monkeypatch, error):
    code, work = roots
    (code / ".git").mkdir()
    (code / "VERSION").write_text("abcdef123456\n")

    def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr(version.subprocess, "run", fail)
    assert resolve_version(code_dir=code, work_dir=work).sha == "abcdef123456"


@pytest.mark.parametrize("content", ["", "unknown", "v0.1.0", "not-a-sha", "abcdef1\n1234567"])
def test_invalid_version_file_is_unknown(roots, content):
    code, work = roots
    (code / "VERSION").write_text(content)
    assert resolve_version(code_dir=code, work_dir=work).sha == "unknown"


def test_runtime_version_is_cached_across_checkout_changes(roots, monkeypatch):
    code, work = roots
    (code / "VERSION").write_text("abcdef123456\n")
    monkeypatch.setattr(version, "__file__", str(code / "shared" / "version.py"))
    monkeypatch.chdir(work)
    get_runtime_version.cache_clear()
    try:
        initial = get_runtime_version()
        (code / "VERSION").write_text("123456abcdef\n")
        assert get_runtime_version() is initial
        assert initial.sha == "abcdef123456"
        get_runtime_version.cache_clear()
        assert get_runtime_version().sha == "123456abcdef"
    finally:
        get_runtime_version.cache_clear()


@pytest.mark.parametrize("worker,hub,expected", [
    (VersionInfo(sha="abcdef123456", package_version="0.0.1"),
     VersionInfo(sha="abcdef123456", package_version="0.1.0"), False),
    (VersionInfo(sha="123456abcdef", package_version="0.1.0"),
     VersionInfo(sha="abcdef123456", package_version="0.1.0"), True),
    (VersionInfo(sha="abcdef1"), VersionInfo(sha="abcdef123456"), False),
    (VersionInfo(package_version="0.0.1"),
     VersionInfo(sha="abcdef123456", package_version="0.1.0"), True),
    (VersionInfo(sha="abcdef123456", package_version="0.1.0"),
     VersionInfo(package_version="0.1.0"), False),
    (VersionInfo(package_version="0.1.0"), VersionInfo(package_version="0.1.0"), False),
    (VersionInfo(sha="invalid", package_version="0.0.1"),
     VersionInfo(sha="abcdef123456", package_version="0.1.0"), True),
    (None, VersionInfo(sha="abcdef123456", package_version="0.1.0"), None),
    (VersionInfo(), VersionInfo(sha="abcdef123456", package_version="0.1.0"), None),
    (VersionInfo(sha="abcdef123456"), VersionInfo(package_version="0.1.0"), None),
    (VersionInfo(package_version=""), VersionInfo(package_version="0.1.0"), None),
    (VersionInfo(package_version="unknown"), VersionInfo(package_version="0.1.0"), None),
])
def test_version_comparison(worker, hub, expected):
    assert versions_differ(worker, hub) is expected


def test_existing_worker_database_migrates_and_persists_latest_report(tmp_path):
    path = tmp_path / "production-shaped.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE workers (id TEXT PRIMARY KEY, name TEXT, "
            "capabilities_json TEXT NOT NULL DEFAULT '[]', max_concurrency INTEGER NOT NULL DEFAULT 1, "
            "running_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'online', "
            "last_heartbeat_at TEXT, metadata_json TEXT NOT NULL DEFAULT '{}')"
        )
        connection.execute("INSERT INTO workers(id, name, metadata_json) VALUES ('legacy', 'Old worker', '{\"os\":\"test\"}')")
    db = Database(str(path))
    old = db.list_workers()[0]
    assert old["version"] is None
    assert old["name"] == "Old worker" and old["metadata"] == {"os": "test"}
    reported = VersionInfo(sha="abcdef123456", package_version="0.1.0").model_dump()
    db.heartbeat("legacy", "Updated worker", ["codex"], 2, [], {}, 60, version=reported)
    db.close()
    # Opening again proves both persistence and an idempotent schema upgrade.
    db = Database(str(path))
    try:
        assert db.list_workers()[0]["version"] == reported
        # A restarted/downgraded old worker must clear a previous process's report.
        db.heartbeat("legacy", None, ["codex"], 1, [], {}, 60)
        assert db.list_workers()[0]["version"] is None
    finally:
        db.close()
