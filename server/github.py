"""Bounded GitHub PR requests. Errors deliberately exclude response/exception text.

Only this client receives the Hub's PAT; workers never need GitHub API credentials.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import httpx

from shared.models import PRState
from shared.workflows import legacy_plan, task_stage

from .config import Settings


class GitHubError(ValueError):
    """A safe, credential-free failure reason suitable for task events."""


@dataclass(frozen=True)
class PullRequest:
    number: int
    url: str
    state: PRState
    base: str
    head_sha: str | None = None


@dataclass(frozen=True)
class BranchComparison:
    has_diff: bool
    base_sha: str
    head_sha: str


def code_branch(task: dict[str, Any]) -> str | None:
    branch = task["artifacts"].get("branch_name")
    return branch if task.get("repo") and isinstance(branch, str) and branch.strip() else None


def has_write_stage(task: dict[str, Any]) -> bool:
    """Whether this task plan contains a stage that writes repository code."""
    plan = task.get("plan") or legacy_plan(task)
    return any(
        task_stage(task, stage["name"]).default_permission == "workspace-write"
        for stage in plan.get("stages", [])
    )


def requires_published_task_branch(task: dict[str, Any]) -> bool:
    """Whether PR eligibility needs a verified task-owned branch artifact.

    Research tasks and plans without any code-writing stage normally use a
    detached checkout or scratch output. A report's arbitrary branch name is
    not enough to turn those tasks into code submissions. A task-owned branch
    must be both the expected ref and marked published by the worker.
    """
    return (task.get("workflow_type") == "research"
            or not has_write_stage(task))


def task_pr_branch(task: dict[str, Any]) -> str | None:
    """Return a branch eligible for the task's PR gate, if one exists."""
    branch = code_branch(task)
    if branch is None:
        return None
    if requires_published_task_branch(task):
        expected = f"agent/{task['id']}"
        if branch != expected or task["artifacts"].get("pushed") is not True:
            return None
    return branch


def target_base(task: dict[str, Any]) -> str:
    return task.get("integration_branch") or task.get("pr_base") or task.get("base_branch") or "main"


class GitHubClient:
    def __init__(self, settings: Settings):
        self.settings = settings

    @property
    def enabled(self) -> bool:
        return bool(self.settings.github_token.get_secret_value())

    def repository(self, repo: str) -> str:
        slug = self.settings.github_repos.get(repo, repo if "/" in repo else "")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", slug):
            raise GitHubError("GitHub repository mapping missing or invalid; configure GITHUB_REPOS")
        return slug

    @staticmethod
    def pr_url(repository: str, number: int) -> str:
        return f"https://github.com/{repository}/pull/{number}"

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        try:
            headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
            token = self.settings.github_token.get_secret_value()
            if token:
                headers["Authorization"] = f"Bearer {token}"
            with httpx.Client(
                base_url="https://api.github.com", timeout=5.0, follow_redirects=False,
                headers=headers,
            ) as client:
                response = client.request(method, path, **kwargs)
            if not response.is_success:
                raise GitHubError(f"GitHub API HTTP {response.status_code}")
            return response.json()
        except httpx.HTTPError:
            raise GitHubError("GitHub API request failed (network or timeout)") from None
        except (ValueError, TypeError) as exc:
            if isinstance(exc, GitHubError):
                raise
            raise GitHubError("GitHub API returned invalid JSON") from None

    def _pull(self, data: Any, repo: str, head: str, base: str, number: int | None = None) -> PullRequest:
        try:
            n = data["number"]
            if type(n) is not int or n <= 0 or (number is not None and n != number):
                raise ValueError
            if (data["head"]["ref"] != head or data["base"]["ref"] != base
                    or data["base"]["repo"]["full_name"].lower() != repo.lower()
                    or data["head"]["repo"]["full_name"].lower() != repo.lower()):
                raise ValueError
            if data["state"] not in {"open", "closed"}:
                raise ValueError
            state = PRState.MERGED if data.get("merged_at") or data.get("merged") is True else PRState(data["state"])
            return PullRequest(n, self.pr_url(repo, n), state, base, data["head"].get("sha"))
        except (KeyError, TypeError, ValueError, AttributeError):
            raise GitHubError("GitHub PR response does not match task repository/head/base/number") from None

    def find(self, repo: str, head: str, base: str) -> PullRequest | None:
        data = self._request("GET", f"/repos/{repo}/pulls", params={
            "head": f"{repo.split('/')[0]}:{head}", "base": base, "state": "all",
            "sort": "created", "direction": "desc", "per_page": 1,
        })
        if not isinstance(data, list):
            raise GitHubError("GitHub PR list response is invalid")
        return self._pull(data[0], repo, head, base) if data else None

    def ensure(self, repo: str, head: str, base: str, title: str, body: str,
               commit_sha: str | None = None) -> PullRequest:
        # Recover manual creation and the POST-succeeded/Hub-commit-lost window.
        existing = self.find(repo, head, base)
        if existing and not (existing.state == PRState.MERGED and commit_sha and existing.head_sha != commit_sha):
            return existing
        try:
            data = self._request("POST", f"/repos/{repo}/pulls", json={
                "head": head, "base": base, "title": title, "body": body,
            })
        except GitHubError:
            # Also handles two Hub requests racing to create the same PR.
            existing = self.find(repo, head, base)
            if existing and not (existing.state == PRState.MERGED and commit_sha and existing.head_sha != commit_sha):
                return existing
            raise
        return self._pull(data, repo, head, base)

    def get(self, repo: str, number: int, head: str, base: str) -> PullRequest:
        return self._pull(self._request("GET", f"/repos/{repo}/pulls/{number}"), repo, head, base, number)

    def verify_release(
        self, repo: str, number: int, head: str, base: str, head_sha: str,
        merge_sha: str, deployed_sha: str | None,
    ) -> PullRequest:
        """Read a merged PR and, for a separate version bump, prove ancestry."""
        data = self._request("GET", f"/repos/{repo}/pulls/{number}")
        pr = self._pull(data, repo, head, base, number)
        if (data["state"] != "closed" or data.get("merged") is not True
                or pr.head_sha != head_sha or data.get("merge_commit_sha") != merge_sha):
            raise GitHubError("PR was not merged at the attested head and merge commits")
        if deployed_sha and deployed_sha != merge_sha:
            comparison = self._request("GET", f"/repos/{repo}/compare/{merge_sha}...{deployed_sha}",
                                       params={"per_page": 1})
            try:
                if (comparison["base_commit"]["sha"] != merge_sha
                        or comparison["merge_base_commit"]["sha"] != merge_sha
                        or comparison["status"] != "ahead"):
                    raise ValueError
            except (KeyError, TypeError, ValueError):
                raise GitHubError("deployed commit does not descend from the merge") from None
        return pr

    def compare_branches(self, repo: str, base: str, head: str) -> BranchComparison:
        """Read current remote Git trees and ancestry, never executor claims.

        A branch behind the target has nothing to contribute even when their
        trees differ. Pin the ancestry comparison to the resolved commit IDs.
        """
        def branch_tree(branch: str) -> tuple[str, str]:
            encoded = quote(branch, safe="")
            data = self._request("GET", f"/repos/{repo}/branches/{encoded}")
            try:
                commit = data["commit"]
                commit_sha = commit["sha"]
                tree_sha = commit["commit"]["tree"]["sha"]
                if data["name"] != branch:
                    raise ValueError
                for value in (commit_sha, tree_sha):
                    if (not isinstance(value, str) or len(value) not in {40, 64}
                            or any(char not in "0123456789abcdef" for char in value)):
                        raise ValueError
            except (KeyError, TypeError, ValueError):
                raise GitHubError("GitHub branch response does not contain a valid commit tree") from None
            return commit_sha, tree_sha

        base_commit, base_tree = branch_tree(base)
        head_commit, head_tree = branch_tree(head)
        if base_commit == head_commit or base_tree == head_tree:
            return BranchComparison(False, base_commit, head_commit)
        data = self._request("GET", f"/repos/{repo}/compare/{base_commit}...{head_commit}",
                             params={"per_page": 1})
        # The URL pins the resolved head SHA; GitHub does not return head_commit.
        try:
            ahead = data["ahead_by"]
            if (data["base_commit"]["sha"] != base_commit
                    or type(ahead) is not int or ahead < 0
                    or data["status"] not in {"ahead", "behind", "diverged", "identical"}):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise GitHubError("GitHub comparison response does not contain valid ancestry") from None
        return BranchComparison(ahead > 0, base_commit, head_commit)
