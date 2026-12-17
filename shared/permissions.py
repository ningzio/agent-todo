"""Stable permission atoms shared by workflow nodes and the agent registry."""

from __future__ import annotations


PERMISSION_GROUPS: dict[str, tuple[str, ...]] = {
    "task": (
        "task.create",
        "task.claim",
        "task.submit",
        "task.review",
        "task.cancel",
        "task.assign",
    ),
    "code": ("code.read", "code.write", "code.push"),
    "sensitive": ("pr.merge", "deploy"),
    "visibility": ("project.view",),
    "agent": ("agent.list", "agent.manage"),
}

PERMISSION_ATOMS = tuple(
    atom for group in PERMISSION_GROUPS.values() for atom in group
)
PERMISSION_SET = frozenset(PERMISSION_ATOMS)
# Keep this explicit so adding another sensitive atom cannot silently change
# the human-only candidate policy.
HUMAN_ONLY_PERMISSION_ATOMS = frozenset({"pr.merge", "deploy", "agent.manage"})


def validate_permissions(permissions: list[str] | tuple[str, ...]) -> None:
    unknown = sorted(set(permissions) - PERMISSION_SET)
    if unknown:
        raise ValueError(f"unknown permission atom(s): {', '.join(unknown)}")


def default_stage_permissions(
    *,
    role: str,
    executor: str,
    permission_mode: str,
    human_gate: bool,
) -> list[str]:
    """Return the compatibility permissions for a configured workflow node."""
    if human_gate or executor == "human":
        return ["task.review", "project.view"]

    required = ["task.claim", "task.submit"]
    if role == "reviewer":
        required.append("task.review")

    if permission_mode == "workspace-write":
        required.extend(("code.read", "code.write"))
    else:
        required.append("code.read")

    required.append("project.view")
    return required
