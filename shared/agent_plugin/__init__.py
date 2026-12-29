"""Versioned worker plugin. Load only packaged resources, never the task checkout."""

import re
import tomllib
from importlib.resources import files


def reported_version(value: object) -> str | None:
    """Only expose the plugin's numeric version to Muse, never raw metadata."""
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,8}\.[0-9]{1,8}\.[0-9]{1,8}", value):
        return value
    return None


def _read(path: str) -> str:
    return files(__package__).joinpath(path).read_text(encoding="utf-8").strip()


# Snapshot the complete bundle together so a running worker never advertises a
# new version while still serving an earlier prompt or MCP definition.
_manifest = tomllib.loads(_read("plugin.toml"))
VERSION = reported_version(_manifest["version"])
if VERSION is None:
    raise ValueError("Invalid AgentTodo plugin version")
MCP = _manifest["mcp"]
HARNESSES = {
    name: tomllib.loads(_read(f"harnesses/{name}.toml"))
    for name in _manifest["harnesses"]
}
INSTRUCTIONS = {
    name: _read(f"instructions/{name}.md")
    for name in _manifest["instructions"] + [
        h["instructions"] for h in HARNESSES.values() if "instructions" in h
    ]
}


def _skill(name: str) -> str:
    metadata, separator, body = _read(f"skills/agenttodo-{name}/SKILL.md").partition("\n---\n")
    if not metadata.startswith("---\n") or not separator or not body.strip():
        raise ValueError(f"Invalid bundled AgentTodo skill: {name}")
    return body.strip()


SKILLS = {name: _skill(name) for name in _manifest["skills"]}


def harness_instructions(name: str) -> str:
    harness = HARNESSES[name]
    return INSTRUCTIONS[harness["instructions"]].format(
        completion=harness["completion"], credentials=SKILLS["credentials"],
    )


def mcp_url(hub_url: str) -> str:
    return hub_url.rstrip("/") + MCP["path"]


def codex_settings(hub_url: str) -> dict[str, str]:
    prefix = f"mcp_servers.{MCP['name']}."
    return {
        prefix + "url": mcp_url(hub_url),
        prefix + "bearer_token_env_var": MCP["bearer_token_env_var"],
        prefix + "default_tools_approval_mode": HARNESSES["codex"]["default_tools_approval_mode"],
    }
