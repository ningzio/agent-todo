"""Explicit environment construction for agent CLI child processes."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

BASE_ENVIRONMENT_VARIABLES = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "TERM",
        "COLORTERM",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TZ",
        "TMPDIR",
    }
)
XDG_ENVIRONMENT_VARIABLES = frozenset(
    {"XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME"}
)
_ENVIRONMENT_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_environment_variable_names(names: Sequence[str]) -> list[str]:
    """Accept only exact environment variable names, never globs or shell syntax."""
    normalized: list[str] = []
    for name in names:
        if not isinstance(name, str) or not _ENVIRONMENT_NAME.fullmatch(name):
            raise ValueError("adapter environment pass-through entries must be exact variable names")
        if name not in normalized:
            normalized.append(name)
    return normalized


def build_adapter_environment(
    source: Mapping[str, str],
    *,
    injected: Mapping[str, str] | None = None,
    passthrough: Sequence[str] = (),
) -> dict[str, str]:
    """Build a minimal CLI environment, excluding inherited credentials by default."""
    allowed = BASE_ENVIRONMENT_VARIABLES | XDG_ENVIRONMENT_VARIABLES
    allowed |= set(validate_environment_variable_names(passthrough))
    environment = {key: source[key] for key in allowed if key in source}
    if injected:
        environment.update(injected)
    return environment
