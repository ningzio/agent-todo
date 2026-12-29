"""Preflight supported Cue controls before reserving a worker or sending a hook."""

import re
from typing import Any

from shared.cue import cue_capabilities
from shared.workflows import StageDef

# Preserve existing machine pins. Recognize common unstructured QC requests
# too, because older briefs predate explicit capability declarations.
_MATRIX = re.compile(
    r"(?:四|4)格(?!漫画)|four[- ](?:cell|quadrant)|4[- ]cell|2\s*[x×]\s*2\s*(?:matrix|矩阵)",
    re.IGNORECASE,
)
_VIEWPORT = re.compile(
    r"(?:设置|切换|调整|指定|模拟|双|多)(?:并核实)?\s*(?:CSS\s*)?(?:视口|viewport)"
    r"|(?:set|resize|change|multiple|two)\s+(?:the\s+)?(?:CSS\s+)?viewports?"
    r"|\d{3,4}\s*[×x]\s*\d{3,4}.{0,32}\d{3,4}\s*[×x]\s*\d{3,4}",
    re.IGNORECASE,
)
_THEME = re.compile(
    r"(?:切换|设置|模拟|双|明暗|浅深|深浅)(?:系统)?主题|浅色?\s*[/与和、]\s*深"
    r"|(?:set|switch|change)\s+(?:the\s+)?theme|light\s*(?:/|and|&)\s*dark",
    re.IGNORECASE,
)
_NETWORK = re.compile(
    r"网络(?:层|事件|请求)?计数|请求数统计|network[- ](?:request[- ])?count",
    re.IGNORECASE,
)

# Optional minimum raw page capacity in a brief. Total file size is independent.
_PAGE_BYTES = re.compile(r"\battachment-max\s*[:=]\s*(\d+)", re.IGNORECASE)


_EXCLUDED = re.compile(
    r"(?:无需|不要求|不做|不必|不需要|不含|不测|without|no)\s*$", re.IGNORECASE
)


def cue_missing(required: list[str], *fields: str) -> list[str]:
    profile = cue_capabilities()
    missing = {name for name in required if profile.get(name) is False}
    for text in fields:
        for pattern, controls in (
            (_MATRIX, ("viewport", "theme")),
            (_VIEWPORT, ("viewport",)),
            (_THEME, ("theme",)),
            (_NETWORK, ("network-count",)),
        ):
            if any(
                not _EXCLUDED.search(text[max(0, m.start() - 16) : m.start()])
                for m in pattern.finditer(text)
            ):
                missing.update(name for name in controls if profile[name] is False)
    for text in (*required, *fields):
        for value in _PAGE_BYTES.findall(text):
            if len(value) > 10 or int(value) > profile["attachment-max"]:
                missing.add("attachment-max")
    return sorted(missing)


def cue_stage_missing(task: dict[str, Any], stage: StageDef) -> list[str]:
    return cue_missing(
        stage.required_capabilities,
        stage.label,
        stage.prompt_contract,
        task["title"],
        task.get("description") or "",
        task.get("acceptance_criteria") or "",
    )
