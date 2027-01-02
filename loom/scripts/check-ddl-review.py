#!/usr/bin/env python3
"""Check review markers and production references for changed Loom migrations."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path


MIGRATIONS = Path("loom/internal/platform/postgres/migrations")
UP_MIGRATIONS = MIGRATIONS / "up"
DOWN_MIGRATIONS = MIGRATIONS / "down"
REVIEW_MARKER = re.compile(
    r"^-- DDL-Review: task=T-[1-9][0-9]* reviewed-by=@[A-Za-z0-9][A-Za-z0-9._-]{0,63}$"
)
CREATE_TABLE = re.compile(
    r"\bCREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+([A-Za-z_][A-Za-z0-9_]*)\b",
    re.IGNORECASE,
)


class CheckError(Exception):
    """A repository or policy check could not be completed."""


def git(root: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", *args],
        cwd=root,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if completed.returncode != 0:
        details = completed.stderr.strip() or completed.stdout.strip()
        raise CheckError(f"git {' '.join(args)} failed: {details}")
    return completed.stdout


def repository_root() -> Path:
    try:
        return Path(
            subprocess.check_output(
                ["git", "rev-parse", "--show-toplevel"],
                cwd=Path(__file__).resolve().parent,
                text=True,
            ).strip()
        )
    except (OSError, subprocess.CalledProcessError) as error:
        raise CheckError("run this check inside a Git worktree") from error


def nul_paths(value: str) -> set[str]:
    return {path for path in value.split("\0") if path}


def migration_paths(root: Path) -> set[str]:
    paths: set[str] = set()
    for directory in (UP_MIGRATIONS, DOWN_MIGRATIONS):
        absolute_directory = root / directory
        if absolute_directory.is_dir():
            paths.update(
                path.relative_to(root).as_posix()
                for path in absolute_directory.glob("*.sql")
                if path.is_file()
            )
    return paths


def base_migration_paths(root: Path, base: str) -> set[str]:
    return nul_paths(
        git(root, "ls-tree", "-r", "-z", "--name-only", base, "--", str(MIGRATIONS))
    )


def migration_tables(contents: str) -> set[str]:
    return {match.group(1).lower() for match in CREATE_TABLE.finditer(contents)}


def base_tables(root: Path, base: str, paths: set[str]) -> set[str]:
    tables: set[str] = set()
    for path in sorted(paths):
        if not path.startswith(f"{UP_MIGRATIONS}/"):
            continue
        contents = git(root, "show", f"{base}:{path}")
        tables.update(migration_tables(contents))
    return tables


def changed_paths(root: Path, base: str) -> tuple[set[str], set[str]]:
    tracked = nul_paths(git(root, "diff", "--no-ext-diff", "--name-only", "-z", base, "--"))
    untracked = nul_paths(
        git(root, "ls-files", "--others", "--exclude-standard", "-z")
    )
    return tracked | untracked, untracked


def is_migration_path(path: str) -> bool:
    if not path.endswith(".sql"):
        return False
    for directory in (UP_MIGRATIONS, DOWN_MIGRATIONS):
        prefix = f"{directory}/"
        if path.startswith(prefix):
            return "/" not in path.removeprefix(prefix)
    return False


def has_review_marker(path: Path) -> bool:
    try:
        first_line = path.read_text(encoding="utf-8").splitlines()[0]
    except (OSError, UnicodeError, IndexError):
        return False
    return REVIEW_MARKER.fullmatch(first_line) is not None


def changed_source_additions(
    root: Path, base: str, paths: set[str], untracked: set[str]
) -> str:
    additions: list[str] = []
    for path in sorted(paths):
        source_path = Path(path)
        if (
            not path.startswith("loom/")
            or source_path.suffix != ".go"
            or source_path.name.endswith("_test.go")
        ):
            continue
        absolute_path = root / source_path
        if not absolute_path.is_file():
            continue
        if path in untracked:
            contents = absolute_path.read_text(encoding="utf-8", errors="replace")
            additions.extend(contents.splitlines())
            continue

        diff = git(root, "diff", "--no-ext-diff", "--unified=0", base, "--", path)
        additions.extend(
            line[1:]
            for line in diff.splitlines()
            if line.startswith("+") and not line.startswith("+++")
        )

    return "\n".join(
        line
        for line in additions
        if not line.lstrip().startswith(("//", "/*", "*/", "* ", "--"))
    )


def table_is_referenced(table: str, source: str) -> bool:
    identifier = re.escape(table)
    table_identifier = rf"(?:{identifier}\b|[\"`]{identifier}[\"`])"
    sql_identifier = re.compile(
        rf"\b(?:FROM|JOIN|INTO|UPDATE)\s+"
        rf"(?:[A-Za-z_][A-Za-z0-9_]*\.)?(?<![A-Za-z0-9_]){table_identifier}",
        re.IGNORECASE,
    )
    return sql_identifier.search(source) is not None


def run_check(base_ref: str) -> int:
    root = repository_root()
    resolved_base = git(root, "rev-parse", "--verify", f"{base_ref}^{{commit}}").strip()
    merge_base = git(root, "merge-base", resolved_base, "HEAD").strip()
    if not merge_base:
        raise CheckError(f"no merge base between {base_ref} and HEAD")

    paths, untracked = changed_paths(root, merge_base)
    changed_migrations = sorted(
        path
        for path in paths
        if is_migration_path(path) and (root / path).is_file()
    )
    errors: list[str] = []
    for path in changed_migrations:
        if not has_review_marker(root / path):
            errors.append(
                f"{path}: missing DDL review marker on the first line "
                "(expected: -- DDL-Review: task=T-123 reviewed-by=@handle)"
            )

    baseline_paths = base_migration_paths(root, merge_base)
    baseline_tables = base_tables(root, merge_base, baseline_paths)
    current_tables: set[str] = set()
    for path in sorted(migration_paths(root)):
        if path.startswith(f"{UP_MIGRATIONS}/"):
            current_tables.update(
                migration_tables((root / path).read_text(encoding="utf-8"))
            )

    new_tables = sorted(current_tables - baseline_tables)
    source_additions = changed_source_additions(root, merge_base, paths, untracked)
    for table in new_tables:
        if not table_is_referenced(table, source_additions):
            errors.append(
                f"new table '{table}' has no reference in changed non-test Go source"
            )

    if errors:
        print("FAIL DDL review check")
        for error in errors:
            print(f"- {error}")
        return 1

    print(
        f"PASS DDL review check against {base_ref} at {merge_base}: "
        f"{len(changed_migrations)} changed migration file(s), "
        f"{len(new_tables)} new table(s)"
    )
    return 0


def main() -> int:
    base_ref = sys.argv[1] if len(sys.argv) > 1 else "origin/loom"
    if len(sys.argv) > 2:
        print("usage: check-ddl-review.py [base-ref]", file=sys.stderr)
        return 2
    try:
        return run_check(base_ref)
    except CheckError as error:
        print(f"ERROR DDL review check: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
