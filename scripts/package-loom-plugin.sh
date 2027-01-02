#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"
plugin_dir="${repo_root}/plugins/loom"

if [[ "$#" -gt 1 ]]; then
  printf 'Usage: %s [output.zip]\n' "$0" >&2
  exit 2
fi

if [[ ! -f "${plugin_dir}/plugin.json" || ! -f "${plugin_dir}/mcp_config.json" ]]; then
  printf 'Loom plugin files are missing under %s\n' "$plugin_dir" >&2
  exit 1
fi

requested_output="${1:-${repo_root}/loom-plugin.zip}"
output_parent="$(dirname -- "$requested_output")"
mkdir -p -- "$output_parent"
output_parent="$(cd -- "$output_parent" && pwd)"
output_path="${output_parent}/$(basename -- "$requested_output")"

case "$output_path" in
  "${plugin_dir}"/*)
    printf 'Output must be outside the plugin source directory\n' >&2
    exit 2
    ;;
esac

if ! command -v python3 >/dev/null 2>&1; then
  printf 'Python 3 is required to package the Loom plugin\n' >&2
  exit 1
fi

temporary_archive="$(mktemp "${output_path}.tmp.XXXXXX")"
trap 'rm -f -- "$temporary_archive"' EXIT

python3 - "$plugin_dir" "$temporary_archive" <<'PY'
from pathlib import Path
import sys
import zipfile

plugin_dir = Path(sys.argv[1])
archive_path = Path(sys.argv[2])
files = sorted(plugin_dir.rglob("*"))
symlinks = [path for path in files if path.is_symlink()]
if symlinks:
    names = ", ".join(path.relative_to(plugin_dir).as_posix() for path in symlinks)
    raise SystemExit(f"Refusing symlinks in plugin package: {names}")

files = [path for path in files if path.is_file()]
if not files:
    raise SystemExit("The Loom plugin directory is empty")

with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
    for path in files:
        archive.write(path, path.relative_to(plugin_dir).as_posix())

with zipfile.ZipFile(archive_path, "r") as archive:
    bad_member = archive.testzip()
    if bad_member is not None:
        raise SystemExit(f"Invalid archive member: {bad_member}")
    if "plugin.json" not in archive.namelist():
        raise SystemExit("The archive does not contain plugin.json at its root")
PY

mv -f -- "$temporary_archive" "$output_path"
trap - EXIT
printf 'Created %s\n' "$output_path"
