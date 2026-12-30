#!/usr/bin/env bash
set -euo pipefail

destination=${1:-"${TMPDIR:-/tmp}/loom-toolchain"}
go_version=1.27.5
golangci_version=2.16.0

case "$(uname -s):$(uname -m)" in
  Linux:aarch64|Linux:arm64)
    goos=linux
    goarch=arm64
    go_sha256=6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb
    golangci_sha256=528fd13315d32c624407cbd1f8e0193cbb469c3911ff5c998fbc5a40091e1066
    ;;
  Darwin:arm64)
    goos=darwin
    goarch=arm64
    go_sha256=fc3e42ad253316ca380b8c79650e5949a2070035240bcba14020400eef19d2b0
    golangci_sha256=8f3104e0d219eab74e020263cc3b7a19f5b8868bbf4778ccce2eaaa86bfe5bcf
    ;;
  *)
    printf 'unsupported toolchain platform %s/%s\n' "$(uname -s)" "$(uname -m)" >&2
    exit 1
    ;;
esac

verify_sha256() {
  expected=$1
  file=$2
  if command -v sha256sum >/dev/null 2>&1; then
    actual=$(sha256sum "$file")
  else
    actual=$(shasum -a 256 "$file")
  fi
  actual=${actual%% *}
  if [ "$actual" != "$expected" ]; then
    printf 'checksum mismatch for %s\n' "$file" >&2
    return 1
  fi
}

download_verified() {
  url=$1
  expected=$2
  file=$3
  curl --fail --location --retry 3 --silent --show-error --output "$file" "$url"
  verify_sha256 "$expected" "$file"
  printf 'verified %s\n' "$(basename "$file")"
}

mkdir -p "$destination"
if [ -e "$destination/go" ] || [ -e "$destination/golangci-lint" ]; then
  printf 'tool destination already contains an installation: %s\n' "$destination" >&2
  exit 1
fi
temporary_dir=$(mktemp -d "$destination/.install.XXXXXX")
trap 'rm -rf "$temporary_dir"' EXIT
go_archive="$temporary_dir/go${go_version}.${goos}-${goarch}.tar.gz"
golangci_archive="$temporary_dir/golangci-lint-${golangci_version}-${goos}-${goarch}.tar.gz"
download_verified "https://go.dev/dl/$(basename "$go_archive")" "$go_sha256" "$go_archive"
download_verified "https://github.com/golangci/golangci-lint/releases/download/v${golangci_version}/$(basename "$golangci_archive")" "$golangci_sha256" "$golangci_archive"

mkdir -p "$temporary_dir/golangci-lint"
tar -xzf "$go_archive" -C "$temporary_dir"
tar -xzf "$golangci_archive" --strip-components=1 -C "$temporary_dir/golangci-lint"
mv "$temporary_dir/go" "$destination/go"
mv "$temporary_dir/golangci-lint" "$destination/golangci-lint"

if [ -n "${GITHUB_PATH:-}" ]; then
  printf '%s\n' "$destination/go/bin" "$destination/golangci-lint" >> "$GITHUB_PATH"
fi

printf 'installed Go %s and golangci-lint %s under %s\n' "$go_version" "$golangci_version" "$destination"
