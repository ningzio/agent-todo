#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
temporary_root=$(mktemp -d)
trap 'rm -rf "$temporary_root"' EXIT
fixture_root="$temporary_root/repo"
checker_path="$fixture_root/loom/scripts/check-ddl-review.py"

mkdir -p \
  "$fixture_root/loom/scripts" \
  "$fixture_root/loom/internal/platform/postgres/migrations/up" \
  "$fixture_root/loom/internal/platform/postgres/migrations/down" \
  "$fixture_root/loom/internal/store"
cp "$script_dir/check-ddl-review.py" "$checker_path"

cat > "$fixture_root/loom/internal/platform/postgres/migrations/up/0001_legacy.sql" <<'SQL'
CREATE TABLE IF NOT EXISTS legacy_records (id uuid NOT NULL);
SQL
cat > "$fixture_root/loom/internal/platform/postgres/migrations/down/0001_legacy.sql" <<'SQL'
DROP TABLE IF EXISTS legacy_records;
SQL

git -C "$fixture_root" init --quiet
git -C "$fixture_root" config user.name "DDL lint fixture"
git -C "$fixture_root" config user.email "ddl-lint-fixture@example.invalid"
git -C "$fixture_root" add loom
git -C "$fixture_root" commit --quiet -m "fixture base with grandfathered migration"

expect_failure() {
  local expected=$1
  local output
  if output=$(python3 "$checker_path" HEAD 2>&1); then
    printf 'FAIL expected DDL review checker to reject fixture containing %s\n' "$expected" >&2
    exit 1
  fi
  case "$output" in
    *"$expected"*) printf 'PASS rejected fixture: %s\n' "$expected" ;;
    *)
      printf 'FAIL checker rejected fixture for an unexpected reason\n%s\n' "$output" >&2
      exit 1
      ;;
  esac
}

cat > "$fixture_root/loom/internal/platform/postgres/migrations/up/0002_reviewed_records.sql" <<'SQL'
CREATE TABLE IF NOT EXISTS reviewed_records (id uuid NOT NULL);
SQL
cat > "$fixture_root/loom/internal/platform/postgres/migrations/down/0002_reviewed_records.sql" <<'SQL'
DROP TABLE IF EXISTS reviewed_records;
SQL
cat > "$fixture_root/loom/internal/store/reviewed_records_test.go" <<'GO'
package store

const testOnlyReference = "SELECT * FROM reviewed_records"
GO

expect_failure "missing DDL review marker"

cat > "$fixture_root/loom/internal/platform/postgres/migrations/up/0002_reviewed_records.sql" <<'SQL'
-- DDL-Review: task=T-872 reviewed-by=@reviewer
CREATE TABLE IF NOT EXISTS reviewed_records (id uuid NOT NULL);
SQL
expect_failure "migrations/down/0002_reviewed_records.sql: missing DDL review marker"

cat > "$fixture_root/loom/internal/platform/postgres/migrations/down/0002_reviewed_records.sql" <<'SQL'
-- DDL-Review: task=T-872 reviewed-by=@reviewer
DROP TABLE IF EXISTS reviewed_records;
SQL

expect_failure "new table 'reviewed_records' has no reference in changed non-test Go source"

cat > "$fixture_root/loom/internal/store/reviewed_records.go" <<'GO'
package store

type reviewed_records struct{}
GO

expect_failure "new table 'reviewed_records' has no reference in changed non-test Go source"

cat > "$fixture_root/loom/internal/store/reviewed_records.go" <<'GO'
package store

const reviewedRecordsQuery = "SELECT * FROM reviewed_records"
GO

python3 "$checker_path" HEAD
printf '%s\n' 'PASS normal migration with review marker and production reference'
