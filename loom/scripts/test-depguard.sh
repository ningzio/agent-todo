#!/usr/bin/env bash
set -euo pipefail

if ! command -v golangci-lint >/dev/null 2>&1; then
  printf 'golangci-lint is required for depguard fixture tests\n' >&2
  exit 127
fi
version_output=$(golangci-lint version)
case "$version_output" in
  *2.16.0*) ;;
  *)
    printf 'expected golangci-lint 2.16.0, got %s\n' "$version_output" >&2
    exit 1
    ;;
esac

module_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
module_path=github.com/ningzio/agent-todo/loom
temporary_root=$(mktemp -d)
trap 'rm -rf "$temporary_root"' EXIT

cases=(
  "api_transport|bad_import.go|loom|${module_path}/internal/transport/httpv1"
  "agent_to_graph|internal/agent/bad_import.go|agent|${module_path}/internal/graph"
  "graph_test_to_sched|internal/graph/bad_import_test.go|graph_test|${module_path}/internal/sched"
  "context_model_prefix|internal/context/bad_import.go|context|${module_path}/model/internalfake"
  "store_database_sql|internal/store/bad_import.go|store|database/sql"
  "model_http|model/bad_import.go|model|net/http"
  "model_nested_rpc|model/internalfake/bad_import.go|internalfake|net/rpc"
  "result_git_adapter|internal/result/bad_import.go|result|${module_path}/internal/adapters/git"
)

for test_case in "${cases[@]}"; do
  name=${test_case%%|*}
  remainder=${test_case#*|}
  source_path=${remainder%%|*}
  remainder=${remainder#*|}
  package_name=${remainder%%|*}
  import_path=${remainder#*|}
  case_root="$temporary_root/$name"

  mkdir -p "$case_root"
  cp -a "$module_root/." "$case_root/"
  case "$name" in
    api_transport)
      mkdir -p "$case_root/internal/transport/httpv1"
      printf 'package httpv1\n' > "$case_root/internal/transport/httpv1/doc.go"
      ;;
    context_model_prefix|model_nested_rpc)
      mkdir -p "$case_root/model/internalfake"
      printf 'package internalfake\n' > "$case_root/model/internalfake/doc.go"
      ;;
    result_git_adapter)
      mkdir -p "$case_root/internal/adapters/git"
      printf 'package git\n' > "$case_root/internal/adapters/git/doc.go"
      ;;
  esac

  source_file="$case_root/$source_path"
  mkdir -p "$(dirname "$source_file")"
  printf 'package %s\n\nimport _ "%s"\n' "$package_name" "$import_path" > "$source_file"

  lint_status=0
  lint_output=$(cd "$case_root" && golangci-lint run --enable-only=depguard ./... 2>&1) || lint_status=$?
  if [ "$lint_status" -ne 1 ]; then
    printf 'FAIL %s expected depguard exit 1, got %s\n%s\n' "$name" "$lint_status" "$lint_output" >&2
    exit 1
  fi
  case "$lint_output" in
    *depguard*) ;;
    *)
      printf 'FAIL %s did not report depguard\n%s\n' "$name" "$lint_output" >&2
      exit 1
      ;;
  esac
  case "$lint_output" in
    *"$import_path"*) ;;
    *)
      printf 'FAIL %s did not name the rejected import %s\n%s\n' "$name" "$import_path" "$lint_output" >&2
      exit 1
      ;;
  esac
  case "$lint_output" in
    *"$source_path"*) ;;
    *)
      printf 'FAIL %s did not name the fixture source %s\n%s\n' "$name" "$source_path" "$lint_output" >&2
      exit 1
      ;;
  esac
  printf 'PASS %s exit=%s import=%s\n%s\n' "$name" "$lint_status" "$import_path" "$lint_output"
done

printf 'PASS all %s depguard negative fixtures were rejected\n' "${#cases[@]}"
