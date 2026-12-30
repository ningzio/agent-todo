# Loom Go kernel scaffold

Loom lives on the long-running `loom` branch inside this repository. The existing Python system remains available as the legacy comparison path while P0 is evaluated. This scaffold does not remove or route work away from Python.

## Branch policy

- `main` remains the existing AgentTodo application branch.
- `loom` is the long-running Go development branch, initially based on `main` at `28ae37cd2b1b62778f071e9636d811eb26ee51be`.
- Task branches use names such as `agent/T-818` and start from the latest `loom` tip.
- Loom changes are proposed with a pull request whose base is `loom`. Do not force-push `loom` or merge Loom work into `main` before a separately approved transition.
- Python remains in place until a separate P0 GO decision and follow-up work authorize its removal.

## Module map

The Go module is rooted here at `github.com/ningzio/agent-todo/loom`.

| Path | Responsibility | Direct dependencies |
| --- | --- | --- |
| `model` | Stable IDs, revisions, fences, errors, and shared values | Standard library |
| `internal/agent` | Agent Card, skill, capability, and authorization rules | `model` |
| `internal/graph` | Workflow, Task, Attempt, and child-round transitions | `model` |
| `internal/sched` | Candidate filtering, ordering, and reservation decisions | `model` |
| `internal/context` | Versioned Input assembly and material query ports | `model` |
| `internal/result` | Result, checkpoint, and artifact validation rules | `model` |
| `internal/event` | Event, cursor, filtering, and subscription rules | `model` |
| `internal/store` | Transaction, locking, repository, and recovery ports | `model` |
| package `loom` | Public use-case API boundary and orchestration | `model` and the seven domain packages |
| `internal/platform/postgres` | Outer PostgreSQL and migration boundary | Database driver is added with the implementation stage |
| `cmd/loom`, `cmd/loom-cli` | Server and command-line entry points | Public API or wire client, added later |

The seven domain packages do not import each other. The root API is the orchestration boundary. Transport, Git, vendor SDKs, and database drivers stay outside the domain packages.

## Toolchain and checks

The locked versions are Go 1.27.5 and golangci-lint 2.16.0. The installer verifies the platform-specific archive digests recorded in `scripts/install-toolchain.sh`.

```sh
./scripts/install-toolchain.sh /tmp/loom-toolchain
export PATH="/tmp/loom-toolchain/go/bin:/tmp/loom-toolchain/golangci-lint:$PATH"
export GOTOOLCHAIN=local
golangci-lint config verify
golangci-lint run
go test ./...
./scripts/test-depguard.sh
```

`go test ./...` uses no PostgreSQL service. The eight depguard negative fixtures run separately and expect the configured linter to reject each import.

## Isolated PostgreSQL fixture

The Compose service uses the pinned PostgreSQL 18.7 image digest, database `loom_test`, and loopback port `55432`. It has no production connection, host data mount, or shared database volume. The build-tagged test checks the loopback port, queries the PostgreSQL 18.7 server, and applies the embedded bootstrap SQL through the fixture container.

```sh
docker compose --project-name loom-pg-fixture -f compose.pg.yaml up -d --wait
LOOM_PG_FIXTURE=1 go test -count=1 -tags=pg ./internal/platform/postgres
docker compose --project-name loom-pg-fixture -f compose.pg.yaml down --volumes --remove-orphans
```

`internal/platform/postgres.ApplyMigrations` is a small forward-only bootstrap seam. The current commands do not start a server or apply migrations automatically.

## Manual CI

`../.github/workflows/loom.yml` is `workflow_dispatch` only. It checks native ARM64 builds on `ubuntu-24.04-arm` and `macos-15`, and runs the PostgreSQL fixture on the Linux runner. Automatic triggers remain disabled until Actions capacity is confirmed.

GitHub requires the workflow file on the default branch for manual runs. The file is currently absent from `main`, so merging it into `loom` alone will not enable manual runs. Verify manual dispatch once the Actions quota and branch policy are approved.
