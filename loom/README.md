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

## Contract types and wire goldens

P0-2b encodes the shared contracts without adding a transport, persistence schema, or third-party dependency.

| Location | Contract |
| --- | --- |
| `model/types.go` | UUIDv4 IDs, `FenceRef`, revision/version/generation/fence/counter string encoding, and opaque recovery epoch/cursor strings. |
| `model/errors.go` | Registered application error codes, HTTP status and retryability defaults, and public-detail filtering. Hidden-scope `not_found` always has one generic message and no details. |
| `model/enums.go`, `model/transition.go` | Closed string enums and the generic, read-only transition-table API. Unknown enum values are rejected. |
| `internal/graph/contracts.go` | Workflow, Task, Attempt, Round, Resume, acceptance, and integration-generation transition matrices. |
| `internal/agent/contracts.go` | Agent instance, grant, and credential-ceiling matrices, plus the OAuth freshness candidate. |
| `internal/sched/contracts.go` | Assignment, subscription, actual slot, and budget reservation matrices, plus heartbeat and lease candidates. |
| `internal/result/contracts.go` | Immutable Result outcome, artifact, and BlobUpload matrices. |
| `internal/store/contracts.go`, `internal/store/locks.go` | Effect and reconciliation matrices, owner-scoped lock-key encoding, parsing, and total lock order. |
| `model/testdata/contracts.golden.json` | Canonical JSON vectors for IDs, large integer strings, cursor/epoch, FenceRef, error envelope, every status spelling, and typed reasons. |

The draft error-code spellings selected here are `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`, `conflict`, `stale_lease`, `stale_input`, `idempotency_conflict`, `stale_dispatch`, `already_claimed`, `authorization_changed`, `quota_exceeded`, `unavailable`, `artifact_integrity_error`, `cursor_reset_required`, and `blocked` from v4.1 §7 and P0-1 §2.2. `artifact_integrity_error` is registered as 409 for an accepted/stored artifact integrity failure. A malformed upload uses `invalid_argument` with 400. This resolves the P0-1 §2.2 table's two phases while retaining v4.1's integrity code.

| Object | P0-2 draft state spellings | Source |
| --- | --- | --- |
| Workflow | `open`, `running`, `succeeded`, `failed`, `cancelled` | v4.1 §4; P0-1 §2.4 |
| Task | `waiting`, `ready`, `running`, `waiting_children`, `succeeded`, `failed`, `cancelled` | v4.1 §4; P0-1 §2.4 |
| Attempt/lease | `leased`, `running`, `completed`, `failed`, `expired`, `revoked`, `suspended` | v4.1 §4; P0-1 §2.4 |
| Result | `succeeded`, `failed`, `cancelled` | v4.1 §3/§7; P0-1 §2.4 |
| Push assignment | `offered`, `claimed`, `expired`, `revoked`, `superseded` | v4.1 §5; P0-1 §2.4 |
| Subscription | `active`, `expired`, `unsubscribed` | v4.1 §5; P0-1 §2.4 |
| Round, Resume, acceptance | Round `open`, `active`, `accepted`, `superseded`; Resume `waiting`, `ready`, `consumed`, `cancelled`; acceptance `accepted`, `invalidated` | v4.1 §4/§6; P0-1 §2.4 |
| Integration generation | `planning`, `integrating`, `tested`, `promoted`, `committed`, `conflict`, `superseded`, `blocked` | v4.1 §4; P0-1 §2.4 |
| Slot and budget reservation | Slot `free`, `occupied`, `quarantine`, `unknown`; budget `reserved`, `unknown`, `settled`, `released` | v4.1 §6; P0-1 §2.4 |
| Agent instance, grant, ceiling | Instance `registered`, `active`, `quarantined`, `revoked`; grant and ceiling `active`, `revoked`, `superseded` | v4.1 §5–6; P0-1 §2.4 |
| Artifact and BlobUpload | Artifact `pending`, `verified`, `quarantined`, `retired`; BlobUpload `open`, `completed`, `aborted`, `expired` | v4.1 §3/§6; P0-1 §2.4 |
| Effect and reconciliation | Effect `prepared`, `in_flight`, `confirmed`, `unknown`, `blocked`; reconciliation `pending`, `in_progress`, `resolved`, `blocked` | v4.1 §4/§6; P0-1 §2.4 |

Candidate reasons are `no_candidate`, `missing_value`, `type_mismatch`, `predicate_failed`, `unknown_capability`, `pin_mismatch`, `offline`, `slot_unavailable`, and `budget_unavailable`. Task block reasons are `dependency_failed`, `dependency_waiting`, `resource_unknown`, and `effect_unknown`. Integration reasons are `drift`, `dependency_invalidated`, `rejected_result`, `unknown_in_flight`, `authorization_changed`, and `resource_quarantined`. Reconciliation classes are `applied`, `not_applied`, `unknown`, and `drift`. Each is a separate enum. `blocked` is not used to replace other object statuses or typed reasons.

P0-1 §2.4 left several object-state spellings for P0-2. This unit selects the draft sets above. Source lifecycle semantics remain in v4.1 §4–6 and P0-1 §2.4. Persisted schema columns and transport envelopes remain outside this unit.

P0-1 §3 values remain recommendations pending measurement. The code names the 15-second heartbeat, 60-second lease, 30-second OAuth freshness, and the 8/60 count limits. The 8/60 ceilings are stated in v4.1 §4 and P0-1 §2.4. Counting by persistent Task ID across root and historical rounds, while retries and rework do not increase the count, remains a suggested interpretation pending tests.

Run the contract tests from this directory with the full Go and lint commands above. Focused tests are `go test ./model ./internal/agent ./internal/graph ./internal/sched ./internal/result ./internal/store`. The golden test checks both encoding and decoding. If a contract spelling or wire shape changes, update `contracts.golden.json` and identify each changed vector in the accompanying Node report.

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
