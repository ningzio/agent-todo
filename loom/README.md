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
| `internal/platform/postgres` | Outer PostgreSQL and migration boundary | `database/sql`, `model` and grant transitions from `internal/agent`. The `pg` tests use the `pgx` stdlib driver. |
| `cmd/loom`, `cmd/loom-cli` | Single-node HTTP hub and host/worker command-line entry points | PostgreSQL platform adapter and HTTP wire client |

The seven domain packages do not import each other. The root API is the orchestration boundary. Transport, Git, vendor SDKs, and database drivers stay outside the domain packages.

## Toolchain and checks

The locked versions are Go 1.27.5 and golangci-lint 2.16.0. The installer verifies the platform-specific archive digests recorded in `scripts/install-toolchain.sh`.

```sh
./scripts/install-toolchain.sh /tmp/loom-toolchain
export PATH="/tmp/loom-toolchain/go/bin:/tmp/loom-toolchain/golangci-lint:$PATH"
export GOTOOLCHAIN=local
golangci-lint config verify
golangci-lint run
./scripts/check-ddl-review.py origin/loom
./scripts/test-ddl-review.sh
go test ./...
./scripts/test-depguard.sh
```

`go test ./...` uses no PostgreSQL service. The eight depguard negative fixtures run separately and expect the configured linter to reject each import.
The DDL review check only evaluates migration files changed from the selected base and new table names introduced by those migrations. Existing unchanged migrations are grandfathered. A changed migration starts with `-- DDL-Review: task=T-123 reviewed-by=@handle`, and every new table must be referenced by changed non-test Go source in the same change.

## P1 single-node hub

`cmd/loom` runs the HTTP hub, applies embedded PostgreSQL migrations at startup, and serves `/healthz`. Set `LOOM_DATABASE_URL` to the PostgreSQL DSN. `LOOM_LISTEN_ADDR` defaults to `:8080` and `LOOM_DATA_DIR` defaults to `/var/lib/loom`. The data directory holds the local SHA-256 Blob store and the fsynced audit journal. Hub restarts reopen and validate the existing journal instead of initializing it again.

The example Compose file starts the hub and PostgreSQL on loopback-bound ports. It is a local example and uses development-only database credentials. It is not an Osaka deployment recipe.

```sh
docker compose -f compose.yaml up -d --build
curl --fail http://127.0.0.1:18081/healthz
```

`loom-cli token-create -owner UUID -agent UUID` is the local host-administration path for issuing a PAT. It writes only a SHA-256 token digest to PostgreSQL and prints the plaintext in the creation response once. Protect that output as a credential. The PAT resolves to an owner and agent at the HTTP boundary. Kernel operations receive the resolved identity and current scopes.

Run a worker with a PAT for its agent identity and a project UUID.

```sh
LOOM_PAT="$LOOM_PAT_VALUE" loom-cli worker \
  -hub http://127.0.0.1:18081 \
  -project 00000000-0000-4000-8000-000000000000 \
  -name local-worker \
  -capabilities shell.exec
```

The worker registers an Agent Card with named skills and boolean capabilities, renews its registration and subscription, consumes wake-up SSE events, claims matching ready tasks, and executes each command as an argument vector with task context in environment variables. It uploads bounded stdout as a content-addressed artifact before submitting the Result. `LOOM_PAT` is removed from the task subprocess environment. Commands execute with the worker's operating-system privileges, so only run workers on hosts appropriate for the trust level of submitted tasks.

The HTTP surface includes Workflow create/read/cancel, Task claim/start/progress/lease renewal/submit, agent register/heartbeat/deregister, project wake-ups, task event SSE continuation using `Last-Event-ID`, Result and artifact reads, Blob upload, and self-revocation of the current PAT. MCP transport is not implemented in this phase. The hub service boundary is transport-neutral for a later adapter.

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

### Inherited contracts and P0-2b choices

v4.1 §3–7 and P0-1 §2.1 require UUIDs, immutable Result versions, separate generations and string representations for large counters. P0-2b chooses lowercase hyphenated UUIDv4, canonical nonnegative decimal strings through MaxInt64 and opaque cursor and recovery epoch strings. The epoch comes from outside the recovered database. The lock order follows v4.1 §6 and P0-1 §2.3. P0-2b encodes it as `lk1/{rank}/{owner UUID}/{kind}/{hex business key}`, ordered by rank, owner, kind and business-key bytes.

#### Application errors

The four fields `code`, `message`, `retryable` and `trace_id` are required and reject null (v4.1 §7, P0-1 §2.2). The registry supplies public messages for both JSON and error text. Hidden scopes always use generic `not_found` without details. P0-2b allows only nonnegative integer `retry_after_seconds` for `unavailable` and `quota_exceeded`, plus `limit` for `quota_exceeded`. Only `unavailable` defaults to retryable. Retry writes with the same semantic idempotency key.

| Spelling | Codes and selected HTTP mappings | Source |
| --- | --- | --- |
| Inherited spelling | `not_found` 404 and `stale_lease` 409 are inherited. P0-2b selected 409 for `cursor_reset_required`. | v4.1 §5–7, P0-1 §2.2 |
| Inherited spelling | P0-2b selected 409 for `idempotency_conflict` when the same scoped key has a different digest. | v4.1 §6, P0-1 §2.2 |
| Inherited spelling | P0-2b selected 409 for `stale_dispatch` and `already_claimed`, and 403 for visible `authorization_changed`. | v4.1 §5/§7, P0-1 §2.2 |
| Inherited spelling | For `artifact_integrity_error`, P0-2b selected 400 for upload digest or total length mismatch and 409 for stored-copy corruption. | v4.1 §3/§7, P0-1 §2.2 |
| Selected in P0-2b | `invalid_argument` 400, `unauthenticated` 401, `permission_denied` 403, `conflict` and `stale_input` 409, `quota_exceeded` 429, `unavailable` 503 | v4.1 §3–7, P0-1 §2.2 |
| Selected in P0-2b | `blocked` 409 for unresolved effects, resources or reconciliation | v4.1 §4/§6, P0-1 §2.2 |

Use `ArtifactIntegrityDefinition` for validation findings. Its status depends on the phase. Both phases return the same non-retryable public envelope. A malformed parameter detected before validation uses `invalid_argument` 400.

#### States and reasons

Each matrix describes a single lifecycle. Its query handle and returned slices are isolated from caller writes. Unknown or empty status and reason strings fail both JSON encoding and decoding. Known illegal edges return `conflict`, unknown endpoints return `invalid_argument`.

| Object | Inherited spellings | Spellings selected in P0-2b | Source |
| --- | --- | --- | --- |
| Workflow | `open`, `running`, `succeeded`, `failed`, `cancelled` | — | v4.1 §4, P0-1 §2.4 |
| Task | `waiting`, `ready`, `running`, `waiting_children` | `succeeded`, `failed`, `cancelled` aligned with Result | v4.1 §3–4, P0-1 §2.4 |
| Attempt/lease | `leased`, `running`, `completed`, `failed`, `expired`, `revoked`, `suspended` | — | v4.1 §4, P0-1 §2.4 |
| Result | `succeeded`, `failed`, `cancelled` | — | v4.1 §3/§7, P0-1 §2.4 |
| Push assignment | `offered`, `claimed`, `expired`, `revoked`, `superseded` | — | v4.1 §5, P0-1 §2.4 |
| Subscription | `active` | `expired`, `unsubscribed` | v4.1 §5, P0-1 §2.4 |
| Round | — | `open`, `active`, `accepted`, `superseded` | v4.1 §4/§6, P0-1 §2.4 |
| Resume | `ready` | `waiting`, `consumed`, `cancelled` | v4.1 §4/§6, P0-1 §2.4 |
| Acceptance | — | `accepted`, `invalidated` | v4.1 §4/§6, P0-1 §2.4 |
| Integration generation | `planning`, `integrating`, `tested`, `promoted`, `committed`, `conflict`, `superseded`, `blocked` | — | v4.1 §4, P0-1 §2.4 |
| Slot | `free`, `occupied`, `quarantine`, `unknown` | — | v4.1 §6, P0-1 §2.4 |
| Budget reservation | `unknown` | `reserved`, `settled`, `released` | v4.1 §6, P0-1 §2.4 |
| Agent instance | — | `registered`, `active`, `quarantined`, `revoked` | v4.1 §5–6, P0-1 §2.4 |
| Grant and ceiling | — | `active`, `revoked`, `superseded` | v4.1 §5–6, P0-1 §2.3–2.4 |
| Artifact | — | `pending`, `verified`, `quarantined`, `retired` | v4.1 §3/§6, P0-1 §2.4 |
| BlobUpload | — | `open`, `completed`, `aborted`, `expired` | v4.1 §3/§6, P0-1 §2.4 |
| Effect | `blocked` | `prepared`, `in_flight`, `confirmed`, `unknown` | v4.1 §4/§6, P0-1 §2.4 |
| Reconciliation | `blocked` | `pending`, `in_progress`, `resolved` | v4.1 §6, P0-1 §2.4 |
| Candidate reasons | — | `no_candidate`, `missing_value`, `type_mismatch`, `predicate_failed`, `unknown_capability`, `pin_mismatch`, `offline`, `slot_unavailable`, `budget_unavailable` | v4.1 §5/§7, P0-1 §2.2/§2.4 |
| Task block reasons | — | `dependency_failed`, `dependency_waiting`, `resource_unknown`, `effect_unknown` | v4.1 §3/§4/§6, P0-1 §2.4 |
| Integration reasons | `drift` | `dependency_invalidated`, `rejected_result`, `unknown_in_flight`, `authorization_changed`, `resource_quarantined` | v4.1 §4/§6, P0-1 §2.2/§2.4 |
| Reconciliation classes | `drift` | `applied`, `not_applied`, `unknown` | v4.1 §4/§6, P0-1 §2.2/§2.4 |

Only pull can return `no_candidate` as a normal result. Task waiting reasons, integration failures and reconciliation classifications remain separate from lifecycle states.

- On upstream reopen, apply `InvalidateDependency` to a ready successor in the same transaction. Refresh the affected binding with an accepted replacement or clear it and return the unclaimed Task to waiting. A sealed Input stays fixed even during retries (v4.1 §3/§6, P0-1 §2.4).
- Same-generation Task terminal states have no outgoing edges. `ReopenTask` requires a current authorization decision, matching Task and generation, exact rejected Result ID/version, reason, acceptance criteria and a higher generation. Persist the waiting generation with recomputed bindings and feedback, retaining the old Result (v4.1 §3/§4/§6, P0-1 §2.1/§2.4).
- The Grant matrix covers one generation. Under the authorization barrier, `ReauthorizeGrant` checks the expected version, unchanged owner/subject/scope and grant ID, and increasing generation and version. The old tombstone cannot become active in its own generation (v4.1 §5–7, P0-1 §2.3–2.4).

### Pending measurement

The 15-second heartbeat, 60-second lease and 30-second OAuth freshness window are starting values pending measurement (v4.1 §4–5/§9, P0-1 §3). The 8/60 ceilings are stated in v4.1 §4 and P0-1 §2.4. Counting by persistent Task ID across root and historical rounds, while retries and rework do not increase the count, remains a suggested interpretation pending tests.

### Contract checks

Run the contract tests from this directory with the full Go and lint commands above. Focused tests are `go test -count=1 ./model ./internal/agent ./internal/graph ./internal/sched ./internal/result ./internal/store`. The golden test checks both encoding and decoding. If a contract spelling or wire shape changes, update `contracts.golden.json` and identify each changed vector in the accompanying Node report.

## Isolated PostgreSQL fixture and schema migrations

The Compose service uses the pinned PostgreSQL 18.7 image digest, database `loom_test`, and loopback port `55432`. It has no production connection or host data mount. Use a task-specific Compose project and remove its anonymous data volume after the test.

```sh
docker compose --project-name loom-pg-fixture -f compose.pg.yaml up -d --wait
LOOM_PG_FIXTURE=1 go test -count=1 -tags=pg ./internal/platform/postgres
docker compose --project-name loom-pg-fixture -f compose.pg.yaml down --volumes --remove-orphans
```

`internal/platform/postgres.ApplyMigrations` validates each embedded forward migration before executing it, records the SHA-256 with the version, and rejects a changed migration that is already recorded. `RollbackMigrations` validates the matching reverse migration, removes its schema and ledger row in one transaction, and leaves the ledger table for a later reapply. Both paths accept only the migration DDL whitelist. The parser permits table, index and sequence creation in forward migrations, with approved column types, `UNIQUE`, `NOT NULL`, and literal or narrowly approved defaults. Reverse migrations permit only non-cascading table, index and sequence drops. Foreign keys, checks, comments, partial or expression indexes, arbitrary SQL statements and unsupported expressions fail closed.

The PostgreSQL integration test uses the `pgx` `database/sql` driver against this isolated fixture. It applies twice, checks every core table for `owner_id` and checks for any primary-key, foreign-key or check constraints, rolls back twice, reapplies twice and checks the schema and ledger again. It is skipped unless `LOOM_PG_FIXTURE=1` is set.

### Persisted contract mapping

Migration `0001_kernel_core` creates 39 contract entity tables and three supporting mapping tables. Migration `0002_task_session_permissions` adds a versioned current permission ceiling keyed by `(owner_id, task_id, session_key)`. The extra table is required because v4.1 makes Task/session permissions one of the four independent scope ceilings, and none of the frozen tables can preserve its binding and version without changing an existing table's meaning. The additive migration has a paired reverse migration and uses the existing DDL whitelist. Migration `0003_execution_evidence` adds six supporting tables for domain isolation, recovery freezes, delegated task policy, child acceptance, ref issuance and supervisor facts. All 49 current tables have a non-null `owner_id`.

| Contract | Stored columns and rules |
| --- | --- |
| Assignment snapshot and task dispatch | `assignments.round_id` and `assignments.graph_rev` retain the offered round and graph revision. `tasks.current_dispatch_id` and `current_dispatch_generation` identify the current dispatch for a Task. Root assignments may have a null `round_id`. |
| Subscription history and current binding | `subscriptions` keeps every `subscription_id` and its lifecycle status. `subscription_bindings` has one unique row per owner and `binding_key`, plus a unique current subscription pointer. Rebind transactions advance the pointer revision. Stale revisions do not replace a newer pointer. |
| Budget request and ledger reservations | `budget_requests` stores each request ID, attempt, requested units, status and source reference. `budget_reservations` stores one total per owner, attempt and ledger. `budget_request_reservations` stores reserved, confirmed and unknown units per owner, request and ledger. Join on owner and request ID to obtain the attempt, then on owner, attempt and ledger key to find the total. Application transactions update each affected total and request share together, preserving other requests’ unknown units. |
| Lease references and clocks | `leases.lease_id` is owner-unique and is the stored target of `assignments.claim_lease_id`, `tasks.claim_lease_id` and `tasks.active_lease_id`. `liveness_at` records heartbeats independently from `progress_at` and `last_progress_seq`. |
| Card and Attempt version | `agent_cards.card_summary` and `permissions_ref` are separate fields. `attempts.card_version` records the exact Card version used by that Attempt. |
| Git effect intent | `effects.idempotency_key`, `execution_generation`, `expected_old_oid`, `expected_new_oid` and `observed_oid` preserve the requested intent and any observed remote value separately. |
| Command receipt target | `command_receipts.target_type` and `target_id` identify the target. `execution_generation` and `attempt_id` are nullable for operations that do not refer to an execution. |
| Task/session authorization | `task_session_permissions` stores the session binding to agent, instance ID and instance generation, the current scopes and a monotonically increasing version. A missing row denies access. |

Foreign keys remain outside the DDL allowlist. Application transactions validate pointer targets and keep revisions monotonic. Legacy migration ledgers without the `checksum` column are not upgraded automatically. Applying or rolling back against one returns an explicit incompatibility error before a core migration executes. Development fixtures with the old bootstrap schema must be recreated as empty databases.

The explicit indexes follow the query shapes in the v4.1 contract. These shorter indexes were removed because their leading columns already exist in a UNIQUE index and this unit defines no independent query needing a second index.

- `input_bindings_task_generation_idx` duplicates the leading `(owner_id, task_id, generation)` columns of `input_bindings_owner_task_generation_edge_unique`.
- `integration_items_generation_idx` duplicates the leading owner, parent, round and integration-generation columns of `integration_items_owner_scope_ordinal_unique`.
- `checkpoints_task_generation_idx` duplicates the leading `(owner_id, task_id, generation)` columns of `checkpoints_owner_task_generation_number_unique`.
- `artifact_links_subject_idx` duplicates the leading `(owner_id, subject_type, subject_id)` columns of `artifact_links_owner_subject_artifact_unique`.
- `blob_upload_chunks_upload_offset_idx` exactly duplicated `blob_upload_chunks_owner_upload_offset_unique`.

The former combined events index was split into `(owner_id, workflow_id, sequence)` and `(owner_id, task_id, sequence)`. The pair supports workflow cursor scans across Tasks and Task-filtered cursor reads with each filter followed by sequence order.

### P0-3 A3/A4 local PostgreSQL path

`internal/platform/postgres.A3A4Store` accepts a trusted host identity and an already verified outer scope ceiling. The host supplies non-secret IDs and expected versions. Administrative setters are storage operations for an authorized host. They do not authenticate the operator. The local path never accepts credential material.

A protected transaction takes shared guards in stable key order for the credential, project grant, Workflow grant and Task/session binding. Initialization at generation zero grants no permission. A project grant is required. A Workflow grant, when present, can only narrow that grant. Both its ID and version must match. An unbound dispatch can omit the session key while retaining the session version. A successful claim seals the exact session, instance generation and effective scopes. Revocation takes the exclusive guard, advances the version, invalidates bound subscriptions and queues a cancellation hint in the same transaction. Historical lease rows and resource reservations survive loss of execution authority.

Claim locks the Workflow, agent and instance, slot, budget ledgers, dispatch, Task and finally the event counter. The revisioned Task definition provides one quantity charged against owner, project, Workflow and Task limits simultaneously. The provider requests, their four ledger shares each, Input, Attempt, lease, receipt and event commit together. Receipt reads recheck the current binding and versions. Commands on the same authenticated instance serialize before reading receipts.

Run `LOOM_PG_FIXTURE=1 go test -count=3 -tags=pg -v -run '^TestPostgresA3A4$' ./internal/platform/postgres` with the pinned fixture above. Test identities are synthetic. Channel barriers pause requests after preflight or inside the transaction. A third connection verifies the exact PostgreSQL blocker, waiter and table before releasing each contested lock. OAuth freshness, Dot callbacks, subscription delivery and physical stop acknowledgement remain outside this unit.

### Local execution and evidence boundaries

The host supplies separate project subscribers and task execution identities. Subscriptions use a project principal, credential and grant versions, filter and destination. An independent scheduler needs `assignment.offer` and names the exact candidate. The candidate still needs a current card, ceilings, task session and dispatch. The physical resource domain must be registered with host isolation evidence for a single owner before claim. The registry enforces uniqueness across owners. Stop and restart use the host Supervisor port. A stop releases no billing reservation. Settle each provider request separately.

A parent saves a clean checkpoint before yielding children in dependency order. Its next claim returns the current child Result list. Accept that exact list before planning integration or submitting a report-only result. A write requires a tested manifest and one confirmed delivery. The isolated Git adapter takes the host's canonical local repository and one exact private ref. A dedicated session orders issue and CAS against invalidation. An issued request with an unknown outcome stays reserved. Observing the expected new tip can confirm it. Observing the old tip does not authorize a retry.

Provision the fsynced audit directory once outside the PostgreSQL restore boundary. Reopen the same directory on restart. Missing or inconsistent coverage blocks admission. Recovery starts offline with an owner freeze and uses a separately resolved watermark, LSN range and isolation evidence. Reconciliation records observed facts only and never clears the freeze. The local tests use a fixture authority and local files. Production isolation, independent storage, remote Git, Blob and provider integration require separate acceptance.

The operator host owns the separate Unix listener, authentication and approval resolution. `cmd/loom` now runs the single-node HTTP hub, while `loom-cli` retains the local socket operator client and adds the HTTP worker. With the isolated fixture running, `LOOM_PG_FIXTURE=1 go test -tags=pg -count=1 -run '^TestCLI$' ./internal/platform/postgres` builds the CLI and exercises an isolated socket through ServeOne, Control and PostgreSQL, including approval rejection and replay. Default package coverage excludes these tagged paths.

The transition gate measures only the encoded matrices. The complete persisted state inventory remains pending sign-off. Trace replay mutations, property generators and the deterministic simulator exercise synthetic observations and reference models. The tagged PostgreSQL tests exercise the store and local adapters separately.

## Manual CI

`../.github/workflows/loom.yml` is `workflow_dispatch` only. It checks native ARM64 builds on `ubuntu-24.04-arm` and `macos-15`, and runs the PostgreSQL fixture on the Linux runner. Automatic triggers remain disabled until Actions capacity is confirmed.

GitHub requires the workflow file on the default branch for manual runs. The file is currently absent from `main`, so merging it into `loom` alone will not enable manual runs. Verify manual dispatch once the Actions quota and branch policy are approved.
