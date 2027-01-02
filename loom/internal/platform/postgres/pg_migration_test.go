//go:build pg

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const defaultFixtureDSN = "postgres://loom_fixture:loom_fixture_local_only@127.0.0.1:55432/loom_test?sslmode=disable"

const (
	expectedMigrationChecksum            = "e56db83f1a1189abdbb509f3a5e858dd43938d9d88da29786a5a00c009c05795"
	expectedTaskSessionMigrationChecksum = "ff03af8b570c204ebe217da46b7b685690b44b818bd94172ea019a45ce41eebf"
)

func TestPostgresMigrationLifecycle(t *testing.T) {
	if os.Getenv("LOOM_PG_FIXTURE") != "1" {
		t.Skip("set LOOM_PG_FIXTURE=1 after starting the isolated Compose fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dsn := os.Getenv("LOOM_PG_FIXTURE_DSN")
	if dsn == "" {
		dsn = defaultFixtureDSN
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open isolated PostgreSQL fixture: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("close isolated PostgreSQL fixture: %v", err)
		}
	}()
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect to isolated PostgreSQL fixture: %v", err)
	}

	var databaseName, serverVersion string
	if err := db.QueryRowContext(ctx, "SELECT current_database(), current_setting('server_version')").Scan(&databaseName, &serverVersion); err != nil {
		t.Fatalf("read isolated PostgreSQL fixture identity: %v", err)
	}
	if databaseName != "loom_test" || serverVersion != "18.7 (Debian 18.7-1.pgdg12+5)" {
		t.Fatalf("unexpected PostgreSQL fixture identity %q on %q", databaseName, serverVersion)
	}

	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply embedded migrations: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("repeat embedded migrations: %v", err)
	}
	assertCoreSchema(t, ctx, db, true)
	assertMigrationLedgerRows(t, ctx, db, 5)
	assertCoreStorageMappings(t, ctx, db)
	assertIndexDriftDetected(t, ctx, db)

	if err := RollbackMigrations(ctx, db); err != nil {
		t.Fatalf("roll back embedded migrations: %v", err)
	}
	assertCoreSchema(t, ctx, db, false)
	assertMigrationLedgerRows(t, ctx, db, 0)
	if err := RollbackMigrations(ctx, db); err != nil {
		t.Fatalf("repeat embedded rollback: %v", err)
	}
	assertCoreSchema(t, ctx, db, false)

	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("reapply migrations after rollback: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("repeat re-applied migrations: %v", err)
	}
	assertCoreSchema(t, ctx, db, true)
	assertMigrationLedgerRows(t, ctx, db, 5)
	assertLegacyMigrationLedgerRejected(t, ctx, db)
}

func assertCoreSchema(t *testing.T, ctx context.Context, db *sql.DB, present bool) {
	t.Helper()
	var tableCount int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables
WHERE table_schema = 'public' AND table_type = 'BASE TABLE' AND table_name <> 'loom_schema_migrations'`).Scan(&tableCount); err != nil {
		t.Fatalf("count core tables: %v", err)
	}
	expectedTables := 0
	if present {
		expectedTables = 55
	}
	if tableCount != expectedTables {
		t.Fatalf("core table count = %d, want %d", tableCount, expectedTables)
	}
	if !present {
		return
	}
	expectedNames := map[string]struct{}{
		"supervisor_facts":  {},
		"ref_issues":        {},
		"child_acceptances": {},
		"task_policies":     {},
		"owner_freezes":     {},
		"resource_owners":   {},
		"agents":            {}, "agent_cards": {}, "agent_instances": {}, "grants": {}, "credential_ceilings": {},
		"auth_guards": {}, "assignments": {}, "subscriptions": {}, "subscription_bindings": {}, "workflows": {}, "task_defs": {},
		"task_edges": {}, "tasks": {}, "child_rounds": {}, "input_bindings": {}, "parent_yields": {},
		"integrations": {}, "integration_items": {}, "integration_steps": {}, "inputs": {}, "attempts": {},
		"leases": {}, "checkpoints": {}, "results": {}, "rework_requests": {}, "artifacts": {},
		"artifact_links": {}, "blob_uploads": {}, "blob_upload_chunks": {}, "context_items": {},
		"budget_ledgers": {}, "usage_updates": {}, "physical_slots": {}, "budget_requests": {}, "budget_reservations": {}, "budget_request_reservations": {},
		"effects": {}, "command_receipts": {}, "once_use_consumptions": {}, "event_counters": {},
		"events": {}, "wake_outbox": {}, "task_session_permissions": {}, "hub_tokens": {},
		"hub_agent_permissions": {}, "hub_idempotency": {}, "artifact_upload_sessions": {}, "task_questions": {}, "task_reviews": {},
	}
	rows, err := db.QueryContext(ctx, `SELECT table_name FROM information_schema.tables
WHERE table_schema = 'public' AND table_type = 'BASE TABLE' AND table_name <> 'loom_schema_migrations'`)
	if err != nil {
		t.Fatalf("list core tables: %v", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close core table list: %v", err)
		}
	}()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("read core table name: %v", err)
		}
		if _, exists := expectedNames[name]; !exists {
			t.Errorf("unexpected core table %q", name)
		}
		delete(expectedNames, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("finish listing core tables: %v", err)
	}
	if len(expectedNames) != 0 {
		t.Errorf("missing core tables: %v", expectedNames)
	}

	var missingOwnerCount, nullableOwnerCount int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables AS table_rows
WHERE table_rows.table_schema = 'public' AND table_rows.table_type = 'BASE TABLE' AND table_rows.table_name <> 'loom_schema_migrations'
AND NOT EXISTS (
    SELECT 1 FROM information_schema.columns AS column_rows
    WHERE column_rows.table_schema = table_rows.table_schema AND column_rows.table_name = table_rows.table_name AND column_rows.column_name = 'owner_id'
)`).Scan(&missingOwnerCount); err != nil {
		t.Fatalf("check owner_id on every core table: %v", err)
	}
	if missingOwnerCount != 0 {
		t.Fatalf("%d core tables are missing owner_id", missingOwnerCount)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.columns
WHERE table_schema = 'public' AND table_name <> 'loom_schema_migrations' AND column_name = 'owner_id' AND is_nullable <> 'NO'`).Scan(&nullableOwnerCount); err != nil {
		t.Fatalf("check owner_id nullability: %v", err)
	}
	if nullableOwnerCount != 0 {
		t.Fatalf("owner_id is nullable on %d core tables", nullableOwnerCount)
	}

	var forbiddenConstraints int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_constraint AS constraints
JOIN pg_class AS relations ON relations.oid = constraints.conrelid
JOIN pg_namespace AS namespaces ON namespaces.oid = relations.relnamespace
WHERE namespaces.nspname = 'public' AND constraints.contype IN ('c', 'f', 'p')`).Scan(&forbiddenConstraints); err != nil {
		t.Fatalf("check prohibited constraints: %v", err)
	}
	if forbiddenConstraints != 0 {
		t.Fatalf("found %d CHECK, FOREIGN KEY, or PRIMARY KEY constraints", forbiddenConstraints)
	}

	expectedUnique := map[string]string{
		"hub_tokens.hub_tokens_owner_id_unique":                                         "owner_id,token_id",
		"hub_tokens.hub_tokens_hash_unique":                                             "token_hash",
		"hub_tokens.hub_tokens_credential_unique":                                       "owner_id,credential_id",
		"supervisor_facts.supervisor_facts_ref_unique":                                  "owner_id,operation,evidence_ref",
		"ref_issues.ref_issues_step_unique":                                             "repository,target_ref,expected_old_oid",
		"ref_issues.ref_issues_effect_unique":                                           "owner_id,effect_id",
		"child_acceptances.child_acceptances_attempt_unique":                            "owner_id,attempt_id",
		"task_policies.task_policies_task_unique":                                       "owner_id,task_id",
		"owner_freezes.owner_freezes_owner_unique":                                      "owner_id",
		"resource_owners.resource_owners_domain_unique":                                 "resource_domain",
		"agent_cards.agent_cards_owner_agent_version_unique":                            "owner_id,agent_id,card_version",
		"agent_instances.agent_instances_owner_agent_instance_unique":                   "owner_id,agent_id,instance_id",
		"agent_instances.agent_instances_owner_instance_generation_unique":              "owner_id,instance_id,generation",
		"agents.agents_owner_agent_unique":                                              "owner_id,agent_id",
		"artifact_links.artifact_links_owner_subject_artifact_unique":                   "owner_id,subject_type,subject_id,artifact_id",
		"artifacts.artifacts_owner_artifact_unique":                                     "owner_id,artifact_id",
		"assignments.assignments_owner_dispatch_unique":                                 "owner_id,dispatch_id",
		"attempts.attempts_owner_attempt_unique":                                        "owner_id,attempt_id",
		"attempts.attempts_owner_task_fence_unique":                                     "owner_id,task_id,fence",
		"attempts.attempts_owner_launch_unique":                                         "owner_id,launch_id",
		"auth_guards.auth_guards_owner_scope_unique":                                    "owner_id,auth_scope_key",
		"blob_upload_chunks.blob_upload_chunks_owner_upload_offset_unique":              "owner_id,upload_id,byte_offset",
		"blob_uploads.blob_uploads_owner_upload_unique":                                 "owner_id,upload_id",
		"budget_ledgers.budget_ledgers_owner_scope_period_unique":                       "owner_id,scope_type,scope_id,period_key",
		"budget_requests.budget_requests_owner_request_unique":                          "owner_id,request_id",
		"budget_reservations.budget_reservations_owner_reservation_unique":              "owner_id,reservation_id",
		"budget_reservations.budget_reservations_owner_attempt_ledger_unique":           "owner_id,attempt_id,ledger_key",
		"budget_request_reservations.budget_shares_owner_request_ledger_unique":         "owner_id,request_id,ledger_key",
		"checkpoints.checkpoints_owner_task_generation_number_unique":                   "owner_id,task_id,generation,checkpoint_no",
		"child_rounds.child_rounds_owner_parent_number_unique":                          "owner_id,parent_task_id,round_no",
		"child_rounds.child_rounds_owner_round_unique":                                  "owner_id,round_id",
		"command_receipts.command_receipts_owner_scope_key_unique":                      "owner_id,credential_id,grant_binding_key,instance_binding_key,operation,operation_scope_key,idempotency_key",
		"context_items.context_items_owner_workflow_item_version_unique":                "owner_id,workflow_id,item_id,version",
		"credential_ceilings.credential_ceilings_owner_credential_unique":               "owner_id,credential_id",
		"effects.effects_owner_effect_unique":                                           "owner_id,effect_id",
		"event_counters.event_counters_owner_stream_unique":                             "owner_id,stream_id",
		"events.events_owner_id_unique":                                                 "owner_id,event_id",
		"events.events_owner_epoch_stream_sequence_unique":                              "owner_id,recovery_epoch,stream_id,sequence",
		"grants.grants_owner_id_unique":                                                 "owner_id,grant_id",
		"grants.grants_owner_subject_scope_unique":                                      "owner_id,subject_key,scope_key",
		"input_bindings.input_bindings_owner_task_generation_edge_unique":               "owner_id,task_id,generation,edge_id",
		"inputs.inputs_owner_input_unique":                                              "owner_id,input_id",
		"inputs.inputs_owner_task_generation_unique":                                    "owner_id,task_id,generation",
		"integration_items.integration_items_owner_scope_ordinal_unique":                "owner_id,parent_task_id,round_id,integration_generation,ordinal",
		"integration_steps.integration_steps_owner_scope_ordinal_unique":                "owner_id,parent_task_id,round_id,integration_generation,ordinal",
		"integrations.integrations_owner_parent_round_generation_unique":                "owner_id,parent_task_id,round_id,integration_generation",
		"leases.leases_owner_lease_unique":                                              "owner_id,lease_id",
		"leases.leases_owner_task_unique":                                               "owner_id,task_id",
		"leases.leases_owner_attempt_unique":                                            "owner_id,attempt_id",
		"once_use_consumptions.once_use_consumptions_owner_permit_unique":               "owner_id,permit_id",
		"parent_yields.parent_yields_owner_parent_generation_round_yield_unique":        "owner_id,parent_task_id,parent_generation,round_id,yield_no",
		"physical_slots.physical_slots_owner_domain_slot_unique":                        "owner_id,resource_domain,slot_id",
		"results.results_owner_result_unique":                                           "owner_id,result_id",
		"results.results_owner_task_version_unique":                                     "owner_id,task_id,version",
		"rework_requests.rework_requests_owner_task_generation_unique":                  "owner_id,task_id,generation",
		"subscription_bindings.subscription_bindings_owner_binding_unique":              "owner_id,binding_key",
		"subscription_bindings.subscription_bindings_owner_current_subscription_unique": "owner_id,current_subscription_id",
		"subscriptions.subscriptions_owner_id_unique":                                   "owner_id,subscription_id",
		"task_defs.task_defs_owner_task_revision_unique":                                "owner_id,task_id,definition_rev",
		"task_edges.task_edges_owner_workflow_edge_revision_unique":                     "owner_id,workflow_id,edge_id,graph_rev",
		"tasks.tasks_owner_task_unique":                                                 "owner_id,task_id",
		"task_session_permissions.task_session_permissions_owner_task_session_unique":   "owner_id,task_id,session_key",
		"usage_updates.usage_updates_owner_attempt_sequence_unique":                     "owner_id,attempt_id,usage_seq",
		"wake_outbox.wake_outbox_owner_event_destination_unique":                        "owner_id,event_id,destination_key",
		"workflows.workflows_owner_workflow_unique":                                     "owner_id,workflow_id",
		"hub_agent_permissions.hub_agent_permissions_owner_agent_unique":                "owner_id,agent_id",
		"hub_idempotency.hub_idempotency_unique":                                        "owner_id,agent_id,operation,idempotency_key",
		"artifact_upload_sessions.artifact_upload_sessions_owner_upload_unique":         "owner_id,upload_id",
		"task_questions.task_questions_owner_question_unique":                           "owner_id,question_id",
		"task_reviews.task_reviews_owner_review_unique":                                 "owner_id,review_id",
	}
	actualUnique := make(map[string]string)
	constraintRows, err := db.QueryContext(ctx, `SELECT relation_rows.relname, constraint_rows.conname,
string_agg(attribute_rows.attname, ',' ORDER BY key_columns.ordinality)
FROM pg_constraint AS constraint_rows
JOIN pg_class AS relation_rows ON relation_rows.oid = constraint_rows.conrelid
JOIN pg_namespace AS namespace_rows ON namespace_rows.oid = relation_rows.relnamespace
JOIN LATERAL unnest(constraint_rows.conkey) WITH ORDINALITY AS key_columns(attnum, ordinality) ON true
JOIN pg_attribute AS attribute_rows ON attribute_rows.attrelid = relation_rows.oid AND attribute_rows.attnum = key_columns.attnum
WHERE namespace_rows.nspname = 'public' AND constraint_rows.contype = 'u' AND relation_rows.relname <> 'loom_schema_migrations'
GROUP BY relation_rows.relname, constraint_rows.conname`)
	if err != nil {
		t.Fatalf("read unique constraint columns: %v", err)
	}
	defer func() {
		if err := constraintRows.Close(); err != nil {
			t.Errorf("close unique constraint scan: %v", err)
		}
	}()
	for constraintRows.Next() {
		var tableName, constraintName, columns string
		if err := constraintRows.Scan(&tableName, &constraintName, &columns); err != nil {
			t.Fatalf("scan unique constraint columns: %v", err)
		}
		actualUnique[tableName+"."+constraintName] = columns
	}
	if err := constraintRows.Err(); err != nil {
		t.Fatalf("finish unique constraint scan: %v", err)
	}
	for name, want := range expectedUnique {
		if got, ok := actualUnique[name]; !ok || got != want {
			t.Errorf("unique constraint %s columns = %q, want %q", name, got, want)
		}
	}
	for name := range actualUnique {
		if _, ok := expectedUnique[name]; !ok {
			t.Errorf("unexpected unique constraint %s", name)
		}
	}

	if err := checkExplicitIndexes(t, ctx, db); err != nil {
		t.Fatal(err)
	}

	var indexes int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_indexes WHERE schemaname = 'public'`).Scan(&indexes); err != nil {
		t.Fatalf("count indexes: %v", err)
	}
	if len(actualUnique) != len(expectedUnique) || len(actualUnique) != 70 || indexes != 87 {
		t.Fatalf("schema catalog counts = unique:%d all_indexes:%d, want 70/87", len(actualUnique), indexes)
	}
	var nullableUniqueKeys int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM (
    SELECT constraint_rows.oid
    FROM pg_constraint AS constraint_rows
    JOIN pg_class AS relation_rows ON relation_rows.oid = constraint_rows.conrelid
    JOIN pg_namespace AS namespace_rows ON namespace_rows.oid = relation_rows.relnamespace
    JOIN LATERAL unnest(constraint_rows.conkey) AS key_columns(attnum) ON true
    JOIN pg_attribute AS attribute_rows ON attribute_rows.attrelid = constraint_rows.conrelid AND attribute_rows.attnum = key_columns.attnum
    WHERE namespace_rows.nspname = 'public' AND constraint_rows.contype = 'u' AND relation_rows.relname <> 'loom_schema_migrations'
    GROUP BY constraint_rows.oid
    HAVING bool_or(NOT attribute_rows.attnotnull)
) AS invalid_unique_constraints`).Scan(&nullableUniqueKeys); err != nil {
		t.Fatalf("check unique-key column nullability: %v", err)
	}
	if nullableUniqueKeys != 0 {
		t.Fatalf("%d unique constraints include nullable columns", nullableUniqueKeys)
	}
}

type indexQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// pg_indexes.indexdef is the complete canonical pg_get_indexdef output.
// Keep the method, ordered keys, options and any predicate in the comparison.
func checkExplicitIndexes(t *testing.T, ctx context.Context, q indexQuerier) error {
	t.Helper()
	expected := map[string]string{
		"hub_idempotency_created_idx":      "public.hub_idempotency USING btree (owner_id, created_at)",
		"task_questions_task_created_idx":  "public.task_questions USING btree (owner_id, task_id, created_at)",
		"assignments_task_generation_idx":  "public.assignments USING btree (owner_id, task_id, generation)",
		"subscriptions_status_expiry_idx":  "public.subscriptions USING btree (owner_id, status, expires_at)",
		"workflows_project_status_idx":     "public.workflows USING btree (owner_id, project_id, status)",
		"task_edges_workflow_revision_idx": "public.task_edges USING btree (owner_id, workflow_id, graph_rev)",
		"tasks_workflow_status_idx":        "public.tasks USING btree (owner_id, workflow_id, status)",
		"parent_yields_parent_status_idx":  "public.parent_yields USING btree (owner_id, parent_task_id, status)",
		"attempts_task_generation_idx":     "public.attempts USING btree (owner_id, task_id, generation)",
		"results_task_created_idx":         "public.results USING btree (owner_id, task_id, created_at)",
		"context_items_workflow_type_idx":  "public.context_items USING btree (owner_id, workflow_id, item_type)",
		"budget_reservations_status_idx":   "public.budget_reservations USING btree (owner_id, status)",
		"effects_status_idx":               "public.effects USING btree (owner_id, status)",
		"events_workflow_sequence_idx":     "public.events USING btree (owner_id, workflow_id, sequence)",
		"events_task_sequence_idx":         "public.events USING btree (owner_id, task_id, sequence)",
		"wake_outbox_pending_idx":          "public.wake_outbox USING btree (owner_id, next_attempt_at)",
	}
	rows, err := q.QueryContext(ctx, `SELECT indexname, indexdef FROM pg_indexes
WHERE schemaname = 'public' AND indexdef LIKE 'CREATE INDEX %'`)
	if err != nil {
		t.Fatalf("read explicit index definitions: %v", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close explicit index scan: %v", err)
		}
	}()
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			t.Fatalf("scan explicit index definition: %v", err)
		}
		suffix, ok := expected[name]
		if !ok {
			return fmt.Errorf("unexpected explicit index %s", name)
		}
		if want := "CREATE INDEX " + name + " ON " + suffix; definition != want {
			return fmt.Errorf("index %s definition = %q, want %q", name, definition, want)
		}
		delete(expected, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("finish explicit index scan: %v", err)
	}
	if len(expected) != 0 {
		return fmt.Errorf("missing explicit indexes: %v", expected)
	}
	return nil
}

func assertIndexDriftDetected(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	for _, test := range []struct{ name, replacement string }{
		{"method", "USING brin (owner_id, workflow_id, sequence)"},
		{"order", "USING btree (owner_id, sequence, workflow_id)"},
		{"predicate", "USING btree (owner_id, workflow_id, sequence) WHERE sequence > 0"},
	} {
		t.Run("index_drift_"+test.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := tx.Rollback(); err != nil {
					t.Errorf("roll back index replacement: %v", err)
				}
			}()
			if _, err := tx.ExecContext(ctx, "DROP INDEX events_workflow_sequence_idx"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "CREATE INDEX events_workflow_sequence_idx ON events "+test.replacement); err != nil {
				t.Fatal(err)
			}
			mismatch := checkExplicitIndexes(t, ctx, tx)
			if mismatch == nil || !strings.HasPrefix(mismatch.Error(), "index events_workflow_sequence_idx definition =") {
				t.Fatalf("index replacement %q: expected definition mismatch, got %v", test.replacement, mismatch)
			}
			t.Logf("detected index drift: %v", mismatch)
		})
	}
}

func assertMigrationLedgerRows(t *testing.T, ctx context.Context, db *sql.DB, want int) {
	t.Helper()
	var got int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM loom_schema_migrations").Scan(&got); err != nil {
		t.Fatalf("read migration ledger: %v", err)
	}
	if got != want {
		t.Fatalf("migration ledger rows = %d, want %d", got, want)
	}
	if want == 3 {
		rows, err := db.QueryContext(ctx, "SELECT version, checksum FROM loom_schema_migrations ORDER BY version")
		if err != nil {
			t.Fatalf("read migration checksums: %v", err)
		}
		defer func() {
			if err := rows.Close(); err != nil {
				t.Errorf("close migration checksum rows: %v", err)
			}
		}()
		wantRows := []struct{ version, checksum string }{
			{"0001_kernel_core", expectedMigrationChecksum},
			{"0002_task_session_permissions", expectedTaskSessionMigrationChecksum},
			{"0003_execution_evidence", "281db3aafb6fea4500d5eec7eaea725b9a692aa28f04038100a9ded71831dd2c"},
		}
		index := 0
		for rows.Next() {
			var version, checksum string
			if err := rows.Scan(&version, &checksum); err != nil {
				t.Fatalf("scan migration checksum: %v", err)
			}
			if index >= len(wantRows) || version != wantRows[index].version || checksum != wantRows[index].checksum {
				t.Fatalf("unexpected migration ledger entry version=%q checksum=%q", version, checksum)
			}
			index++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("finish migration checksum scan: %v", err)
		}
		if index != len(wantRows) {
			t.Fatalf("read %d migration ledger entries, want %d", index, len(wantRows))
		}
	}
}

func assertCoreStorageMappings(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin storage mapping assertions: %v", err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("roll back storage mapping assertions: %v", err)
		}
	}()

	const owner = "10000000-0000-4000-8000-000000000001"
	const agent = "10000000-0000-4000-8000-000000000002"
	const workflow = "10000000-0000-4000-8000-000000000003"
	const project = "10000000-0000-4000-8000-000000000004"
	const task = "10000000-0000-4000-8000-000000000005"
	const round = "10000000-0000-4000-8000-000000000006"
	const dispatch = "10000000-0000-4000-8000-000000000007"
	const input = "10000000-0000-4000-8000-000000000008"
	const attempt = "10000000-0000-4000-8000-000000000009"
	const lease = "10000000-0000-4000-8000-000000000010"
	const instance = "10000000-0000-4000-8000-000000000011"
	const credential = "10000000-0000-4000-8000-000000000012"
	const effect = "10000000-0000-4000-8000-000000000013"
	const artifact = "10000000-0000-4000-8000-000000000014"

	exec := func(statement string, args ...any) sql.Result {
		t.Helper()
		result, err := tx.ExecContext(ctx, statement, args...)
		if err != nil {
			t.Fatalf("storage mapping statement failed: %v\n%s", err, statement)
		}
		return result
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO workflows (owner_id, workflow_id, project_id, status, graph_rev)
VALUES ($1, $2, $3, 'open', 7)`, owner, workflow, project); err != nil {
		t.Fatalf("insert mapping workflow: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tasks (owner_id, task_id, workflow_id, status, definition_rev)
VALUES ($1, $2, $3, 'ready', 1)`, owner, task, workflow); err != nil {
		t.Fatalf("insert mapping task: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO task_session_permissions
(owner_id, task_id, session_key, agent_id, instance_id, instance_generation, scopes, version, status)
VALUES ($1, $2, 'session-v1', $3, $4, 3, '["task.claim","task.submit"]', 1, 'active')`, owner, task, agent, instance); err != nil {
		t.Fatalf("insert Task/session permission mapping: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO agent_cards (owner_id, agent_id, card_version, name, card_summary, permissions_ref, skills, capabilities)
VALUES ($1, $2, 7, 'agent', 'card-summary-v7', 'permission-ref-v7', '[]', '[]')`, owner, agent); err != nil {
		t.Fatalf("insert mapping agent card: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO assignments
(owner_id, dispatch_id, project_id, workflow_id, task_id, generation, round_id, graph_rev, agent_id, instance_binding_key, recovery_epoch, dispatch_expires_at, status, authorization_binding)
VALUES ($1, $2, $3, $4, $5, 4, $6, 7, $7, 'instance-binding', 'epoch-1', now() + interval '1 hour', 'offered', '{}')`, owner, dispatch, project, workflow, task, round, agent); err != nil {
		t.Fatalf("insert mapping assignment: %v", err)
	}
	exec(`UPDATE tasks SET current_dispatch_id = $1, current_dispatch_generation = 4 WHERE owner_id = $2 AND task_id = $3`, dispatch, owner, task)
	exec(`UPDATE workflows SET graph_rev = 8 WHERE owner_id = $1 AND workflow_id = $2`, owner, workflow)

	if _, err := tx.ExecContext(ctx, `INSERT INTO attempts
(owner_id, attempt_id, task_id, generation, fence, input_id, agent_id, card_version, instance_id, instance_generation, launch_id, status)
VALUES ($1, $2, $3, 4, 9, $4, $5, 7, $6, 3, '10000000-0000-4000-8000-000000000017', 'leased')`, owner, attempt, task, input, agent, instance); err != nil {
		t.Fatalf("insert mapping attempt: %v", err)
	}
	progressAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	livenessAt := time.Date(2026, time.January, 2, 3, 5, 5, 0, time.UTC)
	nextLivenessAt := livenessAt.Add(time.Minute)
	if _, err := tx.ExecContext(ctx, `INSERT INTO leases
(owner_id, lease_id, task_id, attempt_id, agent_id, instance_id, instance_generation, fence, credential_id, grant_binding_key, permission_ceiling, last_progress_seq, liveness_at, progress_at, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, 3, 9, $7, 'grant-binding', '{}', 11, $8, $9, $10)`, owner, lease, task, attempt, agent, instance, credential, livenessAt, progressAt, livenessAt.Add(10*time.Minute)); err != nil {
		t.Fatalf("insert mapping lease: %v", err)
	}
	exec(`UPDATE tasks SET claim_lease_id = $1, active_lease_id = $1 WHERE owner_id = $2 AND task_id = $3`, lease, owner, task)
	exec(`UPDATE assignments SET claim_lease_id = $1 WHERE owner_id = $2 AND dispatch_id = $3`, lease, owner, dispatch)
	exec(`UPDATE leases SET liveness_at = $1 WHERE owner_id = $2 AND lease_id = $3`, nextLivenessAt, owner, lease)

	var storedDispatch, storedClaimLease, storedActiveLease, storedAssignmentLease, storedLease, storedRound string
	var frozenGraphRev, currentGraphRev, dispatchGeneration int64
	if err := tx.QueryRowContext(ctx, `SELECT tasks.current_dispatch_id, tasks.current_dispatch_generation,
tasks.claim_lease_id, tasks.active_lease_id, assignments.claim_lease_id, leases.lease_id,
assignments.round_id, assignments.graph_rev, workflows.graph_rev
FROM tasks
JOIN assignments ON assignments.owner_id = tasks.owner_id AND assignments.dispatch_id = tasks.current_dispatch_id
JOIN leases ON leases.owner_id = tasks.owner_id AND leases.lease_id = tasks.active_lease_id
JOIN workflows ON workflows.owner_id = tasks.owner_id AND workflows.workflow_id = tasks.workflow_id
WHERE tasks.owner_id = $1 AND tasks.task_id = $2`, owner, task).Scan(&storedDispatch, &dispatchGeneration, &storedClaimLease, &storedActiveLease, &storedAssignmentLease, &storedLease, &storedRound, &frozenGraphRev, &currentGraphRev); err != nil {
		t.Fatalf("read frozen assignment and lease references: %v", err)
	}
	if storedDispatch != dispatch || dispatchGeneration != 4 || storedClaimLease != lease || storedActiveLease != lease || storedAssignmentLease != lease || storedLease != lease || storedRound != round || frozenGraphRev != 7 || currentGraphRev != 8 {
		t.Fatalf("frozen assignment/lease mapping mismatch dispatch=%s generation=%d claim=%s active=%s assignment_claim=%s lease=%s round=%s graph=%d current_graph=%d", storedDispatch, dispatchGeneration, storedClaimLease, storedActiveLease, storedAssignmentLease, storedLease, storedRound, frozenGraphRev, currentGraphRev)
	}
	var storedCardSummary, storedPermissionsRef string
	var storedCardVersion int64
	if err := tx.QueryRowContext(ctx, `SELECT agent_cards.card_summary, agent_cards.permissions_ref, attempts.card_version
FROM attempts JOIN agent_cards ON agent_cards.owner_id = attempts.owner_id AND agent_cards.agent_id = attempts.agent_id AND agent_cards.card_version = attempts.card_version
WHERE attempts.owner_id = $1 AND attempts.attempt_id = $2`, owner, attempt).Scan(&storedCardSummary, &storedPermissionsRef, &storedCardVersion); err != nil {
		t.Fatalf("read exact Card version recorded by Attempt: %v", err)
	}
	if storedCardSummary != "card-summary-v7" || storedPermissionsRef != "permission-ref-v7" || storedCardVersion != 7 {
		t.Fatalf("Card mapping mismatch summary=%q permission_ref=%q version=%d", storedCardSummary, storedPermissionsRef, storedCardVersion)
	}
	var storedLivenessAt, storedProgressAt time.Time
	var storedProgressSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT liveness_at, progress_at, last_progress_seq FROM leases WHERE owner_id = $1 AND lease_id = $2`, owner, lease).Scan(&storedLivenessAt, &storedProgressAt, &storedProgressSeq); err != nil {
		t.Fatalf("read lease liveness and progress: %v", err)
	}
	if !storedLivenessAt.Equal(nextLivenessAt) || !storedProgressAt.Equal(progressAt) || storedProgressSeq != 11 {
		t.Fatalf("heartbeat liveness changed progress: liveness=%s progress=%s seq=%d", storedLivenessAt, storedProgressAt, storedProgressSeq)
	}

	stepInsert := `INSERT INTO integration_steps
(owner_id, parent_task_id, round_id, integration_generation, ordinal, step_no, expected_old_oid, source_head_oid, effect_id, status)
VALUES ($1, $2, $3, $4, 1, $5, 'old', 'head', $6, 'prepared')`
	if got, err := tx.ExecContext(ctx, stepInsert, owner, task, round, 1, 1, effect); err != nil {
		t.Fatalf("insert first integration step: %v", err)
	} else if rows, _ := got.RowsAffected(); rows != 1 {
		t.Fatalf("first integration step affected %d rows, want 1", rows)
	}
	if got, err := tx.ExecContext(ctx, stepInsert+` ON CONFLICT (owner_id, parent_task_id, round_id, integration_generation, ordinal) DO NOTHING`, owner, task, round, 1, 2, "10000000-0000-4000-8000-000000000018"); err != nil {
		t.Fatalf("insert duplicate integration ordinal: %v", err)
	} else if rows, _ := got.RowsAffected(); rows != 0 {
		t.Fatalf("duplicate integration ordinal affected %d rows, want 0", rows)
	}
	if got, err := tx.ExecContext(ctx, stepInsert+` ON CONFLICT (owner_id, parent_task_id, round_id, integration_generation, ordinal) DO NOTHING`, owner, task, round, 2, 1, "10000000-0000-4000-8000-000000000019"); err != nil {
		t.Fatalf("insert integration ordinal in a distinct candidate generation: %v", err)
	} else if rows, _ := got.RowsAffected(); rows != 1 {
		t.Fatalf("distinct integration generation affected %d rows, want 1", rows)
	}

	linkInsert := `INSERT INTO artifact_links (owner_id, subject_type, subject_id, artifact_id, role) VALUES ($1, 'result', $2, $3, $4)`
	if _, err := tx.ExecContext(ctx, linkInsert, owner, task, artifact, "proof"); err != nil {
		t.Fatalf("insert artifact link: %v", err)
	}
	if got, err := tx.ExecContext(ctx, linkInsert+` ON CONFLICT (owner_id, subject_type, subject_id, artifact_id) DO NOTHING`, owner, task, artifact, "report"); err != nil {
		t.Fatalf("insert duplicate artifact association: %v", err)
	} else if rows, _ := got.RowsAffected(); rows != 0 {
		t.Fatalf("duplicate artifact association affected %d rows, want 0", rows)
	}

	oldSubscription := "10000000-0000-4000-8000-000000000020"
	newSubscription := "10000000-0000-4000-8000-000000000021"
	subscriptionInsert := `INSERT INTO subscriptions
(owner_id, subscription_id, binding_key, agent_id, instance_binding_key, filters, revision, expires_at, status, target_ref)
VALUES ($1, $2, 'stable-binding', $3, 'instance-binding', '{}', $4, $5, $6, 'callback-ref')`
	if _, err := tx.ExecContext(ctx, subscriptionInsert, owner, oldSubscription, agent, 1, time.Now().Add(-time.Hour), "expired"); err != nil {
		t.Fatalf("insert expired subscription history: %v", err)
	}
	if _, err := tx.ExecContext(ctx, subscriptionInsert, owner, newSubscription, agent, 2, time.Now().Add(time.Hour), "active"); err != nil {
		t.Fatalf("insert replacement subscription history: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO subscription_bindings (owner_id, binding_key, current_subscription_id, revision)
VALUES ($1, 'stable-binding', $2, 2)`, owner, newSubscription); err != nil {
		t.Fatalf("point stable binding at replacement subscription: %v", err)
	}
	if got, err := tx.ExecContext(ctx, `INSERT INTO subscription_bindings (owner_id, binding_key, current_subscription_id, revision)
VALUES ($1, 'stable-binding', $2, 1)
ON CONFLICT (owner_id, binding_key) DO UPDATE SET current_subscription_id = EXCLUDED.current_subscription_id, revision = EXCLUDED.revision
WHERE subscription_bindings.revision < EXCLUDED.revision`, owner, oldSubscription); err != nil {
		t.Fatalf("replay stale subscription pointer: %v", err)
	} else if rows, _ := got.RowsAffected(); rows != 0 {
		t.Fatalf("stale subscription pointer affected %d rows, want 0", rows)
	}
	if got, err := tx.ExecContext(ctx, `INSERT INTO subscription_bindings (owner_id, binding_key, current_subscription_id, revision)
VALUES ($1, 'another-binding', $2, 2) ON CONFLICT DO NOTHING`, owner, newSubscription); err != nil {
		t.Fatalf("check subscription target uniqueness: %v", err)
	} else if rows, _ := got.RowsAffected(); rows != 0 {
		t.Fatalf("reused subscription target affected %d rows, want 0", rows)
	}
	var activeSubscription, activeStatus string
	if err := tx.QueryRowContext(ctx, `SELECT subscription_bindings.current_subscription_id, subscriptions.status
FROM subscription_bindings JOIN subscriptions ON subscriptions.owner_id = subscription_bindings.owner_id AND subscriptions.subscription_id = subscription_bindings.current_subscription_id
WHERE subscription_bindings.owner_id = $1 AND subscription_bindings.binding_key = 'stable-binding'`, owner).Scan(&activeSubscription, &activeStatus); err != nil {
		t.Fatalf("read current subscription pointer: %v", err)
	}
	if activeSubscription != newSubscription || activeStatus != "active" {
		t.Fatalf("current subscription pointer = %s/%s, want %s/active", activeSubscription, activeStatus, newSubscription)
	}

	assertBudgetRequestShares(t, ctx, tx, owner, attempt)

	if _, err := tx.ExecContext(ctx, `INSERT INTO effects
(owner_id, effect_id, effect_type, target_ref, idempotency_key, execution_generation, expected_old_oid, expected_new_oid, observed_oid, recovery_epoch, fence, round_id, manifest_digest, status)
VALUES ($1, $2, 'git_ref_update', 'repo:ref', 'effect-key-1', 4, 'expected-old', 'expected-new', 'observed-third', 'epoch-1', 9, $3, 'manifest-sha', 'blocked')`, owner, effect, round); err != nil {
		t.Fatalf("insert Git effect intent: %v", err)
	}
	var oldOID, newOID, observedOID, effectKey string
	var effectGeneration int64
	if err := tx.QueryRowContext(ctx, `SELECT expected_old_oid, expected_new_oid, observed_oid, idempotency_key, execution_generation
FROM effects WHERE owner_id = $1 AND effect_id = $2`, owner, effect).Scan(&oldOID, &newOID, &observedOID, &effectKey, &effectGeneration); err != nil {
		t.Fatalf("read Git effect intent: %v", err)
	}
	if oldOID != "expected-old" || newOID != "expected-new" || observedOID != "observed-third" || effectKey != "effect-key-1" || effectGeneration != 4 {
		t.Fatalf("Git effect fields = %s/%s/%s/%s/%d", oldOID, newOID, observedOID, effectKey, effectGeneration)
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO command_receipts
(owner_id, credential_id, grant_binding_key, instance_binding_key, operation, operation_scope_key, target_type, target_id, execution_generation, attempt_id, idempotency_key, request_digest, authorization_version, response_payload)
VALUES ($1, $2, 'grant-binding', 'instance-binding', 'report_progress', 'task-scope', 'task', $3, 4, $4, 'receipt-key', 'request-sha', 8, '{}')`, owner, credential, task, attempt); err != nil {
		t.Fatalf("insert command receipt target: %v", err)
	}
	var targetType, targetID string
	var receiptGeneration int64
	if err := tx.QueryRowContext(ctx, `SELECT target_type, target_id, execution_generation FROM command_receipts
WHERE owner_id = $1 AND credential_id = $2 AND operation = 'report_progress' AND idempotency_key = 'receipt-key'`, owner, credential).Scan(&targetType, &targetID, &receiptGeneration); err != nil {
		t.Fatalf("read command receipt target and generation: %v", err)
	}
	if targetType != "task" || targetID != task || receiptGeneration != 4 {
		t.Fatalf("command receipt target mapping = %s/%s/%d", targetType, targetID, receiptGeneration)
	}
}

func assertBudgetRequestShares(t *testing.T, ctx context.Context, tx *sql.Tx, owner, attempt string) {
	t.Helper()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, statement, args...); err != nil {
			t.Fatalf("budget fixture: %v, SQL %s", err, statement)
		}
	}
	exec(`INSERT INTO budget_requests (owner_id, request_id, attempt_id, requested_units, status, source_ref)
VALUES ($1, 'first', $2, 3, 'unknown', 'provider-a'), ($1, 'second', $2, 7, 'unknown', 'provider-b')`, owner, attempt)
	ledgers := []string{"owner", "project", "task"}
	for _, ledger := range ledgers {
		exec(`INSERT INTO budget_reservations
(owner_id, reservation_id, attempt_id, ledger_key, reserved_units, unknown_units, status, source_ref)
VALUES ($1, gen_random_uuid(), $2, $3, 10, 10, 'unknown', 'attempt')`, owner, attempt, ledger)
		exec(`INSERT INTO budget_request_reservations
(owner_id, request_id, ledger_key, reserved_units, unknown_units, status, source_ref)
SELECT owner_id, request_id, $3, requested_units, requested_units, status, source_ref
FROM budget_requests WHERE owner_id = $1 AND attempt_id = $2`, owner, attempt, ledger)
	}

	// Check both shares against the same attempt total on each ledger.
	check := func(firstStatus string, confirmed, unknown int) {
		t.Helper()
		for _, ledger := range ledgers {
			var matches int
			err := tx.QueryRowContext(ctx, `SELECT count(*)
FROM budget_requests q
JOIN budget_request_reservations s USING (owner_id, request_id)
JOIN budget_reservations r USING (owner_id, attempt_id, ledger_key)
WHERE q.owner_id = $1 AND q.attempt_id = $2 AND s.ledger_key = $3
  AND r.reserved_units = 10 AND r.confirmed_units = $4 AND r.unknown_units = $5::bigint + 7
  AND q.status = s.status AND q.requested_units = s.reserved_units
  AND ((q.request_id = 'first' AND s.status = $6 AND s.reserved_units = 3
        AND s.confirmed_units = $4 AND s.unknown_units = $5)
    OR (q.request_id = 'second' AND s.status = 'unknown' AND s.reserved_units = 7
        AND s.confirmed_units = 0 AND s.unknown_units = 7))`,
				owner, attempt, ledger, confirmed, unknown, firstStatus).Scan(&matches)
			if err != nil || matches != 2 {
				t.Fatalf("ledger %s with first request %s: matched %d shares, want 2, err=%v", ledger, firstStatus, matches, err)
			}
		}
		t.Logf("one attempt, ledgers %v: first=%s confirmed=%d unknown=%d, second=unknown confirmed=0 unknown=7, total unknown=%d per ledger",
			ledgers, firstStatus, confirmed, unknown, unknown+7)
	}
	check("unknown", 0, 3)
	exec(`UPDATE budget_requests SET status = 'settled' WHERE owner_id = $1 AND request_id = 'first'`, owner)
	exec(`UPDATE budget_request_reservations SET status = 'settled', confirmed_units = 3, unknown_units = 0
WHERE owner_id = $1 AND request_id = 'first'`, owner)
	exec(`UPDATE budget_reservations SET confirmed_units = confirmed_units + 3, unknown_units = unknown_units - 3
WHERE owner_id = $1 AND attempt_id = $2`, owner, attempt)
	check("settled", 3, 0)

	exec("SAVEPOINT duplicate_share")
	_, err := tx.ExecContext(ctx, `INSERT INTO budget_request_reservations
(owner_id, request_id, ledger_key, reserved_units, status, source_ref)
VALUES ($1, 'second', 'task', 1, 'reserved', 'duplicate')`, owner)
	var conflict *pgconn.PgError
	if !errors.As(err, &conflict) || conflict.Code != "23505" || conflict.ConstraintName != "budget_shares_owner_request_ledger_unique" {
		t.Fatalf("expected duplicate request/ledger rejection, got %v", err)
	}
	exec("ROLLBACK TO SAVEPOINT duplicate_share")
	t.Logf("duplicate request/ledger rejected: SQLSTATE %s, %s", conflict.Code, conflict.ConstraintName)
}

func assertLegacyMigrationLedgerRejected(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	const schema = "loom_legacy_migration_fixture"
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create legacy migration test schema: %v", err)
	}
	defer func() {
		if _, err := db.ExecContext(context.Background(), "SET search_path TO public"); err != nil {
			t.Errorf("restore PostgreSQL test search path: %v", err)
		}
		if _, err := db.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("remove isolated legacy test schema: %v", err)
		}
	}()
	if _, err := db.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatalf("select legacy migration test schema: %v", err)
	}
	for _, statement := range []string{
		`CREATE TABLE loom_schema_migrations (version text NOT NULL UNIQUE, applied_at timestamptz NOT NULL DEFAULT now())`,
		`CREATE TABLE loom_kernel_bootstrap (name text NOT NULL UNIQUE, installed_at timestamptz NOT NULL DEFAULT now())`,
		`INSERT INTO loom_schema_migrations (version) VALUES ('0001_kernel_bootstrap')`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("prepare legacy migration fixture: %v", err)
		}
	}
	for name, operation := range map[string]func() error{
		"apply":    func() error { return ApplyMigrations(ctx, db) },
		"rollback": func() error { return RollbackMigrations(ctx, db) },
	} {
		err := operation()
		if err == nil || !strings.Contains(err.Error(), "migration ledger is incompatible") || strings.Contains(err.Error(), "SQLSTATE 42703") {
			t.Errorf("legacy %s result = %v, want clear incompatible-ledger error", name, err)
		}
	}
	var legacyRows, coreTables int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM loom_schema_migrations`).Scan(&legacyRows); err != nil {
		t.Fatalf("read preserved legacy migration ledger: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' AND table_name NOT IN ('loom_schema_migrations', 'loom_kernel_bootstrap')`).Scan(&coreTables); err != nil {
		t.Fatalf("check no core tables were applied to legacy schema: %v", err)
	}
	if legacyRows != 1 || coreTables != 0 {
		t.Fatalf("legacy ledger preservation = rows:%d core_tables:%d, want 1/0", legacyRows, coreTables)
	}
}

func TestMigrationAtomicFailure(t *testing.T) {
	if os.Getenv("LOOM_PG_FIXTURE") != "1" {
		t.Skip("isolated fixture required")
	}
	db := fixturePool(t)
	ctx := t.Context()
	mustPG(t, ApplyMigrations(ctx, db))
	bad := migration{version: "rollback_probe", checksum: "probe", up: `CREATE TABLE IF NOT EXISTS rollback_probe (owner_id uuid NOT NULL);
 CREATE INDEX IF NOT EXISTS rollback_probe_idx ON rollback_probe (missing_column);`}
	err := applyMigration(ctx, db, bad)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42703" {
		t.Fatalf("wanted PostgreSQL undefined_column after table creation, got %v", err)
	}
	var clean bool
	mustPG(t, db.QueryRowContext(ctx, `SELECT to_regclass('rollback_probe') IS NULL AND NOT EXISTS(SELECT FROM loom_schema_migrations WHERE version='rollback_probe')`).Scan(&clean))
	if !clean {
		t.Fatal("partial schema or ledger survived failure")
	}
	assertMigrationLedgerRows(t, ctx, db, 5)
	assertCoreSchema(t, ctx, db, true)
}
