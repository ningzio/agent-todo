//go:build pg

package postgres

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

const defaultFixtureDSN = "postgres://loom_fixture:loom_fixture_local_only@127.0.0.1:55432/loom_test?sslmode=disable"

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
	db.SetMaxOpenConns(4)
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
	assertMigrationLedgerRows(t, ctx, db, 1)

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
	assertMigrationLedgerRows(t, ctx, db, 1)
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
		expectedTables = 39
	}
	if tableCount != expectedTables {
		t.Fatalf("core table count = %d, want %d", tableCount, expectedTables)
	}
	if !present {
		return
	}
	expectedNames := map[string]struct{}{
		"agents": {}, "agent_cards": {}, "agent_instances": {}, "grants": {}, "credential_ceilings": {},
		"auth_guards": {}, "assignments": {}, "subscriptions": {}, "workflows": {}, "task_defs": {},
		"task_edges": {}, "tasks": {}, "child_rounds": {}, "input_bindings": {}, "parent_yields": {},
		"integrations": {}, "integration_items": {}, "integration_steps": {}, "inputs": {}, "attempts": {},
		"leases": {}, "checkpoints": {}, "results": {}, "rework_requests": {}, "artifacts": {},
		"artifact_links": {}, "blob_uploads": {}, "blob_upload_chunks": {}, "context_items": {},
		"budget_ledgers": {}, "usage_updates": {}, "physical_slots": {}, "budget_reservations": {},
		"effects": {}, "command_receipts": {}, "once_use_consumptions": {}, "event_counters": {},
		"events": {}, "wake_outbox": {},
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

	var uniqueConstraints, indexes int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_constraint AS constraint_rows
JOIN pg_class AS relation_rows ON relation_rows.oid = constraint_rows.conrelid
JOIN pg_namespace AS namespace_rows ON namespace_rows.oid = relation_rows.relnamespace
WHERE namespace_rows.nspname = 'public' AND constraint_rows.contype = 'u' AND relation_rows.relname <> 'loom_schema_migrations'`).Scan(&uniqueConstraints); err != nil {
		t.Fatalf("count unique constraints: %v", err)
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
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_indexes WHERE schemaname = 'public'`).Scan(&indexes); err != nil {
		t.Fatalf("count indexes: %v", err)
	}
	if uniqueConstraints != 50 || indexes < 69 {
		t.Fatalf("schema has too few unique constraints or indexes: unique=%d indexes=%d", uniqueConstraints, indexes)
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
	if want == 1 {
		var version, checksum string
		if err := db.QueryRowContext(ctx, "SELECT version, checksum FROM loom_schema_migrations").Scan(&version, &checksum); err != nil {
			t.Fatalf("read migration checksum: %v", err)
		}
		if version != "0001_kernel_core" || len(checksum) != 64 {
			t.Fatalf("unexpected migration ledger entry version=%q checksum_length=%d", version, len(checksum))
		}
	}
}
