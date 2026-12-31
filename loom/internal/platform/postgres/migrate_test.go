package postgres

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

type ddlRecordingExecer struct {
	statements []string
}

func (execer *ddlRecordingExecer) ExecContext(_ context.Context, statement string, _ ...any) (sql.Result, error) {
	execer.statements = append(execer.statements, statement)
	return nil, nil
}

func TestEmbeddedMigrationPlanIsValidatedAndPaired(t *testing.T) {
	plan, err := loadMigrationPlan()
	if err != nil {
		t.Fatalf("load embedded migration plan: %v", err)
	}
	if len(plan) != 1 {
		t.Fatalf("expected one initial migration, got %d", len(plan))
	}
	if plan[0].version != "0001_kernel_core" {
		t.Fatalf("unexpected migration version %q", plan[0].version)
	}
	if len(plan[0].checksum) != 64 {
		t.Fatalf("unexpected migration checksum length %d", len(plan[0].checksum))
	}
	for _, table := range []string{
		"workflows", "tasks", "agents", "results", "events", "grants", "assignments",
		"integrations", "command_receipts", "physical_slots", "budget_reservations",
	} {
		if !strings.Contains(plan[0].up, "CREATE TABLE IF NOT EXISTS "+table+" (") {
			t.Errorf("forward migration is missing core table %q", table)
		}
	}
	if err := ValidateMigrationDDL(createMigrationLedger); err != nil {
		t.Fatalf("migration ledger DDL is outside the whitelist: %v", err)
	}
}

func TestApplyAndRollbackRejectNilDatabase(t *testing.T) {
	tests := []struct {
		name string
		run  func() error
	}{
		{name: "apply", run: func() error { return ApplyMigrations(t.Context(), nil) }},
		{name: "rollback", run: func() error { return RollbackMigrations(t.Context(), nil) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.run(); err == nil {
				t.Fatal("migration operation accepted a nil database")
			}
		})
	}
}

func TestExecuteValidatedDDLRejectsWholeDocumentBeforeExecuting(t *testing.T) {
	execer := &ddlRecordingExecer{}
	ddl := "CREATE TABLE a (id uuid)\nCREATE TABLE b (id uuid);"
	if err := executeValidatedDDL(context.Background(), execer, ddl, ddlMigrationMode); err == nil {
		t.Fatal("executeValidatedDDL accepted statements without an intervening semicolon")
	}
	if len(execer.statements) != 0 {
		t.Fatalf("executeValidatedDDL executed %d statements before validation failed", len(execer.statements))
	}
}
