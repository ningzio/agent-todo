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
	if len(plan) != 5 {
		t.Fatalf("expected five migrations, got %d", len(plan))
	}
	if plan[0].version != "0001_kernel_core" || plan[1].version != "0002_task_session_permissions" || plan[2].version != "0003_execution_evidence" || plan[3].version != "0004_hub_tokens" || plan[4].version != "0005_mcp_surface" {
		t.Fatalf("unexpected migration versions %q, %q, %q, %q, and %q", plan[0].version, plan[1].version, plan[2].version, plan[3].version, plan[4].version)
	}
	for _, item := range plan {
		if len(item.checksum) != 64 {
			t.Fatalf("unexpected migration %q checksum length %d", item.version, len(item.checksum))
		}
	}
	for _, table := range []string{
		"workflows", "tasks", "agents", "results", "events", "grants", "assignments",
		"integrations", "command_receipts", "physical_slots", "budget_reservations",
	} {
		if !strings.Contains(plan[0].up, "CREATE TABLE IF NOT EXISTS "+table+" (") {
			t.Errorf("forward migration is missing core table %q", table)
		}
	}
	if !strings.Contains(plan[1].up, "CREATE TABLE IF NOT EXISTS task_session_permissions (") || !strings.Contains(plan[1].down, "DROP TABLE IF EXISTS task_session_permissions;") {
		t.Fatal("Task/session permission migration is missing its paired up/down table operation")
	}
	if !strings.Contains(plan[3].up, "CREATE TABLE IF NOT EXISTS hub_tokens (") || !strings.Contains(plan[3].down, "DROP TABLE IF EXISTS hub_tokens;") {
		t.Fatal("hub token migration is missing its paired up/down table operation")
	}
	for _, table := range []string{"hub_agent_permissions", "hub_idempotency", "artifact_upload_sessions", "task_questions", "task_reviews"} {
		if !strings.Contains(plan[4].up, "CREATE TABLE IF NOT EXISTS "+table+" (") || !strings.Contains(plan[4].down, "DROP TABLE IF EXISTS "+table+";") {
			t.Errorf("MCP surface migration is missing its paired up/down table operation for %q", table)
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
