package postgres

import (
	"io/fs"
	"testing"
)

func TestEmbeddedMigrationPresent(t *testing.T) {
	t.Helper()

	files, err := fs.Glob(migrationFiles, "migrations/*.sql")
	if err != nil {
		t.Fatalf("list embedded migrations: %v", err)
	}
	if len(files) != 1 || files[0] != "migrations/0001_kernel_bootstrap.sql" {
		t.Fatalf("unexpected embedded migration set: %v", files)
	}
	contents, err := migrationFiles.ReadFile(files[0])
	if err != nil {
		t.Fatalf("read embedded migration: %v", err)
	}
	if len(contents) == 0 {
		t.Fatal("embedded migration is empty")
	}
}
