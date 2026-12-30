//go:build pg

package postgres

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPostgresFixtureConnectivity(t *testing.T) {
	if os.Getenv("LOOM_PG_FIXTURE") != "1" {
		t.Skip("set LOOM_PG_FIXTURE=1 after starting the isolated Compose fixture")
	}

	connection, err := net.DialTimeout("tcp", "127.0.0.1:55432", time.Second)
	if err != nil {
		t.Fatalf("connect to the loopback PostgreSQL fixture port: %v", err)
	}
	_ = connection.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	composeFile := filepath.Join("..", "..", "..", "compose.pg.yaml")
	query := "SELECT current_database() || '|' || current_setting('server_version_num')"
	command := exec.CommandContext(ctx, "docker", "compose",
		"--project-name", "loom-pg-fixture",
		"-f", composeFile,
		"exec", "-T", "postgres",
		"psql", "-X", "-U", "loom_fixture", "-d", "loom_test", "-Atqc", query,
	)
	output, err := command.Output()
	if err != nil {
		t.Fatalf("query the isolated PostgreSQL fixture through psql: %v", err)
	}
	if got := strings.TrimSpace(string(output)); got != "loom_test|180007" {
		t.Fatalf("unexpected fixture database/version response %q", got)
	}

	migration, err := migrationFiles.ReadFile("migrations/0001_kernel_bootstrap.sql")
	if err != nil {
		t.Fatalf("read embedded bootstrap migration: %v", err)
	}
	applyMigration := exec.CommandContext(ctx, "docker", "compose",
		"--project-name", "loom-pg-fixture",
		"-f", composeFile,
		"exec", "-T", "postgres",
		"psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "loom_fixture", "-d", "loom_test", "-f", "-",
	)
	applyMigration.Stdin = strings.NewReader(string(migration))
	if output, err := applyMigration.CombinedOutput(); err != nil {
		t.Fatalf("apply embedded bootstrap migration in the fixture: %v: %s", err, strings.TrimSpace(string(output)))
	}

	verifyMigration := exec.CommandContext(ctx, "docker", "compose",
		"--project-name", "loom-pg-fixture",
		"-f", composeFile,
		"exec", "-T", "postgres",
		"psql", "-X", "-U", "loom_fixture", "-d", "loom_test", "-Atqc",
		"SELECT to_regclass('public.loom_kernel_bootstrap') IS NOT NULL",
	)
	output, err = verifyMigration.Output()
	if err != nil {
		t.Fatalf("verify bootstrap migration table: %v", err)
	}
	if got := strings.TrimSpace(string(output)); got != "t" {
		t.Fatalf("bootstrap migration table was not created: %q", got)
	}
}
