package postgres

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// ApplyMigrations applies embedded migrations in filename order.
// The initial runner is intended for a single bootstrap process.
func ApplyMigrations(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("postgres migration database is nil")
	}

	files, err := fs.Glob(migrationFiles, "migrations/*.sql")
	if err != nil {
		return fmt.Errorf("list embedded migrations: %w", err)
	}
	if len(files) == 0 {
		return errors.New("no embedded PostgreSQL migrations found")
	}

	const createLedger = `CREATE TABLE IF NOT EXISTS loom_schema_migrations (
		version text NOT NULL UNIQUE,
		applied_at timestamptz NOT NULL DEFAULT now()
	)`
	if _, err := db.ExecContext(ctx, createLedger); err != nil {
		return fmt.Errorf("create migration ledger: %w", err)
	}

	for _, filename := range files {
		statement, err := migrationFiles.ReadFile(filename)
		if err != nil {
			return fmt.Errorf("read embedded migration %q: %w", filename, err)
		}
		version := strings.TrimSuffix(path.Base(filename), ".sql")
		if err := applyMigration(ctx, db, version, string(statement)); err != nil {
			return fmt.Errorf("apply migration %q: %w", version, err)
		}
	}

	return nil
}

func applyMigration(ctx context.Context, db *sql.DB, version, statement string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration transaction: %w", err)
	}

	var applied bool
	if err := tx.QueryRowContext(ctx,
		"SELECT EXISTS (SELECT 1 FROM loom_schema_migrations WHERE version = $1)", version,
	).Scan(&applied); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("check migration version: %w", err)
	}
	if applied {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration check: %w", err)
		}
		return nil
	}

	if _, err := tx.ExecContext(ctx, statement); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("execute migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO loom_schema_migrations (version) VALUES ($1)", version,
	); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("record migration version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration: %w", err)
	}

	return nil
}
