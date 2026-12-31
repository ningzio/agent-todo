package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
)

//go:embed migrations/up/*.sql
var upMigrationFiles embed.FS

//go:embed migrations/down/*.sql
var downMigrationFiles embed.FS

const createMigrationLedger = `CREATE TABLE IF NOT EXISTS loom_schema_migrations (
	version text NOT NULL UNIQUE,
	checksum text NOT NULL,
	applied_at timestamptz NOT NULL DEFAULT now()
)`

type migration struct {
	version  string
	up       string
	down     string
	checksum string
}

type ddlExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// ApplyMigrations applies the embedded forward migrations in filename order.
// It is intended for a single bootstrap process, as documented in README.md.
func ApplyMigrations(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("postgres migration database is nil")
	}
	plan, err := loadMigrationPlan()
	if err != nil {
		return err
	}
	if err := executeValidatedDDL(ctx, db, createMigrationLedger, ddlMigrationMode); err != nil {
		return fmt.Errorf("create migration ledger: %w", err)
	}
	if err := validateMigrationLedger(ctx, db); err != nil {
		return err
	}
	for _, item := range plan {
		if err := applyMigration(ctx, db, item); err != nil {
			return fmt.Errorf("apply migration %q: %w", item.version, err)
		}
	}
	return nil
}

// RollbackMigrations removes applied embedded migrations in reverse filename
// order. The migration ledger remains so the same schema can be reapplied.
func RollbackMigrations(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("postgres migration database is nil")
	}
	plan, err := loadMigrationPlan()
	if err != nil {
		return err
	}
	if err := executeValidatedDDL(ctx, db, createMigrationLedger, ddlMigrationMode); err != nil {
		return fmt.Errorf("create migration ledger: %w", err)
	}
	if err := validateMigrationLedger(ctx, db); err != nil {
		return err
	}
	for index := len(plan) - 1; index >= 0; index-- {
		if err := rollbackMigration(ctx, db, plan[index]); err != nil {
			return fmt.Errorf("roll back migration %q: %w", plan[index].version, err)
		}
	}
	return nil
}

func validateMigrationLedger(ctx context.Context, db *sql.DB) error {
	var requiredColumns int
	if err := db.QueryRowContext(ctx, `SELECT count(*)
FROM information_schema.columns
WHERE table_schema = current_schema()
  AND table_name = 'loom_schema_migrations'
  AND column_name IN ('version', 'checksum', 'applied_at')`).Scan(&requiredColumns); err != nil {
		return fmt.Errorf("inspect migration ledger schema: %w", err)
	}
	if requiredColumns != 3 {
		return fmt.Errorf("migration ledger is incompatible: require version, checksum, and applied_at columns; legacy ledgers are not upgraded automatically, use a fresh database or explicitly recreate an empty development fixture")
	}
	return nil
}

func applyMigration(ctx context.Context, db *sql.DB, item migration) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var recordedChecksum string
	err = tx.QueryRowContext(ctx,
		"SELECT checksum FROM loom_schema_migrations WHERE version = $1", item.version,
	).Scan(&recordedChecksum)
	if err == nil {
		if recordedChecksum != item.checksum {
			return fmt.Errorf("migration checksum mismatch for %q", item.version)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration check: %w", err)
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check migration version: %w", err)
	}
	if err := executeValidatedDDL(ctx, tx, item.up, ddlMigrationMode); err != nil {
		return fmt.Errorf("execute migration DDL: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO loom_schema_migrations (version, checksum) VALUES ($1, $2)", item.version, item.checksum,
	); err != nil {
		return fmt.Errorf("record migration version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration: %w", err)
	}
	return nil
}

func rollbackMigration(ctx context.Context, db *sql.DB, item migration) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin rollback transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var recordedChecksum string
	err = tx.QueryRowContext(ctx,
		"SELECT checksum FROM loom_schema_migrations WHERE version = $1", item.version,
	).Scan(&recordedChecksum)
	if errors.Is(err, sql.ErrNoRows) {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit rollback check: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("check migration version: %w", err)
	}
	if recordedChecksum != item.checksum {
		return fmt.Errorf("migration checksum mismatch for %q", item.version)
	}
	if err := executeValidatedDDL(ctx, tx, item.down, ddlRollbackMode); err != nil {
		return fmt.Errorf("execute rollback DDL: %w", err)
	}
	result, err := tx.ExecContext(ctx,
		"DELETE FROM loom_schema_migrations WHERE version = $1 AND checksum = $2", item.version, item.checksum,
	)
	if err != nil {
		return fmt.Errorf("remove migration ledger row: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count removed migration rows: %w", err)
	}
	if rows != 1 {
		return fmt.Errorf("remove migration ledger row: expected one row, got %d", rows)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit rollback: %w", err)
	}
	return nil
}

func executeValidatedDDL(ctx context.Context, execer ddlExecer, source string, mode ddlMode) error {
	statements, err := parseDDL(source, mode)
	if err != nil {
		return err
	}
	for index, statement := range statements {
		if _, err := execer.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("execute statement %d: %w", index+1, err)
		}
	}
	return nil
}

func loadMigrationPlan() ([]migration, error) {
	upPaths, err := fs.Glob(upMigrationFiles, "migrations/up/*.sql")
	if err != nil {
		return nil, fmt.Errorf("list embedded forward migrations: %w", err)
	}
	if len(upPaths) == 0 {
		return nil, errors.New("no embedded PostgreSQL migrations found")
	}
	downPaths, err := fs.Glob(downMigrationFiles, "migrations/down/*.sql")
	if err != nil {
		return nil, fmt.Errorf("list embedded rollback migrations: %w", err)
	}
	downByVersion := make(map[string]string, len(downPaths))
	for _, filename := range downPaths {
		version := strings.TrimSuffix(path.Base(filename), ".sql")
		if _, exists := downByVersion[version]; exists {
			return nil, fmt.Errorf("duplicate rollback migration version %q", version)
		}
		contents, err := downMigrationFiles.ReadFile(filename)
		if err != nil {
			return nil, fmt.Errorf("read embedded rollback migration %q: %w", filename, err)
		}
		downByVersion[version] = string(contents)
	}

	plan := make([]migration, 0, len(upPaths))
	for _, filename := range upPaths {
		version := strings.TrimSuffix(path.Base(filename), ".sql")
		down, exists := downByVersion[version]
		if !exists {
			return nil, fmt.Errorf("rollback migration %q is missing", version)
		}
		upBytes, err := upMigrationFiles.ReadFile(filename)
		if err != nil {
			return nil, fmt.Errorf("read embedded migration %q: %w", filename, err)
		}
		up := string(upBytes)
		if _, err := parseDDL(up, ddlMigrationMode); err != nil {
			return nil, fmt.Errorf("validate migration %q: %w", version, err)
		}
		if _, err := parseDDL(down, ddlRollbackMode); err != nil {
			return nil, fmt.Errorf("validate rollback migration %q: %w", version, err)
		}
		digest := sha256.Sum256(upBytes)
		plan = append(plan, migration{
			version:  version,
			up:       up,
			down:     down,
			checksum: hex.EncodeToString(digest[:]),
		})
		delete(downByVersion, version)
	}
	if len(downByVersion) != 0 {
		return nil, errors.New("rollback migration has no matching forward migration")
	}
	return plan, nil
}
