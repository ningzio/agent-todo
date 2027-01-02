package postgres

import "testing"

func TestValidateMigrationDDLAllowsSupportedConstructs(t *testing.T) {
	tests := map[string]string{
		"tables indexes and defaults": `
CREATE TABLE IF NOT EXISTS objects (
    owner_id uuid NOT NULL,
    object_id uuid NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    label text NOT NULL DEFAULT 'a; literal',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT objects_owner_id_unique UNIQUE (owner_id, object_id)
);
CREATE INDEX IF NOT EXISTS objects_owner_revision_idx ON objects (owner_id, revision);
`,
		"sequence and nextval": `
CREATE SEQUENCE IF NOT EXISTS event_sequence;
CREATE TABLE events (
    event_id bigint NOT NULL DEFAULT nextval('event_sequence'),
    owner_id uuid NOT NULL
);
`,
		"single statement without final separator": "CREATE TABLE records (owner_id uuid NOT NULL)",
	}
	for name, ddl := range tests {
		t.Run(name, func(t *testing.T) {
			if err := ValidateMigrationDDL(ddl); err != nil {
				t.Fatalf("ValidateMigrationDDL() rejected supported DDL: %v", err)
			}
		})
	}
}

func TestValidateRollbackDDLAllowsOnlyExplicitDrops(t *testing.T) {
	const ddl = `
DROP INDEX IF EXISTS records_owner_created_idx;
DROP TABLE IF EXISTS records;
DROP SEQUENCE IF EXISTS event_sequence;
`
	if err := ValidateRollbackDDL(ddl); err != nil {
		t.Fatalf("ValidateRollbackDDL() rejected supported rollback DDL: %v", err)
	}
}

func TestDDLReviewHeaderIsAllowedAtTheBeginning(t *testing.T) {
	const forward = "-- DDL-Review: task=T-872 reviewed-by=@reviewer\nCREATE TABLE reviewed_records (id uuid NOT NULL);"
	if err := ValidateMigrationDDL(forward); err != nil {
		t.Fatalf("ValidateMigrationDDL() rejected the review header: %v", err)
	}

	const rollback = "-- DDL-Review: task=T-872 reviewed-by=@reviewer\nDROP TABLE reviewed_records;"
	if err := ValidateRollbackDDL(rollback); err != nil {
		t.Fatalf("ValidateRollbackDDL() rejected the review header: %v", err)
	}
}

func TestValidateMigrationDDLRejectsUnsupportedConstructs(t *testing.T) {
	tests := map[string]string{
		"table foreign key":                `CREATE TABLE tasks (owner_id uuid NOT NULL, workflow_id uuid NOT NULL, CONSTRAINT tasks_workflow_fk FOREIGN KEY (owner_id, workflow_id) REFERENCES workflows (owner_id, workflow_id))`,
		"inline references":                `CREATE TABLE tasks (workflow_id uuid REFERENCES workflows (workflow_id))`,
		"table check":                      `CREATE TABLE tasks (owner_id uuid NOT NULL, CONSTRAINT tasks_state_check CHECK (state <> 'bad'))`,
		"inline check":                     `CREATE TABLE tasks (state text CHECK (state <> 'bad'))`,
		"primary key":                      `CREATE TABLE tasks (owner_id uuid NOT NULL, task_id uuid NOT NULL, PRIMARY KEY (owner_id, task_id))`,
		"alter table":                      `ALTER TABLE tasks ADD COLUMN status text`,
		"cascade drop":                     `DROP TABLE tasks CASCADE`,
		"view":                             `CREATE VIEW active_tasks AS SELECT * FROM tasks`,
		"extension":                        `CREATE EXTENSION pgcrypto`,
		"serial alias":                     `CREATE TABLE tasks (task_id serial NOT NULL)`,
		"identity column":                  `CREATE TABLE tasks (task_id bigint GENERATED ALWAYS AS IDENTITY)`,
		"partial index":                    `CREATE INDEX tasks_active_idx ON tasks (owner_id) WHERE state = 'ready'`,
		"arbitrary default":                `CREATE TABLE tasks (created_at timestamptz DEFAULT clock_timestamp())`,
		"compound default":                 `CREATE TABLE tasks (expires_at timestamptz DEFAULT now() + interval '1 minute')`,
		"grant statement":                  `GRANT SELECT ON tasks TO public`,
		"line comment":                     `CREATE TABLE tasks (owner_id uuid) -- CHECK (false)`,
		"block comment":                    `CREATE TABLE tasks (owner_id uuid) /* REFERENCES other */`,
		"quoted identifier":                `CREATE TABLE "tasks" (owner_id uuid)`,
		"empty statement":                  `;`,
		"multiple semicolons":              `CREATE TABLE tasks (owner_id uuid);;`,
		"missing forward separator":        "CREATE TABLE a (id uuid)\nCREATE TABLE b (id uuid);",
		"nested default expression":        `CREATE TABLE tasks (expires_at timestamptz DEFAULT ((now())));`,
		"serial alias variant":             `CREATE TABLE tasks (task_id bigserial NOT NULL)`,
		"length type masquerade":           `CREATE TABLE tasks (label varchar ( 24 ) NOT NULL)`,
		"comment marker inside expression": `CREATE TABLE tasks (label text DEFAULT ('x' || '-- not a comment'))`,
		"invalid review header":            "-- DDL-Review: task=T-872 reviewed-by=\nCREATE TABLE tasks (id uuid)",
		"review header after DDL":          "CREATE TABLE tasks (id uuid);\n-- DDL-Review: task=T-872 reviewed-by=@reviewer",
		"malformed function nesting":       `CREATE TABLE tasks (created_at timestamptz DEFAULT now(()))`,
	}
	for name, ddl := range tests {
		t.Run(name, func(t *testing.T) {
			if err := ValidateMigrationDDL(ddl); err == nil {
				t.Fatal("ValidateMigrationDDL() accepted unsupported DDL")
			}
		})
	}
}

func TestValidateRollbackDDLRejectsNonDropAndCascade(t *testing.T) {
	tests := []string{
		`CREATE TABLE tasks (owner_id uuid)`,
		`DROP TABLE tasks CASCADE`,
		`DROP TABLE tasks; CREATE TABLE unrelated (id uuid)`,
		`DROP DATABASE loom_test`,
		`TRUNCATE TABLE tasks`,
		"DROP TABLE a\nDROP TABLE b;",
	}
	for _, ddl := range tests {
		t.Run(ddl, func(t *testing.T) {
			if err := ValidateRollbackDDL(ddl); err == nil {
				t.Fatal("ValidateRollbackDDL() accepted unsupported DDL")
			}
		})
	}
}

func TestDDLKeywordCaseAndWhitespaceVariantsRemainWhitelisted(t *testing.T) {
	const up = "cReAtE\tTaBlE records (id UUID NOT NULL, label TEXT DEFAULT 'semi;--') ;"
	if err := ValidateMigrationDDL(up); err != nil {
		t.Fatalf("case and whitespace variants of supported syntax were rejected: %v", err)
	}
	const down = "dRoP\tTaBlE records"
	if err := ValidateRollbackDDL(down); err != nil {
		t.Fatalf("case and whitespace variants of supported rollback were rejected: %v", err)
	}
}

func TestDDLStringLiteralDoesNotExposeStatementSeparators(t *testing.T) {
	const ddl = `CREATE TABLE examples (label text NOT NULL DEFAULT 'value; DROP TABLE unrelated; --')`
	if err := ValidateMigrationDDL(ddl); err != nil {
		t.Fatalf("a semicolon inside a string literal must remain data: %v", err)
	}
}
