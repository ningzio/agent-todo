//go:build pg

package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ningzio/agent-todo/loom/internal/blobstore"
	"github.com/ningzio/agent-todo/loom/model"
)

func openHubFixture(t *testing.T) (*Service, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("LOOM_PG_FIXTURE_DSN")
	if dsn == "" {
		t.Skip("LOOM_PG_FIXTURE_DSN is required for hub PostgreSQL integration tests")
	}
	connection, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	connection.SetMaxOpenConns(8)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	if err := connection.PingContext(ctx); err != nil {
		cancel()
		_ = connection.Close()
		t.Fatal(err)
	}
	blobs, err := blobstore.NewLocal(t.TempDir())
	if err != nil {
		cancel()
		_ = connection.Close()
		t.Fatal(err)
	}
	service, err := New(ctx, connection, t.TempDir()+"/audit", blobs)
	cancel()
	if err != nil {
		_ = connection.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := connection.Close(); err != nil {
			t.Error(err)
		}
	})
	return service, connection
}

func TestPATHashCreationAndRevocationAtHTTPBoundary(t *testing.T) {
	service, db := openHubFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	agent, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	if issued.Value == "" {
		t.Fatal("PAT plaintext was not returned at creation")
	}
	var hash string
	var storedScopes []byte
	if err := db.QueryRowContext(ctx, `SELECT token_hash,scopes FROM hub_tokens WHERE owner_id=$1 AND token_id=$2`, owner, issued.ID).Scan(&hash, &storedScopes); err != nil {
		t.Fatal(err)
	}
	if hash != HashPAT(issued.Value) || hash == issued.Value {
		t.Fatal("persistent PAT digest does not match the one-time plaintext")
	}
	var scopes []string
	if err := json.Unmarshal(storedScopes, &scopes); err != nil || len(scopes) == 0 {
		t.Fatalf("stored scopes = %v, %v", scopes, err)
	}
	principal, err := service.Authenticate(ctx, issued.Value)
	if err != nil || principal.OwnerID != owner || principal.AgentID != agent || principal.CredentialVersion != 1 {
		t.Fatalf("authenticate returned %+v, %v", principal, err)
	}
	if err := service.RevokePAT(ctx, principal); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Authenticate(ctx, issued.Value); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("revoked PAT authentication error = %v", err)
	}
	var status string
	if err := db.QueryRowContext(ctx, `SELECT status FROM credential_ceilings WHERE owner_id=$1 AND credential_id=$2`, owner, principal.CredentialID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "revoked" {
		t.Fatalf("kernel credential status = %q", status)
	}
}

func TestHubReopensPersistedJournalAcrossRestart(t *testing.T) {
	service, db := openHubFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	agent, err := model.NewID()
	if err != nil {
		t.Fatal(err)
	}
	issued, err := service.IssuePAT(ctx, owner, agent, nil)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := New(ctx, db, service.auditDir, service.blobs)
	if err != nil {
		t.Fatalf("reopen persisted hub state: %v", err)
	}
	principal, err := restarted.Authenticate(ctx, issued.Value)
	if err != nil || principal.OwnerID != owner || principal.AgentID != agent {
		t.Fatalf("authenticate after restart returned %+v, %v", principal, err)
	}
}
