//go:build pg

package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type recoveryFixture struct {
	*pgCase
	dir, container string
	start          time.Time
}

func (p recoveryFixture) run(t *testing.T, args ...string) string {
	t.Helper()
	b, e := exec.Command("docker", append([]string{"exec", "-u", "postgres", p.container}, args...)...).CombinedOutput()
	if e != nil {
		t.Fatalf("fixture %s %v %s", args[0], e, b)
	}
	return strings.TrimSpace(string(b))
}

func backup(t *testing.T) recoveryFixture {
	t.Helper()
	project := os.Getenv("LOOM_PITR_PROJECT")
	if project == "" {
		t.Skip("requires isolated dual-port Compose fixture")
	}
	f := scenario(t)
	p := recoveryFixture{f, "/tmp/recover-" + string(f.req.AttemptID), project + "-postgres-1", time.Now()}
	for _, port := range []string{"5432", "55440"} {
		b, e := exec.Command("docker", "port", p.container, port).Output()
		mustPG(t, e)
		want := "127.0.0.1:55439"
		if port == "55440" {
			want = "127.0.0.1:55440"
		}
		if strings.TrimSpace(string(b)) != want {
			t.Fatal("unexpected isolated mapping")
		}
	}
	return p
}

func (p recoveryFixture) point(t *testing.T) string {
	p.run(t, "pg_basebackup", "-U", "loom_fixture", "-D", p.dir, "-X", "stream", "-c", "fast")
	var lsn string
	mustPG(t, p.db.QueryRow("SELECT pg_create_restore_point('loom_restore')::text").Scan(&lsn))
	t.Log("restore point", lsn)
	return lsn
}

func (p recoveryFixture) restore(t *testing.T) *A3A4Store {
	t.Helper()
	p.exec("SELECT pg_switch_wal()")
	p.run(t, "sh", "-ec", `cd "$1"; touch recovery.signal
cat >>postgresql.auto.conf <<'CONFIG'
restore_command = 'cp /var/lib/postgresql/18/docker/pg_wal/%f %p'
recovery_target_name = 'loom_restore'
recovery_target_action = 'promote'
port = 55440
CONFIG
pg_ctl -D "$1" -l "$1/log" -w start || { tail -25 "$1/log"; exit 1; }`, "restore", p.dir)
	t.Cleanup(func() { p.run(t, "pg_ctl", "-D", p.dir, "-m", "fast", "-w", "stop") })
	db, e := sql.Open("pgx", strings.Replace(defaultFixtureDSN, ":55432", ":55440", 1))
	mustPG(t, e)
	t.Cleanup(func() { mustPG(t, db.Close()) })
	var recovery bool
	for {
		mustPG(t, db.QueryRowContext(p.ctx, "SELECT pg_is_in_recovery()").Scan(&recovery))
		if !recovery {
			break
		}
	}
	var replay string
	mustPG(t, db.QueryRow("SELECT pg_last_wal_replay_lsn()::text").Scan(&replay))
	t.Log("replayed", replay, "elapsed since fixture start", time.Since(p.start))
	s, e := NewA3A4Store(db, p.first.journal)
	mustPG(t, e)
	return s
}

func writeAudit(t *testing.T, path string, v any) error {
	t.Helper()
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if e != nil {
		return e
	}
	if _, e = f.Write(b); e == nil {
		e = f.Sync()
	}
	return errors.Join(e, f.Close())
}

func TestRestoreDenials(t *testing.T) {
	p := backup(t)
	c, a := p.ctx, p.req.Actor
	w := RecoveryWindow{Owner: a.OwnerID, Credential: a.CredentialID, Permit: fixtureID(t), OldEpoch: a.RecoveryEpoch, NewEpoch: "next", RestoreLSN: p.point(t), AuditRef: "audit-1"}
	dir := t.TempDir()
	path := filepath.Join(dir, "intent")
	if writeAudit(t, filepath.Join(dir, "missing", "intent"), w) == nil {
		t.Fatal("audit available")
	}
	mustPG(t, writeAudit(t, path, w))
	mustPG(t, p.first.ConsumePermit(c, a, w.Permit, "send", "initial"))
	spec := p.cred
	spec.Status = "revoked"
	spec.ExpectedVersion = 1
	_, _, e := p.first.SetCredentialCeiling(c, spec)
	mustPG(t, e)
	var high string
	mustPG(t, p.db.QueryRow("SELECT pg_current_wal_flush_lsn()::text").Scan(&high))
	s := p.restore(t)
	var count int
	mustPG(t, s.db.QueryRow("SELECT (SELECT count(*) FROM once_use_consumptions WHERE owner_id=$1)+(SELECT count(*) FROM credential_ceilings WHERE owner_id=$1 AND status='revoked')", a.OwnerID).Scan(&count))
	if count != 0 {
		t.Fatal(count)
	}
	t.Log("prior to reconciliation revoked + consumed", count)
	mustPG(t, s.FreezeOwner(c, a.OwnerID, w.OldEpoch, w.NewEpoch))
	if s.RestoreDenials(c, w) == nil {
		t.Fatal("unsealed coverage")
	}
	b, e := os.ReadFile(path)
	mustPG(t, e)
	var observed RecoveryWindow
	mustPG(t, json.Unmarshal(b, &observed))
	observed.ThroughLSN = high
	sealFixture(t, s, &observed)
	t.Log("watermark", high, "permit", observed.Permit)
	mustPG(t, s.RestoreDenials(c, observed))
	if _, e = s.db.Exec("INSERT INTO once_use_consumptions(owner_id,permit_id,semantic_scope_key,evidence_ref) VALUES($1,$2,'another','new')", a.OwnerID, w.Permit); e == nil {
		t.Fatal("permit reused")
	}
	for _, epoch := range []string{w.OldEpoch, w.NewEpoch} {
		r := p.req
		r.Actor.RecoveryEpoch = epoch
		if _, e = s.Claim(c, r); e == nil {
			t.Fatal("revoked claim")
		}
	}
}

type fixtureAuthority struct{ window RecoveryWindow }

func (f fixtureAuthority) ResolveWindow(context.Context, string) (RecoveryWindow, error) {
	return f.window, nil
}

func sealFixture(t *testing.T, s *A3A4Store, w *RecoveryWindow) {
	_, mark, e := s.journal.scan(nil)
	mustPG(t, e)
	w.Mark = mark
	w.PrimaryIsolation = "fixture/primary"
	w.ProcessIsolation = "fixture/process"
	w.WriterIsolation = "fixture/writer"
	s.Recovery = fixtureAuthority{*w}
}
