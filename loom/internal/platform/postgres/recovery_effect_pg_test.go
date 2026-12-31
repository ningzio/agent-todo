//go:build pg

package postgres

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ningzio/agent-todo/loom/internal/adapters/gitlocal"
)

func TestRestoreEffect(t *testing.T) {
	p := backup(t)

	a, c := p.req.Actor, p.ctx
	dir := t.TempDir()
	gitRun(t, dir, "init", "-q", "-b", "fixture")
	next := gitCommit(t, dir, "x", "delivered")
	p.code(dir, next)
	p.claim(true)
	ref := PrivateRef("child", a, a.TaskID, 1, p.req.AttemptID)
	w := &faultRef{Ref: gitlocal.Ref{Repo: dir, Allowed: ref}}
	x := GitIntent{fixtureID(t), a.TaskID, p.req.LeaseID, 1, 1, p.input(a.TaskID), ref, gitlocal.Absent, next, dir, 1}
	artifact := fixtureID(t)
	blob := []byte("frozen artifact")
	sha := fmt.Sprintf("%x", sha256.Sum256(blob))
	p.exec("INSERT INTO artifacts(owner_id,artifact_id,kind,object_uri,immutable_version,sha256,size_bytes,status) VALUES($1,$2,'file','fixture','v1',$3,$4,'verified')", a.OwnerID, artifact, sha, len(blob))
	window := RecoveryWindow{Owner: a.OwnerID, OldEpoch: a.RecoveryEpoch, NewEpoch: "restored", RestoreLSN: p.point(t), AuditRef: "billing-and-git"}
	record := ExternalRecord{window, p.req.AttemptID, artifact, x, "v1", "provider-request-1"}
	path := filepath.Join(t.TempDir(), "intent")
	mustPG(t, writeAudit(t, path, record))
	mustPG(t, p.first.ApplyRef(c, a, x, w))
	actual := int64(4)
	mustPG(t, writeAudit(t, path+".usage", actual))
	p.exec(`INSERT INTO usage_updates(owner_id,attempt_id,usage_seq,provider_ref,cumulative_usage) VALUES($1,$2,1,$3,'{"units":4}')`, a.OwnerID, p.req.AttemptID, record.Provider)
	mustPG(t, p.first.Account(c, a.OwnerID, p.req.AttemptID, actual, true, record.Provider))
	var high string
	mustPG(t, p.db.QueryRow("SELECT pg_current_wal_flush_lsn()::text").Scan(&high))
	s := p.restore(t)
	count := func() int {
		var n int
		mustPG(t, s.db.QueryRow("SELECT (SELECT count(*) FROM effects WHERE owner_id=$1)+(SELECT count(*) FROM usage_updates WHERE owner_id=$1)", a.OwnerID).Scan(&n))
		return n
	}
	if count() != 0 {
		t.Fatal("past target")
	}
	mustPG(t, s.FreezeOwner(c, a.OwnerID, window.OldEpoch, window.NewEpoch))
	var recovered ExternalRecord
	b, e := os.ReadFile(path)
	mustPG(t, e)
	mustPG(t, json.Unmarshal(b, &recovered))
	recovered.Window.ThroughLSN = high
	sealFixture(t, s, &recovered.Window)
	tip, e := w.Read(c, ref)
	mustPG(t, e)
	var usage int64
	b, e = os.ReadFile(path + ".usage")
	mustPG(t, e)
	mustPG(t, json.Unmarshal(b, &usage))
	for _, bad := range []Observation{{x.Old, &usage, blob}, {tip, nil, blob}, {tip, &usage, nil}, {tip, &usage, []byte("bad")}} {
		if s.RecoverEffect(c, recovered, bad) == nil || count() != 0 {
			t.Fatal("partial reconciliation")
		}
	}
	for range 2 {
		mustPG(t, s.RecoverEffect(c, recovered, Observation{tip, &usage, blob}))
	}
	var units int
	mustPG(t, s.db.QueryRow("SELECT sum(consumed_units) FROM budget_ledgers WHERE owner_id=$1", a.OwnerID).Scan(&units))
	t.Log("coverage", high, "artifact", artifact, sha, "tip", tip, "writes", w.calls, "usage across 4 ledgers", units)
	if count() != 2 || w.calls != 1 || units != 16 {
		t.Fatal("replayed effect")
	}
}
